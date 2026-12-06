#!/usr/bin/env node
// Minimal ACP orchestrator: one ACP client driving Claude, Codex and Gemini
// through a fixed pipeline (see agents.config.mjs).
//
//   node orchestrator.mjs "task text" [--cwd <dir>] [--only implement,review] [--timeout-min 20]
import { spawn, spawnSync } from "node:child_process";
import { Readable, Writable } from "node:stream";
import { mkdirSync, appendFileSync, existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { client, methods, ndJsonStream, PROTOCOL_VERSION } from "@agentclientprotocol/sdk";
import { AGENTS, PIPELINE } from "./agents.config.mjs";
import { createTraceTap } from "./trace-tap.mjs";

// ---------- args ----------
const argv = process.argv.slice(2);
const flag = (name, def) => {
  const i = argv.indexOf(name);
  if (i === -1) return def;
  const v = argv[i + 1];
  argv.splice(i, 2);
  return v;
};
const cwd = path.resolve(flag("--cwd", process.cwd()));
const only = flag("--only", null)?.split(",");
const timeoutMin = Number(flag("--timeout-min", "20"));
const task = argv.join(" ").trim();
if (!task) {
  console.error('Usage: node orchestrator.mjs "task" [--cwd dir] [--only step1,step2] [--timeout-min 20]');
  process.exit(1);
}
if (!existsSync(cwd)) mkdirSync(cwd, { recursive: true });

// ---------- transcript ----------
const runsDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "runs");
mkdirSync(runsDir, { recursive: true });
const logFile = path.join(runsDir, `${new Date().toISOString().replace(/[:.]/g, "-")}.md`);
const log = (s) => appendFileSync(logFile, s);
log(`# ACP run\n\n- cwd: ${cwd}\n- task: ${task}\n\n`);

const C = { dim: "\x1b[2m", bold: "\x1b[1m", reset: "\x1b[0m", cyan: "\x1b[36m", yellow: "\x1b[33m", red: "\x1b[31m", green: "\x1b[32m" };

// ---------- agent process + ACP connection ----------
const WRITE_KINDS = new Set(["edit", "delete", "move"]);

const runGroupId = `orch-${Date.now().toString(36).slice(-5)}`;

async function startAgent(key) {
  const spec = AGENTS[key];
  if (!spec) throw new Error(`Unknown agent "${key}"`);
  const args = [...spec.args];
  try {
    const modelsPath = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "acp-models.json");
    if (existsSync(modelsPath)) {
      const cfg = JSON.parse(readFileSync(modelsPath, "utf8"));
      const m = cfg?.[key];
      if (typeof m === "string" && m.trim() && m.trim() !== "default") {
        if (key === "agy") args.unshift("--model", m.trim());
        else if (key === "codex") args.push("-c", `model="${m.trim().replace(/"/g, "")}"`);
        else if (key === "claude") args.push("--model", m.trim());
      }
      if (key === "codex" && typeof cfg?.codexEffort === "string" && cfg.codexEffort.trim() && cfg.codexEffort.trim() !== "default") {
        args.push("-c", `model_reasoning_effort="${cfg.codexEffort.trim().replace(/"/g, "")}"`);
      }
    }
  } catch {}
  // shell:true so Windows npm shims (*.cmd / *.ps1) resolve.
  const cmdStr = key === "agy" && args[0] === "--model"
    ? `${spec.command} ${args.join(" ")}`
    : [spec.command, ...args].join(" ");
  const child = spawn(cmdStr, {
    cwd,
    shell: true,
    stdio: ["pipe", "pipe", "pipe"],
    env: process.env,
  });
  child.stderr.on("data", (d) => log(`<!-- ${key} stderr: ${String(d).trim()} -->\n`));
  const exited = new Promise((res) => child.on("exit", (code) => res(code)));

  const tap = createTraceTap({
    traceId: `orch-${key}`,
    agent: key,
    title: spec.title,
    caller: "Orchestrator",
    groupId: runGroupId,
    source: "orchestrator",
    cwd,
    childStdin: child.stdin,
    childStdout: child.stdout,
  });

  const state = { key, title: spec.title, policy: "readonly", child, tap };

  const app = client({ name: "acp-trio" })
    .onRequest(methods.client.session.requestPermission, async (params) => {
      const kind = params.toolCall?.kind ?? "other";
      const title = params.toolCall?.title ?? kind;
      const opts = params.options ?? [];
      const pick = (...kinds) => opts.find((o) => kinds.includes(o.kind));
      const deny = state.policy === "readonly" && WRITE_KINDS.has(kind);
      const choice = deny ? pick("reject_once", "reject_always") : pick("allow_once", "allow_always");
      const verdict = deny ? `${C.red}denied` : `${C.green}allowed`;
      tap.logEvent("permission", { kind, title, policy: state.policy, allowed: !deny && Boolean(choice) });
      console.log(`${C.dim}  [${state.title}] permission ${kind}: ${title} -> ${verdict}${C.reset}`);
      log(`> permission (${kind}) ${title}: ${deny ? "denied" : "allowed"}\n\n`);
      if (!choice) return { outcome: { outcome: "cancelled" } };
      return { outcome: { outcome: "selected", optionId: choice.optionId } };
    });

  const stream = ndJsonStream(tap.writable, tap.readable);
  const conn = app.connect(stream);
  const ctx = conn.agent;

  const init = await Promise.race([
    ctx.request(methods.agent.initialize, {
      protocolVersion: PROTOCOL_VERSION,
      // We expose no fs/terminal: agents use their own tools in `cwd`.
      clientCapabilities: { fs: { readTextFile: false, writeTextFile: false }, terminal: false },
      clientInfo: { name: "acp-trio", version: "0.1.0" },
    }),
    exited.then((code) => {
      throw new Error(`${spec.title} exited (code ${code}) before initialize - is it installed and logged in?`);
    }),
  ]);
  const session = await ctx.buildSession(cwd).start();
  console.log(`${C.dim}  ${spec.title} ready (${init.agentInfo?.name ?? spec.command} ${init.agentInfo?.version ?? ""})${C.reset}`);

  state.ctx = ctx;
  state.session = session;
  state.close = async () => {
    try {
      session.dispose();
      conn.close();
    } catch {}
    // With shell:true, kill the whole process tree.
    if (process.platform === "win32") spawnSync("taskkill", ["/pid", String(child.pid), "/T", "/F"], { stdio: "ignore" });
    else child.kill();
  };
  return state;
}

// Send one prompt and stream the turn to the console; returns the agent's text.
async function runTurn(agent, text) {
  const { session, ctx } = agent;
  let out = "";
  let lastWasText = false;
  // A successful prompt also queues a "stop" message; a failed one does not,
  // so race the update queue against the prompt's rejection.
  const promptFailed = session.prompt(text).then(() => new Promise(() => {}));

  const timer = setTimeout(() => {
    console.log(`${C.red}  timeout after ${timeoutMin} min - cancelling${C.reset}`);
    ctx.notify(methods.agent.session.cancel, { sessionId: session.sessionId }).catch(() => {});
  }, timeoutMin * 60_000);

  try {
    for (;;) {
      const msg = await Promise.race([session.nextUpdate(), promptFailed]);
      if (msg.kind === "stop") {
        if (lastWasText) process.stdout.write("\n");
        console.log(`${C.dim}  (stop: ${msg.stopReason})${C.reset}`);
        break;
      }
      const u = msg.update;
      switch (u.sessionUpdate) {
        case "agent_message_chunk":
          if (u.content?.type === "text") {
            out += u.content.text;
            process.stdout.write(u.content.text);
            lastWasText = true;
          }
          break;
        case "tool_call":
          if (lastWasText) process.stdout.write("\n");
          lastWasText = false;
          console.log(`${C.yellow}  > ${u.title ?? u.kind}${C.reset}`);
          log(`- tool: ${u.title ?? u.kind}\n`);
          break;
        case "plan":
          if (lastWasText) process.stdout.write("\n");
          lastWasText = false;
          for (const e of u.entries ?? []) console.log(`${C.dim}  [plan] ${e.status} ${e.content}${C.reset}`);
          break;
        default:
          break; // thoughts, tool updates, mode changes... ignored in the console
      }
    }
  } finally {
    clearTimeout(timer);
  }
  return out.trim();
}

// ---------- pipeline ----------
const running = {};
const starting = {};
const out = {};
let failed = false;

/**
 * 获取或并行预热启动指定 Agent（避免阻塞后续步骤的冷启动等待）
 */
function ensureAgent(key) {
  if (running[key]) return Promise.resolve(running[key]);
  if (!starting[key]) {
    starting[key] = startAgent(key).then((a) => {
      running[key] = a;
      delete starting[key];
      return a;
    });
  }
  return starting[key];
}

process.on("SIGINT", async () => {
  console.log("\nInterrupted - stopping agents");
  await Promise.all(Object.values(running).map((a) => a.close()));
  process.exit(130);
});

try {
  const activeSteps = PIPELINE.filter((s) => !only || only.includes(s.id));
  // 后台提前预热流水线中涉及的其他 Agent（如 Codex 实施时同步拉起 Antigravity）
  const uniqueAgents = [...new Set(activeSteps.map((s) => s.agent))];
  for (const agentKey of uniqueAgents.slice(1)) {
    ensureAgent(agentKey).catch(() => {});
  }

  for (const step of activeSteps) {
    if (step.when && !step.when({ task, out })) {
      console.log(`${C.dim}-- skip ${step.id}${C.reset}`);
      continue;
    }
    const agent = await ensureAgent(step.agent);
    agent.policy = step.policy;
    console.log(`\n${C.bold}${C.cyan}== ${step.id} :: ${agent.title} (${step.policy})${C.reset}`);
    const prompt = step.prompt({ task, out });
    log(`## ${step.id} - ${agent.title} (${step.policy})\n\n<details><summary>prompt</summary>\n\n${prompt}\n\n</details>\n\n`);
    out[step.id] = await runTurn(agent, prompt);
    log(`${out[step.id]}\n\n`);
  }
} catch (e) {
  failed = true;
  console.error(`${C.red}${e?.stack ?? e}${C.reset}`);
  log(`\n**error:** ${e?.message ?? e}\n`);
} finally {
  await Promise.all(Object.values(running).map((a) => a.close()));
  console.log(`\nTranscript: ${logFile}`);
  process.exit(failed ? 1 : 0);
}
