#!/usr/bin/env node
/**
 * 有状态的 MCP-to-ACP 桥接服务：
 * 将本地 ACP Agent（如 codex-acp、agy acp）暴露为标准 MCP 工具，
 * 供 Antigravity 与 Codex 在自然语言对话中动态互相调用，并支持多轮会话复用。
 *
 * 用法：
 *   node mcp-acp-server.mjs [--agents codex|agy|codex,agy]
 */
import { spawn, spawnSync } from "node:child_process";
import { existsSync, mkdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { Readable, Writable } from "node:stream";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { client, methods, ndJsonStream, PROTOCOL_VERSION } from "@agentclientprotocol/sdk";
import { z } from "zod";
import { AGENTS } from "./agents.config.mjs";
import { createTraceTap } from "./trace-tap.mjs";

const WRITE_KINDS = new Set(["edit", "delete", "move"]);

// 解析命令行参数 --agents
const argv = process.argv.slice(2);
const agentsFlagIdx = argv.indexOf("--agents");
const requestedAgents =
  agentsFlagIdx !== -1 && argv[agentsFlagIdx + 1]
    ? argv[agentsFlagIdx + 1]
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean)
    : ["codex", "agy"];

for (const key of requestedAgents) {
  if (!AGENTS[key]) {
    console.error(`[mcp-acp] 未知的 Agent 配置: ${key}`);
    process.exit(1);
  }
}

const callerFlagIdx = argv.indexOf("--caller");
const defaultCaller =
  callerFlagIdx !== -1 && argv[callerFlagIdx + 1]
    ? argv[callerFlagIdx + 1].trim()
    : requestedAgents.length === 1 && requestedAgents[0] === "codex"
      ? "Antigravity"
      : requestedAgents.length === 1 && requestedAgents[0] === "agy"
        ? "Codex"
        : "MCP Client";
const bridgeGroupId = `mcp-${Date.now().toString(36).slice(-5)}`;

// 补充 Windows 下 agy 默认安装目录到子进程 PATH
function buildChildEnv() {
  const env = { ...process.env };
  if (process.platform === "win32" && env.LOCALAPPDATA) {
    const agyBin = path.join(env.LOCALAPPDATA, "agy", "bin");
    const currentPath = env.Path || env.PATH || "";
    if (!currentPath.toLowerCase().includes(agyBin.toLowerCase())) {
      env.Path = `${agyBin};${currentPath}`;
    }
  }
  return env;
}

const sessions = new Map();
let sessionSeq = 0;
const SESSION_IDLE_TTL_MS = 15 * 60_000; // 空闲超过 15 分钟自动回收底层 ACP 子进程

// 定期回收长期闲置的 ACP 会话，避免宿主忘记调用 acp_close_session 导致子进程常驻泄漏
const idleReaper = setInterval(() => {
  const now = Date.now();
  for (const state of Array.from(sessions.values())) {
    if (!state.busy && now - (state.lastActivityAt ?? now) > SESSION_IDLE_TTL_MS) {
      state.tap?.logEvent("idle_reap", { idleMs: now - state.lastActivityAt });
      state.close().catch(() => {});
    }
  }
}, 60_000);
idleReaper.unref?.();

/**
 * 彻底终止 ACP 子进程（Windows 下需连带进程树一起结束）
 */
function killChildProcess(child) {
  if (!child || child.killed) return;
  try {
    if (process.platform === "win32" && child.pid) {
      spawnSync("taskkill", ["/pid", String(child.pid), "/T", "/F"], { stdio: "ignore", windowsHide: true });
    } else {
      child.kill();
    }
  } catch {
    // 忽略已退出进程的清理异常
  }
}

const MODELS_CONFIG_PATH = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "acp-models.json");

/**
 * 读取监控台设置的默认模型与思考强度配置（若有）
 */
function readDefaultModelConfig(agentKey) {
  try {
    if (!existsSync(MODELS_CONFIG_PATH)) return { model: "", effort: "" };
    const cfg = JSON.parse(readFileSync(MODELS_CONFIG_PATH, "utf8"));
    const val = cfg?.[agentKey];
    const effort = agentKey === "codex" ? cfg?.codexEffort : "";
    return {
      model: typeof val === "string" && val.trim() && val.trim() !== "default" ? val.trim() : "",
      effort: typeof effort === "string" && effort.trim() && effort.trim() !== "default" ? effort.trim() : "",
    };
  } catch {
    return { model: "", effort: "" };
  }
}

/**
 * 根据目标 Agent 与可选 model 构造最终启动命令
 */
function buildAgentCommand(agentKey, model) {
  const spec = AGENTS[agentKey];
  const baseArgs = [...spec.args];
  const defaults = readDefaultModelConfig(agentKey);
  const effectiveModel = (typeof model === "string" && model.trim() && model.trim() !== "default")
    ? model.trim()
    : defaults.model;
  if (effectiveModel) {
    if (agentKey === "agy") {
      // agy 的 --model 是全局参数，必须放在 acp 子命令之前
      return { commandLine: [spec.command, "--model", effectiveModel, ...baseArgs].join(" "), effectiveModel };
    } else if (agentKey === "codex") {
      // Windows shell 下传递 -c model="..." 覆盖 config.toml 默认模型
      baseArgs.push("-c", `model="${effectiveModel.replace(/"/g, "")}"`);
    } else if (agentKey === "claude") {
      baseArgs.push("--model", effectiveModel);
    }
  }
  if (agentKey === "codex" && defaults.effort) {
    baseArgs.push("-c", `model_reasoning_effort="${defaults.effort.replace(/"/g, "")}"`);
  }
  const displayModel =
    agentKey === "codex" && defaults.effort
      ? `${effectiveModel || "default"} (${defaults.effort})`
      : effectiveModel || "default";
  return { commandLine: [spec.command, ...baseArgs].join(" "), effectiveModel: displayModel };
}

/**
 * 启动一个新的 ACP 子进程并建立会话
 */
async function createAcpSession(agentKey, cwd, initialPolicy, model) {
  const spec = AGENTS[agentKey];
  const resolvedCwd = path.resolve(cwd || process.cwd());
  if (!existsSync(resolvedCwd)) {
    mkdirSync(resolvedCwd, { recursive: true });
  }

  const { commandLine, effectiveModel } = buildAgentCommand(agentKey, model);
  const child = spawn(commandLine, {
    cwd: resolvedCwd,
    shell: true,
    windowsHide: true,
    stdio: ["pipe", "pipe", "pipe"],
    env: buildChildEnv(),
  });

  const stderrLines = [];
  child.stderr.on("data", (d) => {
    const text = String(d).trim();
    if (text) {
      stderrLines.push(text);
      if (stderrLines.length > 30) stderrLines.shift();
    }
  });

  const exited = new Promise((resolve) => {
    child.on("exit", (code) => resolve(code));
  });

  const id = `${agentKey}-${++sessionSeq}`;
  const tap = createTraceTap({
    traceId: id,
    agent: agentKey,
    title: spec.title,
    caller: defaultCaller,
    groupId: bridgeGroupId,
    source: "mcp-bridge",
    cwd: resolvedCwd,
    childStdin: child.stdin,
    childStdout: child.stdout,
  });

  const state = {
    id,
    agentKey,
    title: spec.title,
    model: effectiveModel,
    cwd: resolvedCwd,
    policy: initialPolicy,
    busy: false,
    lastActivityAt: Date.now(),
    child,
    tap,
    exited: false,
    close: async (reason = "explicit_close") => {
      sessions.delete(id);
      tap.logEvent("session_close", { reason });
      tap.close();
      try {
        state.session?.dispose();
        state.conn?.close();
      } catch {
        // 忽略关闭阶段异常
      }
      killChildProcess(child);
    },
  };

  exited.then((code) => {
    state.exited = true;
    sessions.delete(id);
    tap.logEvent("process_exit", { code });
  });

  const app = client({ name: "mcp-acp-bridge" }).onRequest(
    methods.client.session.requestPermission,
    async (params) => {
      const kind = params.toolCall?.kind ?? "other";
      const title = params.toolCall?.title ?? kind;
      const opts = params.options ?? [];
      const pick = (...kinds) => opts.find((o) => kinds.includes(o.kind));
      const deny = state.policy === "readonly" && WRITE_KINDS.has(kind);
      const choice = deny ? pick("reject_once", "reject_always") : pick("allow_once", "allow_always");
      tap.logEvent("permission", { kind, title, policy: state.policy, allowed: !deny && Boolean(choice) });
      if (!choice) return { outcome: { outcome: "cancelled" } };
      return { outcome: { outcome: "selected", optionId: choice.optionId } };
    }
  );

  const stream = ndJsonStream(tap.writable, tap.readable);
  const conn = app.connect(stream);
  const ctx = conn.agent;

  let startTimer = null;
  try {
    const startTimeout = new Promise((_, reject) => {
      startTimer = setTimeout(() => {
        reject(new Error(`${spec.title} 启动或建会话超时（超过 45 秒）`));
      }, 45_000);
    });

    await Promise.race([
      (async () => {
        await ctx.request(methods.agent.initialize, {
          protocolVersion: PROTOCOL_VERSION,
          clientCapabilities: { fs: { readTextFile: false, writeTextFile: false }, terminal: false },
          clientInfo: { name: "mcp-acp-bridge", version: "0.1.0" },
        });
        const session = await ctx.buildSession(resolvedCwd).start();
        state.conn = conn;
        state.ctx = ctx;
        state.session = session;
        sessions.set(id, state);
        tap.logEvent("session_ready", { model: state.model });
      })(),
      exited.then((code) => {
        const tail = stderrLines.slice(-5).join(" | ");
        throw new Error(`${spec.title} 在握手前退出 (code ${code})${tail ? `: ${tail}` : ""}`);
      }),
      startTimeout,
    ]);
    return state;
  } catch (err) {
    await state.close();
    throw err;
  } finally {
    if (startTimer) clearTimeout(startTimer);
  }
}

/**
 * 在已有 ACP 会话上执行一轮对话并收集结果（带 MCP progress 心跳、超时宽限期与宿主取消联动）
 */
async function runAcpTurn(state, promptText, policy, timeoutMinutes, extra) {
  if (state.exited) {
    sessions.delete(state.id);
    throw new Error(`会话 ${state.id} 的底层进程已退出，请省略 sessionId 重新发起。`);
  }
  if (state.busy) {
    throw new Error(`会话 ${state.id} 正在执行另一轮任务，请等待完成或新建会话。`);
  }

  state.busy = true;
  state.lastActivityAt = Date.now();
  state.policy = policy;
  state.tap.logEvent("turn_start", { policy: state.policy, promptChars: promptText.length });
  const { session, ctx } = state;
  let output = "";
  let stopReason = "unknown";
  const toolCalls = [];
  let timedOut = false;
  let closeReason = "timeout";

  const progressToken = extra?._meta?.progressToken;
  let progressSeq = 0;
  const emitProgress = (message) => {
    if (progressToken == null || typeof extra?.sendNotification !== "function") return;
    progressSeq++;
    extra
      .sendNotification({
        method: "notifications/progress",
        params: { progressToken, progress: progressSeq, message },
      })
      .catch(() => {});
  };

  // 每 15 秒发送一次保活进度心跳，防止长任务触发宿主 MCP 静默超时
  const heartbeat = setInterval(() => {
    emitProgress(`[${state.title}] working (${toolCalls.length} tools so far)...`);
  }, 15_000);
  heartbeat.unref?.();

  const promptPromise = session.prompt(promptText);
  let rejectTimeout;
  const timeoutPromise = new Promise((_, reject) => {
    rejectTimeout = reject;
  });

  let graceTimer = null;
  const cancelTurn = (reason, reasonMsg) => {
    timedOut = true;
    closeReason = reason;
    ctx.notify(methods.agent.session.cancel, { sessionId: session.sessionId }).catch(() => {});
    if (!graceTimer) {
      // 若 Agent 忽略取消通知，5 秒后强制结束会话避免一直卡在 busy 状态
      graceTimer = setTimeout(() => {
        rejectTimeout(new Error(reasonMsg));
      }, 5000);
    }
  };

  const timer = setTimeout(() => {
    cancelTurn("turn_timeout", `回合执行超过 ${timeoutMinutes} 分钟且取消超时，已关闭会话 ${state.id}。`);
  }, timeoutMinutes * 60_000);

  const abortSignal = extra?.signal;
  const onAbort = () => {
    cancelTurn("host_abort", `宿主已取消请求，已中止会话 ${state.id}。`);
  };
  if (abortSignal) {
    if (abortSignal.aborted) onAbort();
    else abortSignal.addEventListener("abort", onAbort, { once: true });
  }

  const promptWatcher = promptPromise.then(
    () => new Promise(() => {}),
    (err) => {
      throw err;
    }
  );

  try {
    emitProgress(`[${state.title}] prompt sent`);
    for (;;) {
      const msg = await Promise.race([session.nextUpdate(), promptWatcher, timeoutPromise]);
      state.lastActivityAt = Date.now();
      if (msg.kind === "stop") {
        stopReason = msg.stopReason ?? "end_turn";
        break;
      }
      const u = msg.update;
      if (u.sessionUpdate === "agent_message_chunk" && u.content?.type === "text") {
        output += u.content.text;
      } else if (u.sessionUpdate === "tool_call") {
        const tName = u.title ?? u.kind ?? "tool";
        toolCalls.push(tName);
        emitProgress(`[${state.title}] tool: ${String(tName).slice(0, 80)}`);
      }
    }
    state.tap.logEvent("turn_end", { stopReason, outputChars: output.length, toolCount: toolCalls.length });
    return {
      text: output.trim(),
      stopReason,
      toolCalls,
    };
  } catch (err) {
    if (timedOut) {
      await state.close(closeReason);
    }
    throw err;
  } finally {
    clearInterval(heartbeat);
    clearTimeout(timer);
    if (graceTimer) clearTimeout(graceTimer);
    if (abortSignal) abortSignal.removeEventListener("abort", onAbort);
    state.lastActivityAt = Date.now();
    state.busy = false;
  }
}

// 初始化 MCP Server
const server = new McpServer({
  name: "acp-bridge",
  version: "0.1.0",
});

const agentDesc = requestedAgents.map((k) => `${k} (${AGENTS[k].title})`).join(", ");

server.registerTool(
  "acp_ask",
  {
    title: "调用 ACP Agent 协同工作",
    description:
      `向指定的 ACP Agent（可用: ${agentDesc}）发送任务或追问。` +
      `首次调用会创建新会话并返回 sessionId；后续传入同一 sessionId 可复用上下文继续协作。` +
      `注意：Agent 间内部通信（prompt、回复、会话标题）请统一使用简洁英文，仅向最终用户汇报时用中文。`,
    inputSchema: {
      prompt: z.string().min(1).describe("要交给目标 Agent 执行的任务描述或追问内容"),
      agent:
        requestedAgents.length === 1
          ? z.enum(requestedAgents).optional().describe(`目标 Agent（默认 ${requestedAgents[0]}）`)
          : z.enum(requestedAgents).describe(`目标 Agent：${agentDesc}`),
      cwd: z.string().optional().describe("新建会话时的工作目录（绝对路径），省略则使用当前目录"),
      sessionId: z.string().optional().describe("复用已有会话的 sessionId；省略则新建会话"),
      model: z
        .string()
        .optional()
        .describe("可选：显式指定模型 ID（仅新建会话时生效，如 agy 可传 gemini-4-neon-medium / claude-sonnet-5-5-medium；codex 可传 gpt-6.2-astra / gpt-6.2-sol）"),
      policy: z
        .enum(["write", "readonly"])
        .optional()
        .describe("权限策略：write 允许改文件/跑命令（默认）；readonly 拒绝编辑/删除/移动文件"),
      timeoutMinutes: z.number().min(1).max(60).optional().describe("单轮超时分钟数，默认 15"),
    },
  },
  async ({ prompt, agent, cwd, sessionId, model, policy = "write", timeoutMinutes = 15 }, extra) => {
    try {
      let state;
      if (sessionId) {
        state = sessions.get(sessionId);
        if (!state) {
          return {
            isError: true,
            content: [{ type: "text", text: `未找到会话 "${sessionId}"（可能已关闭或已退出），请省略 sessionId 新建会话。` }],
          };
        }
        if (agent && agent !== state.agentKey) {
          return {
            isError: true,
            content: [{ type: "text", text: `会话 ${sessionId} 属于 ${state.agentKey}，与传入的 agent=${agent} 不匹配。` }],
          };
        }
        if (cwd && path.resolve(cwd) !== state.cwd) {
          return {
            isError: true,
            content: [{ type: "text", text: `会话 ${sessionId} 的工作目录为 ${state.cwd}，与传入的 cwd=${cwd} 不匹配，请新建会话。` }],
          };
        }
      } else {
        const targetAgent = agent ?? requestedAgents[0];
        state = await createAcpSession(targetAgent, cwd, policy, model);
      }

      const result = await runAcpTurn(state, prompt, policy, timeoutMinutes, extra);
      const headerLines = [
        `[sessionId: ${state.id} | agent: ${state.title} | model: ${state.model} | policy: ${state.policy} | stop: ${result.stopReason}]`,
        `[cwd: ${state.cwd}]`,
      ];
      if (result.toolCalls.length > 0) {
        headerLines.push(`[tools: ${result.toolCalls.slice(0, 12).join(", ")}${result.toolCalls.length > 12 ? ` ...(+${result.toolCalls.length - 12})` : ""}]`);
      }

      return {
        structuredContent: {
          sessionId: state.id,
          agent: state.agentKey,
          model: state.model,
          cwd: state.cwd,
          policy: state.policy,
          stopReason: result.stopReason,
          toolCalls: result.toolCalls,
        },
        content: [
          {
            type: "text",
            text: `${headerLines.join("\n")}\n\n${result.text || "(无文本输出)"}`,
          },
        ],
      };
    } catch (err) {
      return {
        isError: true,
        content: [{ type: "text", text: `ACP 调用失败: ${err?.message ?? String(err)}` }],
      };
    }
  }
);

server.registerTool(
  "acp_list_sessions",
  {
    title: "列出活跃的 ACP 会话",
    description: "查看当前桥接服务中所有活跃的 ACP 会话及其工作目录和状态。",
    inputSchema: {},
  },
  async () => {
    const list = Array.from(sessions.values()).map((s) => ({
      sessionId: s.id,
      agent: s.agentKey,
      title: s.title,
      model: s.model,
      cwd: s.cwd,
      policy: s.policy,
      busy: s.busy,
    }));
    return {
      content: [
        {
          type: "text",
          text: list.length === 0 ? "当前没有活跃的 ACP 会话。" : JSON.stringify(list, null, 2),
        },
      ],
    };
  }
);

server.registerTool(
  "acp_close_session",
  {
    title: "关闭 ACP 会话",
    description: "关闭指定的 ACP 会话（或省略 sessionId 关闭全部会话）并释放子进程。",
    inputSchema: {
      sessionId: z.string().optional().describe("要关闭的 sessionId；省略则关闭全部活跃会话"),
    },
  },
  async ({ sessionId }) => {
    if (sessionId) {
      const state = sessions.get(sessionId);
      if (!state) {
        return { content: [{ type: "text", text: `会话 ${sessionId} 不存在或已关闭。` }] };
      }
      await state.close();
      return { content: [{ type: "text", text: `已关闭会话 ${sessionId}。` }] };
    }
    const count = sessions.size;
    await Promise.all(Array.from(sessions.values()).map((s) => s.close()));
    return { content: [{ type: "text", text: `已关闭全部 ${count} 个活跃会话。` }] };
  }
);

async function shutdown(reason = "host_disconnect") {
  await Promise.all(Array.from(sessions.values()).map((s) => s.close(reason)));
  process.exit(0);
}

process.on("SIGINT", () => shutdown("sigint"));
process.on("SIGTERM", () => shutdown("sigterm"));
process.stdin.on("end", () => shutdown("host_stdin_end"));

const transport = new StdioServerTransport();
await server.connect(transport);
