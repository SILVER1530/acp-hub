/**
 * 统一的 ACP Agent 会话适配器：
 * - 消除 shell: true 拼接，采用可信可执行文件解析 + 独立 argv 数组启动子进程
 * - 统一处理 Windows Path/PATH 键、agy 路径注入、模型与思考强度配置
 * - 收口进程生命周期（error/exit/close）、45s 冷启动超时、5s 取消宽限期、异步 taskkill 与会话代次隔离
 * - 支持 write / readonly / ask 三种权限策略与可挂起的交互式权限审批回调
 */
import { execFile, spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { client, methods, ndJsonStream, PROTOCOL_VERSION } from "@agentclientprotocol/sdk";
import { AGENTS } from "./agents.config.mjs";
import { createTraceTap } from "./trace-tap.mjs";

export const WRITE_KINDS = new Set(["edit", "delete", "move"]);
const SAFE_MODEL_RE = /^[A-Za-z0-9._:/-]+$/;
const MODELS_CONFIG_PATH = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "acp-models.json");

/**
 * 校验模型或思考强度参数，防止注入特殊字符
 */
export function sanitizeModelToken(raw) {
  if (typeof raw !== "string") return "";
  const trimmed = raw.trim();
  if (!trimmed || trimmed === "default") return "";
  if (!SAFE_MODEL_RE.test(trimmed)) {
    throw new Error(`非法模型参数值: ${trimmed}`);
  }
  return trimmed;
}

/**
 * 规范化子进程环境变量：统一 Windows 下的 Path 键并注入 agy 默认安装目录
 */
export function buildChildEnv(baseEnv = process.env) {
  const env = {};
  let pathVal = "";
  for (const [k, v] of Object.entries(baseEnv)) {
    if (process.platform === "win32" && k.toLowerCase() === "path") {
      pathVal = pathVal ? `${pathVal};${v}` : String(v ?? "");
    } else {
      env[k] = v;
    }
  }
  if (process.platform === "win32") {
    if (baseEnv.LOCALAPPDATA) {
      const agyBin = path.join(baseEnv.LOCALAPPDATA, "agy", "bin");
      if (!pathVal.toLowerCase().includes(agyBin.toLowerCase())) {
        pathVal = pathVal ? `${agyBin};${pathVal}` : agyBin;
      }
    }
    env.Path = pathVal;
  } else if (pathVal) {
    env.PATH = pathVal;
  }
  return env;
}

/**
 * 读取监控台保存的默认模型与思考强度配置
 */
export function readDefaultModelConfig(agentKey, configPath = MODELS_CONFIG_PATH) {
  try {
    if (!existsSync(configPath)) return { model: "", effort: "" };
    const cfg = JSON.parse(readFileSync(configPath, "utf8"));
    const model = sanitizeModelToken(cfg?.[agentKey]);
    const effort = agentKey === "codex" ? sanitizeModelToken(cfg?.codexEffort) : "";
    return { model, effort };
  } catch {
    return { model: "", effort: "" };
  }
}

/**
 * 构造无 shell 拼接的 { command, args, effectiveModel }
 */
export function buildAgentSpawnSpec(agentKey, { model = "", policy = "write", configPath = MODELS_CONFIG_PATH } = {}) {
  const spec = AGENTS[agentKey];
  if (!spec) {
    throw new Error(`未知的 Agent 配置: ${agentKey}`);
  }
  let baseArgs = [...spec.args];
  // 在 ask 交互审批模式下，移除 agy 的跳过权限参数，确保真正触发 session/request_permission
  if (agentKey === "agy" && policy === "ask") {
    baseArgs = baseArgs.filter((a) => a !== "--dangerously-skip-permissions");
  }

  const defaults = readDefaultModelConfig(agentKey, configPath);
  const effectiveModel = sanitizeModelToken(model) || defaults.model;
  const effectiveEffort = agentKey === "codex" ? defaults.effort : "";

  const finalArgs = [];
  if (agentKey === "agy") {
    // agy 的 --model 是全局参数，必须放在 acp 子命令之前
    if (effectiveModel) {
      finalArgs.push("--model", effectiveModel);
    }
    finalArgs.push(...baseArgs);
  } else if (agentKey === "codex") {
    finalArgs.push(...baseArgs);
    if (effectiveModel) {
      finalArgs.push("-c", `model="${effectiveModel}"`);
    }
    if (effectiveEffort) {
      finalArgs.push("-c", `model_reasoning_effort="${effectiveEffort}"`);
    }
  } else if (agentKey === "claude") {
    finalArgs.push(...baseArgs);
    if (effectiveModel) {
      finalArgs.push("--model", effectiveModel);
    }
  } else {
    finalArgs.push(...baseArgs);
  }

  const displayModel =
    agentKey === "codex" && effectiveEffort
      ? `${effectiveModel || "default"} (${effectiveEffort})`
      : effectiveModel || "default";

  return {
    command: spec.command,
    args: finalArgs,
    effectiveModel: displayModel,
    title: spec.title,
  };
}

/**
 * 在 Windows 下解析可执行文件真实路径；若遇到 npm .cmd shim，优先解析其指向的 .js 用 node.exe 直接启动，彻底避免 shell: true
 */
export function resolveExecutable(command, env) {
  if (path.isAbsolute(command) && existsSync(command)) {
    return unwrapCmdShim(command);
  }
  if (process.platform !== "win32") {
    return { execPath: command, prefixArgs: [] };
  }
  const pathStr = env.Path || env.PATH || "";
  const dirs = pathStr.split(";").map((d) => d.trim()).filter(Boolean);
  const exts = path.extname(command) ? [""] : [".exe", ".cmd", ".bat"];

  for (const dir of dirs) {
    for (const ext of exts) {
      const candidate = path.join(dir, command + ext);
      if (existsSync(candidate)) {
        return unwrapCmdShim(candidate);
      }
    }
  }
  return { execPath: command, prefixArgs: [] };
}

/**
 * 尝试把 npm 生成的 .cmd shim 解析为 `node.exe <script.js>`，避免经由 cmd.exe 解析参数
 */
function unwrapCmdShim(filePath) {
  const lower = filePath.toLowerCase();
  if (!lower.endsWith(".cmd") && !lower.endsWith(".bat")) {
    return { execPath: filePath, prefixArgs: [] };
  }
  try {
    const content = readFileSync(filePath, "utf8");
    // 匹配标准 npm shim 中的 "%dp0%\node_modules\...\bin.js"
    const match = content.match(/"%dp0%\\([^"]+\.(?:m?js|cjs))"/i);
    if (match) {
      const scriptPath = path.resolve(path.dirname(filePath), match[1]);
      if (existsSync(scriptPath)) {
        return { execPath: process.execPath, prefixArgs: [scriptPath] };
      }
    }
  } catch {
    // 解析失败则回退到 cmd.exe /d /c
  }
  return { execPath: process.env.ComSpec || "cmd.exe", prefixArgs: ["/d", "/c", filePath] };
}

/**
 * 异步彻底终止子进程树（Windows 下使用 taskkill /T /F），返回是否确认终止
 */
export function killChildProcessTree(child) {
  return new Promise((resolve) => {
    if (!child || child.killed || child.exitCode !== null) {
      resolve(true);
      return;
    }
    if (process.platform === "win32" && child.pid) {
      execFile(
        "taskkill",
        ["/pid", String(child.pid), "/T", "/F"],
        { windowsHide: true, timeout: 5000 },
        (err) => {
          resolve(!err || child.exitCode !== null);
        }
      );
      return;
    }
    try {
      child.kill("SIGTERM");
      setTimeout(() => {
        if (child.exitCode === null) {
          try {
            child.kill("SIGKILL");
          } catch {}
        }
        resolve(true);
      }, 500);
    } catch {
      resolve(true);
    }
  });
}

/**
 * 启动一个新的 ACP 会话，封装完整的握手、抓包、权限回调与生命周期管理
 */
export async function spawnAcpSession({
  id,
  agentKey,
  cwd,
  policy = "write",
  model = "",
  caller = "Hub",
  groupId = "hub",
  source = "hub-runtime",
  startTimeoutMs = 45_000,
  onPermissionRequest = null,
  onExit = null,
  enableTrace = true,
}) {
  const resolvedCwd = path.resolve(cwd || process.cwd());
  if (!existsSync(resolvedCwd)) {
    mkdirSync(resolvedCwd, { recursive: true });
  }

  const spawnSpec = buildAgentSpawnSpec(agentKey, { model, policy });
  const env = buildChildEnv();
  const { execPath, prefixArgs } = resolveExecutable(spawnSpec.command, env);

  const child = spawn(execPath, [...prefixArgs, ...spawnSpec.args], {
    cwd: resolvedCwd,
    shell: false,
    windowsHide: true,
    stdio: ["pipe", "pipe", "pipe"],
    env,
  });

  const stderrLines = [];
  child.stderr.on("data", (d) => {
    const text = String(d).trim();
    if (text) {
      stderrLines.push(text);
      if (stderrLines.length > 30) stderrLines.shift();
    }
  });

  let exitResolved = false;
  let resolveExit;
  const exited = new Promise((resolve) => {
    resolveExit = (info) => {
      if (exitResolved) return;
      exitResolved = true;
      resolve(info);
    };
  });

  child.on("error", (err) => resolveExit({ code: -1, error: err }));
  child.on("exit", (code, signal) => resolveExit({ code, signal }));
  child.on("close", (code, signal) => resolveExit({ code, signal }));

  const tap = enableTrace
    ? createTraceTap({
        traceId: id,
        agent: agentKey,
        title: spawnSpec.title,
        caller,
        groupId,
        source,
        cwd: resolvedCwd,
        childStdin: child.stdin,
        childStdout: child.stdout,
      })
    : null;

  let closingPromise = null;
  const pendingPermissions = new Set();

  const state = {
    id,
    agentKey,
    title: spawnSpec.title,
    model: spawnSpec.effectiveModel,
    cwd: resolvedCwd,
    policy,
    busy: false,
    generation: 0,
    lastActivityAt: Date.now(),
    child,
    tap,
    exited: false,
    isolated: false,
    activeCancel: null,
    onPermissionRequest,

    /**
     * 取消全部挂起的权限请求（通常在打断/取消/关闭时调用）
     */
    cancelPendingPermissions() {
      for (const cancelFn of Array.from(pendingPermissions)) {
        try {
          cancelFn();
        } catch {}
      }
      pendingPermissions.clear();
    },

    /**
     * 请求取消当前活跃回合
     */
    cancelActiveTurn(reason = "explicit_cancel") {
      if (typeof state.activeCancel === "function") {
        state.activeCancel(reason);
        return true;
      }
      return false;
    },

    /**
     * 幂等关闭会话并确认回收子进程树
     */
    async close(reason = "explicit_close") {
      if (closingPromise) return closingPromise;
      closingPromise = (async () => {
        state.cancelPendingPermissions();
        tap?.logEvent("session_close", { reason });
        tap?.close();
        try {
          state.session?.dispose();
          state.conn?.close();
        } catch {
          // 忽略关闭阶段异常
        }
        const confirmed = await killChildProcessTree(child);
        if (!confirmed) {
          state.isolated = true;
        }
        state.exited = true;
      })();
      return closingPromise;
    },

    /**
     * 执行单轮对话（串行、代次隔离、支持取消与实时流式回调）
     */
    async runTurn({
      prompt,
      policy: turnPolicy,
      timeoutMinutes = 15,
      signal = null,
      onProgress = null,
      onUpdate = null,
      onPermissionRequest: turnPermHandler = null,
    }) {
      if (state.exited || state.isolated) {
        throw new Error(`会话 ${state.id} 的底层进程已退出或隔离，请重新发起。`);
      }
      if (state.busy) {
        throw new Error(`会话 ${state.id} 正在执行另一轮任务，请等待完成或先取消。`);
      }
      if (signal?.aborted) {
        throw new Error(`请求在派发前已被取消（会话 ${state.id}）。`);
      }

      state.busy = true;
      const myGen = ++state.generation;
      state.lastActivityAt = Date.now();
      if (turnPolicy) state.policy = turnPolicy;
      const prevPermHandler = state.onPermissionRequest;
      if (turnPermHandler) state.onPermissionRequest = turnPermHandler;

      tap?.logEvent("turn_start", { policy: state.policy, generation: myGen, promptChars: prompt.length });
      const { session, ctx } = state;
      let output = "";
      let stopReason = "unknown";
      const toolCalls = [];
      let cancelRequested = false;
      let closeReason = "timeout";

      let rejectTurn;
      const cancelPromise = new Promise((_, reject) => {
        rejectTurn = reject;
      });

      let graceTimer = null;
      const triggerCancel = (reason, msg) => {
        if (cancelRequested) return;
        cancelRequested = true;
        closeReason = reason;
        state.cancelPendingPermissions();
        ctx.notify(methods.agent.session.cancel, { sessionId: session.sessionId }).catch(() => {});
        if (!graceTimer) {
          graceTimer = setTimeout(() => {
            rejectTurn(new Error(msg || `回合取消超时（${reason}），已强制回收会话 ${state.id}`));
          }, 5000);
        }
      };

      state.activeCancel = (reason) => triggerCancel(reason, `回合已由控制面中止（${reason}）`);

      const timer = setTimeout(() => {
        triggerCancel("turn_timeout", `回合执行超过 ${timeoutMinutes} 分钟且取消超时，已关闭会话 ${state.id}。`);
      }, timeoutMinutes * 60_000);

      const onAbort = () => triggerCancel("host_abort", `宿主已取消请求，已中止会话 ${state.id}。`);
      if (signal) {
        signal.addEventListener("abort", onAbort, { once: true });
      }

      const heartbeat = setInterval(() => {
        if (typeof onProgress === "function") {
          onProgress(`[${state.title}] working (${toolCalls.length} tools so far)...`);
        }
      }, 15_000);
      heartbeat.unref?.();

      const promptPromise = session.prompt(prompt);
      const promptWatcher = promptPromise.then(
        () => new Promise(() => {}),
        (err) => {
          throw err;
        }
      );

      try {
        onProgress?.(`[${state.title}] prompt sent`);
        for (;;) {
          const msg = await Promise.race([session.nextUpdate(), promptWatcher, cancelPromise]);
          // 丢弃旧代次的迟到更新
          if (state.generation !== myGen) {
            break;
          }
          state.lastActivityAt = Date.now();
          if (msg.kind === "stop") {
            stopReason = msg.stopReason ?? (cancelRequested ? "cancelled" : "end_turn");
            break;
          }
          const u = msg.update;
          if (u.sessionUpdate === "agent_message_chunk" && u.content?.type === "text") {
            output += u.content.text;
            onUpdate?.({ type: "text_chunk", text: u.content.text, generation: myGen });
          } else if (u.sessionUpdate === "tool_call") {
            const tName = u.title ?? u.kind ?? "tool";
            toolCalls.push(tName);
            onProgress?.(`[${state.title}] tool: ${String(tName).slice(0, 80)}`);
            onUpdate?.({ type: "tool_call", title: tName, kind: u.kind ?? "other", generation: myGen });
          }
        }
        tap?.logEvent("turn_end", { stopReason, generation: myGen, outputChars: output.length, toolCount: toolCalls.length });
        return {
          text: output.trim(),
          stopReason,
          toolCalls,
          cancelled: cancelRequested || stopReason === "cancelled",
        };
      } catch (err) {
        if (cancelRequested) {
          await state.close(closeReason);
        }
        throw err;
      } finally {
        clearInterval(heartbeat);
        clearTimeout(timer);
        if (graceTimer) clearTimeout(graceTimer);
        if (signal) signal.removeEventListener("abort", onAbort);
        state.activeCancel = null;
        state.onPermissionRequest = prevPermHandler;
        state.lastActivityAt = Date.now();
        state.busy = false;
      }
    },
  };

  exited.then(({ code, signal, error }) => {
    state.exited = true;
    state.cancelPendingPermissions();
    tap?.logEvent("process_exit", { code, signal: signal ?? null, error: error?.message ?? null });
    onExit?.({ id, code, signal, error });
  });

  const app = client({ name: "acp-hub-adapter" }).onRequest(
    methods.client.session.requestPermission,
    async (params) => {
      const kind = params.toolCall?.kind ?? "other";
      const title = params.toolCall?.title ?? kind;
      const opts = params.options ?? [];
      const pick = (...kinds) => opts.find((o) => kinds.includes(o.kind));

      // ask 策略下，将写操作或需要裁决的请求交由外部交互审批处理器挂起
      if (state.policy === "ask" && typeof state.onPermissionRequest === "function") {
        return await new Promise((resolve) => {
          let settled = false;
          const finish = (result) => {
            if (settled) return;
            settled = true;
            pendingPermissions.delete(cancelSelf);
            resolve(result);
          };
          const cancelSelf = () => finish({ outcome: { outcome: "cancelled" } });
          pendingPermissions.add(cancelSelf);

          Promise.resolve(
            state.onPermissionRequest({
              sessionId: state.id,
              generation: state.generation,
              kind,
              title,
              options: opts,
              rawParams: params,
            })
          )
            .then((decision) => {
              if (!decision || decision.cancelled) {
                tap?.logEvent("permission", { kind, title, policy: "ask", allowed: false, via: "cancelled" });
                finish({ outcome: { outcome: "cancelled" } });
                return;
              }
              // 严格校验 optionId 必须来自原始 ACP options 列表
              const valid = opts.find((o) => o.optionId === decision.optionId);
              if (!valid) {
                const fallback = decision.approved ? pick("allow_once", "allow_always") : pick("reject_once", "reject_always");
                tap?.logEvent("permission", { kind, title, policy: "ask", allowed: Boolean(decision.approved && fallback), via: "human" });
                finish(fallback ? { outcome: { outcome: "selected", optionId: fallback.optionId } } : { outcome: { outcome: "cancelled" } });
                return;
              }
              tap?.logEvent("permission", { kind, title, policy: "ask", allowed: valid.kind?.startsWith("allow"), optionId: valid.optionId, via: "human" });
              finish({ outcome: { outcome: "selected", optionId: valid.optionId } });
            })
            .catch(() => {
              finish({ outcome: { outcome: "cancelled" } });
            });
        });
      }

      const deny = state.policy === "readonly" && WRITE_KINDS.has(kind);
      const choice = deny ? pick("reject_once", "reject_always") : pick("allow_once", "allow_always");
      tap?.logEvent("permission", { kind, title, policy: state.policy, allowed: !deny && Boolean(choice) });
      if (!choice) return { outcome: { outcome: "cancelled" } };
      return { outcome: { outcome: "selected", optionId: choice.optionId } };
    }
  );

  const stream = enableTrace
    ? ndJsonStream(tap.writable, tap.readable)
    : ndJsonStream(child.stdin, child.stdout);
  const conn = app.connect(stream);
  const ctx = conn.agent;

  let startTimer = null;
  try {
    const startTimeout = new Promise((_, reject) => {
      startTimer = setTimeout(() => {
        reject(new Error(`${spawnSpec.title} 启动或建会话超时（超过 ${Math.round(startTimeoutMs / 1000)} 秒）`));
      }, startTimeoutMs);
    });

    await Promise.race([
      (async () => {
        await ctx.request(methods.agent.initialize, {
          protocolVersion: PROTOCOL_VERSION,
          clientCapabilities: { fs: { readTextFile: false, writeTextFile: false }, terminal: false },
          clientInfo: { name: "acp-hub-adapter", version: "2.0.0" },
        });
        const session = await ctx.buildSession(resolvedCwd).start();
        state.conn = conn;
        state.ctx = ctx;
        state.session = session;
        tap?.logEvent("session_ready", { model: state.model });
      })(),
      exited.then(({ code, error }) => {
        const tail = stderrLines.slice(-5).join(" | ");
        const errMsg = error ? error.message : `code ${code}`;
        throw new Error(`${spawnSpec.title} 在握手前退出 (${errMsg})${tail ? `: ${tail}` : ""}`);
      }),
      startTimeout,
    ]);
    return state;
  } catch (err) {
    await state.close("start_failed");
    throw err;
  } finally {
    if (startTimer) clearTimeout(startTimer);
  }
}
