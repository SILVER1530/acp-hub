#!/usr/bin/env node
/**
 * 有状态的 MCP-to-ACP 桥接服务（v2 兼容升级版）：
 * - 复用 src/acp-adapter.mjs（无 shell: true 拼接、统一进程生命周期与权限策略）
 * - 100% 向后兼容原有 acp_ask / acp_list_sessions / acp_close_session 工具 Schema 与返回结构
 * - 可选连接本机 Hub Daemon (127.0.0.1:4318) 认证长轮询控制面，支持从看板精准取消 IDE 发起的活跃回合；
 *   Daemon 离线时静默降级，绝不影响正常 MCP 调用。
 */
import crypto from "node:crypto";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { z } from "zod";
import { AGENTS } from "./agents.config.mjs";
import { spawnAcpSession } from "./acp-adapter.mjs";
import { readLocalBridgeToken } from "./runtime/auth.mjs";

const ROOT_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const DATA_DIR = path.join(ROOT_DIR, "data");
const HUB_BASE_URL = process.env.ACP_HUB_URL || "http://127.0.0.1:4318";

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
const bridgeInstanceId = `bridge-${crypto.randomBytes(4).toString("hex")}`;

const sessions = new Map();
let sessionSeq = 0;
const SESSION_IDLE_TTL_MS = 15 * 60_000;

const idleReaper = setInterval(() => {
  const now = Date.now();
  for (const state of Array.from(sessions.values())) {
    if (!state.busy && now - (state.lastActivityAt ?? now) > SESSION_IDLE_TTL_MS) {
      state.tap?.logEvent("idle_reap", { idleMs: now - state.lastActivityAt });
      state.close("idle_reap").catch(() => {});
      sessions.delete(state.id);
    }
  }
}, 60_000);
idleReaper.unref?.();

// ==================== 可选 Hub Daemon 认证长轮询控制面 ====================
async function syncBridgeRegistration() {
  const token = readLocalBridgeToken(DATA_DIR);
  if (!token) return false;
  try {
    const list = Array.from(sessions.values()).map((s) => ({
      sessionId: s.id,
      agent: s.agentKey,
      title: s.title,
      model: s.model,
      cwd: s.cwd,
      policy: s.policy,
      busy: s.busy,
      generation: s.generation,
    }));
    const res = await fetch(`${HUB_BASE_URL}/api/v2/bridge/register`, {
      method: "POST",
      headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
      body: JSON.stringify({ bridgeInstanceId, sessions: list }),
      signal: AbortSignal.timeout(3000),
    });
    return res.ok;
  } catch {
    return false;
  }
}

let pollStopped = false;
async function startControlPollLoop() {
  while (!pollStopped) {
    const token = readLocalBridgeToken(DATA_DIR);
    if (!token || sessions.size === 0) {
      await new Promise((r) => setTimeout(r, 5000));
      continue;
    }
    try {
      await syncBridgeRegistration();
      const res = await fetch(
        `${HUB_BASE_URL}/api/v2/bridge/poll?bridgeInstanceId=${encodeURIComponent(bridgeInstanceId)}`,
        {
          headers: { Authorization: `Bearer ${token}` },
          signal: AbortSignal.timeout(25_000),
        }
      );
      if (!res.ok) {
        await new Promise((r) => setTimeout(r, 5000));
        continue;
      }
      const data = await res.json();
      for (const cmd of data.commands || []) {
        if (cmd.type === "cancel_session" && cmd.sessionId) {
          const st = sessions.get(cmd.sessionId);
          const cancelled = st ? st.cancelActiveTurn(cmd.reason || "dashboard_cancel") : false;
          await fetch(`${HUB_BASE_URL}/api/v2/bridge/ack`, {
            method: "POST",
            headers: { "Content-Type": "application/json", Authorization: `Bearer ${token}` },
            body: JSON.stringify({
              bridgeInstanceId,
              commandId: cmd.commandId,
              sessionId: cmd.sessionId,
              cancelled,
            }),
            signal: AbortSignal.timeout(3000),
          }).catch(() => {});
        }
      }
    } catch {
      await new Promise((r) => setTimeout(r, 5000));
    }
  }
}

// 后台启动长轮询（不影响 MCP 主进程生命周期）
startControlPollLoop().catch(() => {});

const server = new McpServer({
  name: "acp-bridge",
  version: "2.0.0",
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
        .describe("可选：显式指定模型 ID（仅新建会话时生效）"),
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
        const id = `${targetAgent}-${++sessionSeq}`;
        state = await spawnAcpSession({
          id,
          agentKey: targetAgent,
          cwd,
          policy,
          model,
          caller: defaultCaller,
          groupId: bridgeGroupId,
          source: "mcp-bridge",
          onExit: () => {
            sessions.delete(id);
            syncBridgeRegistration().catch(() => {});
          },
        });
        sessions.set(id, state);
      }

      syncBridgeRegistration().catch(() => {});

      const progressToken = extra?._meta?.progressToken;
      let progressSeq = 0;
      const onProgress = (message) => {
        if (progressToken == null || typeof extra?.sendNotification !== "function") return;
        progressSeq++;
        extra
          .sendNotification({
            method: "notifications/progress",
            params: { progressToken, progress: progressSeq, message },
          })
          .catch(() => {});
      };

      const result = await state.runTurn({
        prompt,
        policy,
        timeoutMinutes,
        signal: extra?.signal ?? null,
        onProgress,
      });

      syncBridgeRegistration().catch(() => {});

      const headerLines = [
        `[sessionId: ${state.id} | agent: ${state.title} | model: ${state.model} | policy: ${state.policy} | stop: ${result.stopReason}]`,
        `[cwd: ${state.cwd}]`,
      ];
      if (result.toolCalls.length > 0) {
        headerLines.push(
          `[tools: ${result.toolCalls.slice(0, 12).join(", ")}${result.toolCalls.length > 12 ? ` ...(+${result.toolCalls.length - 12})` : ""}]`
        );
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
      sessions.delete(sessionId);
      await state.close("explicit_close");
      syncBridgeRegistration().catch(() => {});
      return { content: [{ type: "text", text: `已关闭会话 ${sessionId}。` }] };
    }
    const count = sessions.size;
    const all = Array.from(sessions.values());
    sessions.clear();
    await Promise.all(all.map((s) => s.close("explicit_close_all")));
    syncBridgeRegistration().catch(() => {});
    return { content: [{ type: "text", text: `已关闭全部 ${count} 个活跃会话。` }] };
  }
);

async function shutdown() {
  pollStopped = true;
  clearInterval(idleReaper);
  await Promise.all(Array.from(sessions.values()).map((s) => s.close("process_shutdown")));
  process.exit(0);
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

const transport = new StdioServerTransport();
await server.connect(transport);
