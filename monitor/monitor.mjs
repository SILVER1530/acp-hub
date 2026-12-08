#!/usr/bin/env node
/**
 * ACP 通信监控与性能分析面板服务端（零外部依赖，纯 Node HTTP + SSE）。
 * 提供：
 * - 增量缓存的会话摘要列表 (/api/traces)
 * - 跨会话全局聚合分析与瓶颈统计 (/api/overview)
 * - 单会话逐轮耗时、TTFT、Token 拆解与工具耗时明细 (/api/traces/:file)
 * - 历史抓包清理 (DELETE /api/traces/:file) 与 SSE 实时推送 (/api/events)
 *
 * 用法：
 *   node monitor.mjs [--port 4318]
 */
import { execFile } from "node:child_process";
import http from "node:http";
import {
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  realpathSync,
  statSync,
  unlinkSync,
  watch,
  writeFileSync,
} from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { HubStore } from "../src/runtime/store.mjs";
import { HubAuth } from "../src/runtime/auth.mjs";
import { RoomRuntime } from "../src/runtime/room-runtime.mjs";
import { createV2HttpHandler } from "../src/runtime/http-v2.mjs";
import { WorktreeManager } from "../src/runtime/worktree-manager.mjs";
import { A2AServer } from "../src/a2a/server.mjs";
import { A2AClient } from "../src/a2a/client.mjs";

const MONITOR_DIR = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(MONITOR_DIR, "..");
const TRACES_DIR = path.join(ROOT_DIR, "traces");
const DATA_DIR = path.join(ROOT_DIR, "data");
const HUB_HTML_PATH = path.join(MONITOR_DIR, "hub.html");
const HTML_PATH = path.join(MONITOR_DIR, "monitor.html");
const MODELS_CONFIG_PATH = path.join(ROOT_DIR, "acp-models.json");

mkdirSync(TRACES_DIR, { recursive: true });
const REAL_TRACES_DIR = realpathSync(TRACES_DIR);

const argv = process.argv.slice(2);
const portIdx = argv.indexOf("--port");
const PORT = portIdx !== -1 && argv[portIdx + 1] ? Number(argv[portIdx + 1]) : 4318;

// 基于 (mtimeMs, size) 的增量解析缓存，避免每次刷新重复解析未变化的历史日志
const summaryCache = new Map();

/**
 * 校验并解析 traces 目录下的安全文件路径，防止路径穿越与符号链接越界
 */
function resolveSafeTracePath(rawName) {
  if (!rawName || typeof rawName !== "string") return null;
  if (rawName.includes("/") || rawName.includes("\\") || rawName.includes("..")) return null;
  if (!rawName.endsWith(".jsonl")) return null;
  const candidate = path.join(REAL_TRACES_DIR, rawName);
  if (!existsSync(candidate)) return null;
  try {
    const lstat = lstatSync(candidate);
    if (!lstat.isFile()) return null;
    const real = realpathSync(candidate);
    if (!real.startsWith(REAL_TRACES_DIR + path.sep)) return null;
    return real;
  } catch {
    return null;
  }
}

/**
 * 计算数组的百分位数（p50 / p95）
 */
function percentile(nums, p) {
  if (!nums.length) return null;
  const sorted = [...nums].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx];
}

/**
 * 从工具调用中提炼简短可读的动作摘要，保留完整命令供展开查看
 */
function summarizeToolTitle(rawTitle, kind, rawInput) {
  if (rawInput && typeof rawInput.toolSummary === "string" && rawInput.toolSummary.trim()) {
    return rawInput.toolSummary.trim();
  }
  const s = String(rawTitle ?? kind ?? "tool").replace(/\s+/g, " ").trim();
  if (s.length <= 48) return s;
  if (/^rg\b/.test(s)) {
    const last = s.split(/\s+/).pop();
    return `rg 搜索 (${last && last.length < 28 ? last : "代码"})`;
  }
  if (/^node\s+--check/.test(s)) return "node 语法检查";
  if (/^Get-ChildItem\b/.test(s)) return "列出目录文件";
  if (/^Get-Content\b/.test(s)) return "读取文件内容";
  if (/^Get-Item\b/.test(s)) return "检查文件信息";
  return s.slice(0, 45) + "…";
}

/**
 * 解析单个 .jsonl 抓包文件，提取逐轮性能指标、工具耗时与原始帧列表
 */
function parseTraceFile(fileName, fullPath) {
  const stat = statSync(fullPath);
  const raw = readFileSync(fullPath, "utf8");
  const lines = raw.split(/\r?\n/).filter(Boolean);
  const records = [];
  for (const line of lines) {
    try {
      records.push(JSON.parse(line));
    } catch {
      // 忽略写入过程中的半行
    }
  }

  const meta = records.find((r) => r.type === "meta") ?? {};
  const firstTs = records[0]?.ts ?? stat.birthtimeMs;
  const lastTs = records[records.length - 1]?.ts ?? firstTs;

  let txCount = 0;
  let rxCount = 0;
  let totalWireBytes = 0;
  let permAllowed = 0;
  let permDenied = 0;
  let initTxTs = null;
  let initRxTs = null;
  let sessionReadyTs = null;
  let contextOccupancy = null;
  let sessionTitle = "";
  let firstPromptPreview = "";
  let detectedModel = "";
  let explicitModel = "";

  const pendingPrompts = new Map(); // jsonrpc id -> turn object
  const turnDetails = [];
  let activeTurn = null;

  const toolMap = new Map(); // toolCallId -> tool object
  const toolDetails = [];

  for (const r of records) {
    if (r.type === "wire") {
      if (r.dir === "tx") txCount++;
      else rxCount++;
      totalWireBytes += Buffer.byteLength(JSON.stringify(r.msg ?? {}), "utf8");

      const m = r.msg ?? {};
      if (r.dir === "tx" && m.method === "initialize" && initTxTs === null) {
        initTxTs = r.ts;
      }
      if (r.dir === "rx" && m.result?.protocolVersion && initRxTs === null) {
        initRxTs = r.ts;
      }
      if (r.dir === "rx" && m.result?.sessionId && sessionReadyTs === null) {
        sessionReadyTs = r.ts;
      }

      if (r.dir === "tx" && m.method === "session/prompt") {
        const promptText = (m.params?.prompt ?? []).map((p) => p.text ?? "").join("\n");
        if (!firstPromptPreview && promptText.trim()) {
          const oneLine = promptText.replace(/\s+/g, " ").trim();
          firstPromptPreview = oneLine.length > 42 ? oneLine.slice(0, 42) + "…" : oneLine;
        }
        const turnObj = {
          turn: turnDetails.length + 1,
          id: m.id ?? null,
          startTs: r.ts,
          firstChunkTs: null,
          endTs: null,
          ttftMs: null,
          durationMs: null,
          stopReason: "running",
          promptChars: promptText.length,
          outputChars: 0,
          usage: null,
        };
        turnDetails.push(turnObj);
        if (m.id != null) pendingPrompts.set(m.id, turnObj);
        activeTurn = turnObj;
      }

      if (r.dir === "rx" && m.method === "session/update") {
        const u = m.params?.update ?? {};
        if (u.sessionUpdate === "session_info_update" && typeof u.title === "string" && u.title.trim()) {
          sessionTitle = u.title.trim();
        }
        if (
          activeTurn &&
          activeTurn.firstChunkTs === null &&
          (u.sessionUpdate === "agent_message_chunk" || u.sessionUpdate === "agent_thought_chunk")
        ) {
          activeTurn.firstChunkTs = r.ts;
          activeTurn.ttftMs = Math.max(0, r.ts - activeTurn.startTs);
        }
        if (activeTurn && u.sessionUpdate === "agent_message_chunk" && u.content?.text) {
          activeTurn.outputChars += u.content.text.length;
        }
        if (u.sessionUpdate === "tool_call") {
          const tid = u.toolCallId ?? `${r.ts}-${toolDetails.length}`;
          let tObj = toolMap.get(tid);
          const rawTitle = u.title ?? u.name ?? u.kind ?? "tool";
          if (!tObj) {
            tObj = {
              id: tid,
              kind: u.kind ?? "other",
              title: rawTitle,
              shortTitle: summarizeToolTitle(rawTitle, u.kind, u.rawInput),
              status: u.status ?? "in_progress",
              startTs: r.ts,
              endTs: null,
              durationMs: null,
            };
            toolMap.set(tid, tObj);
            toolDetails.push(tObj);
          } else {
            if (u.status) tObj.status = u.status;
            if (u.title) {
              tObj.title = u.title;
              tObj.shortTitle = summarizeToolTitle(u.title, u.kind ?? tObj.kind, u.rawInput);
            }
          }
        } else if (u.sessionUpdate === "tool_call_update") {
          const tid = u.toolCallId;
          const tObj = tid ? toolMap.get(tid) : null;
          if (tObj) {
            if (u.status) tObj.status = u.status;
            if (u.status === "completed" || u.status === "failed") {
              tObj.endTs = r.ts;
              tObj.durationMs = Math.max(0, r.ts - tObj.startTs);
            }
          }
        } else if (u.sessionUpdate === "usage_update") {
          if (typeof u.used === "number" && typeof u.size === "number") {
            contextOccupancy = { used: u.used, size: u.size };
          }
        }
      }

      if (r.dir === "rx" && (m.result?.stopReason || m.error)) {
        const usageModel = m.result?._meta?.quota?.token_count?.model_usage?.[0]?.model;
        if (typeof usageModel === "string" && usageModel.trim()) {
          detectedModel = usageModel.trim();
        }
        const turnObj = (m.id != null ? pendingPrompts.get(m.id) : null) ?? activeTurn;
        if (turnObj) {
          turnObj.endTs = r.ts;
          turnObj.durationMs = Math.max(0, r.ts - turnObj.startTs);
          turnObj.stopReason = m.error ? "error" : m.result?.stopReason ?? "end_turn";
          if (m.result?.usage && typeof m.result.usage === "object") {
            const uncachedInput = Number(m.result.usage.inputTokens ?? 0);
            const cachedRead = Number(m.result.usage.cachedReadTokens ?? 0);
            turnObj.usage = {
              uncachedInputTokens: uncachedInput,
              cachedReadTokens: cachedRead,
              totalInputTokens: uncachedInput + cachedRead,
              outputTokens: Number(m.result.usage.outputTokens ?? 0),
              thoughtTokens: Number(m.result.usage.thoughtTokens ?? 0),
              totalTokens: Number(m.result.usage.totalTokens ?? 0),
            };
          }
          if (m.id != null) pendingPrompts.delete(m.id);
          if (activeTurn === turnObj) activeTurn = null;
        }
      }
    } else if (r.type === "event") {
      if (r.event === "permission") {
        if (r.allowed) permAllowed++;
        else permDenied++;
      } else if (r.event === "session_ready" && typeof r.model === "string" && r.model.trim() && r.model !== "default") {
        explicitModel = r.model.trim();
      } else if ((r.event === "session_close" || r.event === "process_exit") && activeTurn && activeTurn.stopReason === "running") {
        activeTurn.stopReason = "interrupted";
        activeTurn.endTs = r.ts;
        activeTurn.durationMs = Math.max(0, r.ts - activeTurn.startTs);
        activeTurn = null;
      }
    }
  }

  // 若会话已停止写入超过 5 分钟仍停在 running（如父进程超时强杀未写 session_close），修正为 interrupted
  const STALE_RUNNING_MS = 5 * 60_000;
  if (Date.now() - lastTs > STALE_RUNNING_MS) {
    for (const t of turnDetails) {
      if (t.stopReason === "running") {
        t.stopReason = "interrupted";
        t.endTs = lastTs;
        t.durationMs = Math.max(0, lastTs - t.startTs);
      }
    }
  }

  // 聚合会话级 Token 用量（inputTokens 与 cachedReadTokens 在 ACP 中为分列字段）
  const usageTurns = turnDetails.filter((t) => t.usage);
  const aggregatedUsage = usageTurns.length
    ? (() => {
        const uncachedInputTokens = usageTurns.reduce((s, t) => s + t.usage.uncachedInputTokens, 0);
        const cachedReadTokens = usageTurns.reduce((s, t) => s + t.usage.cachedReadTokens, 0);
        const totalInputTokens = uncachedInputTokens + cachedReadTokens;
        return {
          uncachedInputTokens,
          cachedReadTokens,
          totalInputTokens,
          outputTokens: usageTurns.reduce((s, t) => s + t.usage.outputTokens, 0),
          thoughtTokens: usageTurns.reduce((s, t) => s + t.usage.thoughtTokens, 0),
          totalTokens: usageTurns.reduce((s, t) => s + t.usage.totalTokens, 0),
          cacheRate: totalInputTokens > 0 ? Math.round((cachedReadTokens / totalInputTokens) * 1000) / 10 : 0,
          coveredTurns: usageTurns.length,
        };
      })()
    : null;

  const validTtfts = turnDetails.map((t) => t.ttftMs).filter((v) => typeof v === "number");
  const validTurnDurs = turnDetails.map((t) => t.durationMs).filter((v) => typeof v === "number");

  const agentKey = String(meta.agent ?? "unknown");
  const agentTitle = String(meta.title ?? meta.agent ?? "Agent");
  const sourceVal = String(meta.source ?? "unknown");
  const caller =
    typeof meta.caller === "string" && meta.caller.trim()
      ? meta.caller.trim()
      : sourceVal === "orchestrator"
        ? "Orchestrator"
        : sourceVal === "mcp-bridge"
          ? agentKey === "codex"
            ? "Antigravity"
            : agentKey === "agy"
              ? "Codex"
              : "MCP Client"
          : "Client";
  const pairLabel = `${caller} → ${agentTitle}`;

  const summary = {
    file: fileName,
    traceId: String(meta.traceId ?? fileName),
    sessionTitle: sessionTitle || firstPromptPreview || `${agentTitle} Session`,
    agent: agentKey,
    caller,
    pairLabel,
    groupId: typeof meta.groupId === "string" ? meta.groupId : "",
    model: detectedModel || explicitModel || "default",
    title: agentTitle,
    source: sourceVal,
    cwd: String(meta.cwd ?? ""),
    startedAt: firstTs,
    updatedAt: lastTs,
    durationMs: Math.max(0, lastTs - firstTs),
    coldStartMs: initTxTs && sessionReadyTs ? Math.max(0, sessionReadyTs - initTxTs) : null,
    initMs: initTxTs && initRxTs ? Math.max(0, initRxTs - initTxTs) : null,
    avgTtftMs: validTtfts.length ? Math.round(validTtfts.reduce((a, b) => a + b, 0) / validTtfts.length) : null,
    avgTurnMs: validTurnDurs.length ? Math.round(validTurnDurs.reduce((a, b) => a + b, 0) / validTurnDurs.length) : null,
    txCount,
    rxCount,
    totalWireBytes,
    turns: turnDetails.length,
    toolCalls: toolDetails.length,
    permAllowed,
    permDenied,
    usage: aggregatedUsage,
    contextOccupancy,
    turnDetails,
    toolDetails,
  };

  summaryCache.set(fileName, { mtimeMs: stat.mtimeMs, size: stat.size, summary });
  return { summary, records };
}

/**
 * 列出 traces 目录下的所有会话摘要（带增量缓存）
 */
function listTraceSummaries() {
  if (!existsSync(REAL_TRACES_DIR)) return [];
  const files = readdirSync(REAL_TRACES_DIR).filter((f) => f.endsWith(".jsonl"));
  const fileSet = new Set(files);
  for (const cachedName of summaryCache.keys()) {
    if (!fileSet.has(cachedName)) summaryCache.delete(cachedName);
  }

  const items = [];
  for (const f of files) {
    const safePath = resolveSafeTracePath(f);
    if (!safePath) continue;
    try {
      const stat = statSync(safePath);
      const cached = summaryCache.get(f);
      if (cached && cached.mtimeMs === stat.mtimeMs && cached.size === stat.size) {
        items.push(cached.summary);
      } else {
        items.push(parseTraceFile(f, safePath).summary);
      }
    } catch {
      // 忽略并发删除或损坏文件
    }
  }
  items.sort((a, b) => b.updatedAt - a.updatedAt);
  return items;
}

/**
 * 汇总跨会话的全局统计与各 Agent 对比指标
 */
function buildOverview(summaries) {
  const coldStarts = [];
  const ttfts = [];
  const turnDurs = [];
  const byAgent = new Map();
  const slowToolGroups = new Map();
  let totalTurns = 0;
  let totalTools = 0;
  let totalWireBytes = 0;
  let totalUncachedInput = 0;
  let totalInput = 0;
  let totalOutput = 0;
  let totalCached = 0;
  let totalThought = 0;
  let coveredTurns = 0;

  for (const s of summaries) {
    if (typeof s.coldStartMs === "number") coldStarts.push(s.coldStartMs);
    totalTurns += s.turns;
    totalTools += s.toolCalls;
    totalWireBytes += s.totalWireBytes;

    if (s.usage) {
      totalUncachedInput += s.usage.uncachedInputTokens;
      totalInput += s.usage.totalInputTokens;
      totalOutput += s.usage.outputTokens;
      totalCached += s.usage.cachedReadTokens;
      totalThought += s.usage.thoughtTokens;
      coveredTurns += s.usage.coveredTurns ?? 0;
    }

    for (const t of s.turnDetails ?? []) {
      if (typeof t.ttftMs === "number") ttfts.push(t.ttftMs);
      if (typeof t.durationMs === "number") turnDurs.push(t.durationMs);
    }

    for (const tool of s.toolDetails ?? []) {
      if (typeof tool.durationMs === "number") {
        const shortTitle = tool.shortTitle ?? tool.title;
        const groupKey = `${s.title}::${shortTitle}`;
        let g = slowToolGroups.get(groupKey);
        if (!g) {
          g = {
            agent: s.title,
            shortTitle,
            title: tool.title,
            kind: tool.kind,
            count: 0,
            failedCount: 0,
            totalMs: 0,
            maxMs: 0,
            file: s.file,
          };
          slowToolGroups.set(groupKey, g);
        }
        g.count++;
        if (tool.status === "failed") g.failedCount++;
        g.totalMs += tool.durationMs;
        if (tool.durationMs > g.maxMs) {
          g.maxMs = tool.durationMs;
          g.title = tool.title;
          g.file = s.file;
        }
      }
    }

    const bucket = byAgent.get(s.agent) ?? {
      agent: s.agent,
      title: s.title,
      sessions: 0,
      turns: 0,
      tools: 0,
      ttfts: [],
      turnDurs: [],
      coldStarts: [],
      tokens: 0,
      cached: 0,
    };
    bucket.sessions++;
    bucket.turns += s.turns;
    bucket.tools += s.toolCalls;
    if (typeof s.coldStartMs === "number") bucket.coldStarts.push(s.coldStartMs);
    for (const t of s.turnDetails ?? []) {
      if (typeof t.ttftMs === "number") bucket.ttfts.push(t.ttftMs);
      if (typeof t.durationMs === "number") bucket.turnDurs.push(t.durationMs);
    }
    if (s.usage) {
      bucket.tokens += s.usage.totalTokens;
      bucket.cached += s.usage.cachedReadTokens;
    }
    byAgent.set(s.agent, bucket);
  }

  const slowTools = Array.from(slowToolGroups.values())
    .map((g) => ({
      ...g,
      avgMs: Math.round(g.totalMs / g.count),
      durationMs: g.maxMs,
      status: g.failedCount > 0 ? "failed" : "completed",
    }))
    .sort((a, b) => b.totalMs - a.totalMs);

  const agentStats = Array.from(byAgent.values()).map((b) => ({
    agent: b.agent,
    title: b.title,
    sessions: b.sessions,
    turns: b.turns,
    tools: b.tools,
    avgColdStartMs: b.coldStarts.length ? Math.round(b.coldStarts.reduce((x, y) => x + y, 0) / b.coldStarts.length) : null,
    avgTtftMs: b.ttfts.length ? Math.round(b.ttfts.reduce((x, y) => x + y, 0) / b.ttfts.length) : null,
    avgTurnMs: b.turnDurs.length ? Math.round(b.turnDurs.reduce((x, y) => x + y, 0) / b.turnDurs.length) : null,
    tokens: b.tokens,
    cached: b.cached,
  }));

  return {
    totalSessions: summaries.length,
    totalTurns,
    totalTools,
    totalWireBytes,
    p50ColdStartMs: percentile(coldStarts, 50),
    p95ColdStartMs: percentile(coldStarts, 95),
    p50TtftMs: percentile(ttfts, 50),
    p95TtftMs: percentile(ttfts, 95),
    p50TurnMs: percentile(turnDurs, 50),
    p95TurnMs: percentile(turnDurs, 95),
    tokens: {
      uncachedInput: totalUncachedInput,
      input: totalInput,
      output: totalOutput,
      cached: totalCached,
      thought: totalThought,
      coveredTurns,
      cacheRate: totalInput > 0 ? Math.round((totalCached / totalInput) * 1000) / 10 : 0,
    },
    agentStats,
    slowTools: slowTools.slice(0, 10),
    recentTrend: summaries
      .slice(0, 15)
      .reverse()
      .map((s) => ({
        traceId: s.traceId,
        agent: s.agent,
        durationMs: s.durationMs,
        coldStartMs: s.coldStartMs ?? 0,
        avgTtftMs: s.avgTtftMs ?? 0,
        tokens: s.usage?.totalTokens ?? 0,
      })),
  };
}

// 维护 SSE 客户端连接，在 traces 目录有新写入时推送通知（含背压保护）
const sseClients = new Set();
let notifyTimer = null;

function broadcastUpdate(fileName) {
  if (notifyTimer) clearTimeout(notifyTimer);
  notifyTimer = setTimeout(() => {
    const payload = `data: ${JSON.stringify({ type: "update", file: fileName, ts: Date.now() })}\n\n`;
    for (const res of sseClients) {
      if (res.destroyed || res.writableEnded) {
        sseClients.delete(res);
        continue;
      }
      try {
        // 若客户端消费过慢积压缓冲，则跳过本次通知避免内存膨胀
        if (res.writableLength < 256 * 1024) {
          res.write(payload);
        }
      } catch {
        sseClients.delete(res);
      }
    }
  }, 150);
}

try {
  watch(REAL_TRACES_DIR, (_eventType, fileName) => {
    if (fileName && fileName.endsWith(".jsonl")) {
      broadcastUpdate(fileName);
    }
  });
} catch {
  // 忽略部分文件系统监听限制
}

const DEFAULT_AGY_MODELS = [
  { id: "gemini-4-neon-medium", label: "Gemini 4 Neon (Medium)" },
  { id: "gemini-4-neon-high", label: "Gemini 4 Neon (High)" },
  { id: "gemini-4-hydrogen-medium", label: "Gemini 4 Hydrogen (Medium)" },
  { id: "gemini-4-hydrogen-low", label: "Gemini 4 Hydrogen (Low)" },
  { id: "claude-sonnet-5-5-medium", label: "Claude Sonnet 5.5 (Medium)" },
  { id: "claude-opus-5-5-medium", label: "Claude Opus 5.5 (Medium)" },
];
let cachedAgyModels = DEFAULT_AGY_MODELS;
let agyModelsRefreshing = false;

/**
 * 异步刷新本机 agy 可用模型列表（完全非阻塞，避免拖慢首屏）
 */
function refreshAgyModelsAsync() {
  if (agyModelsRefreshing) return;
  agyModelsRefreshing = true;
  const agyExe = path.join(process.env.LOCALAPPDATA || "", "agy", "bin", "agy.exe");
  const bin = existsSync(agyExe) ? agyExe : "agy";
  execFile(bin, ["models"], { encoding: "utf8", timeout: 8000, windowsHide: true }, (err, out) => {
    agyModelsRefreshing = false;
    if (err || !out) return;
    const parsed = out
      .split(/\r?\n/)
      .map((l) => l.trim())
      .filter(Boolean)
      .map((l) => {
        const [id, ...rest] = l.split(/\t+/);
        return { id: id.trim(), label: rest.join(" ").trim() || id.trim() };
      })
      .filter((m) => m.id && !m.id.startsWith("Usage"));
    if (parsed.length > 0) cachedAgyModels = parsed;
  });
}

const EFFORT_ORDER = ["low", "medium", "high", "xhigh", "max", "ultra"];
const EFFORT_LABELS = { low: "Low", medium: "Medium", high: "High", xhigh: "XHigh", max: "Max", ultra: "Ultra" };

/**
 * 将 agy 的平铺模型列表按基础模型 + 思考强度分组，供两级联动下拉框使用
 */
function groupAgyModels(flatList) {
  const groups = new Map();
  for (const m of flatList) {
    const match = m.id.match(/^(.*)-(low|medium|high|xhigh|max|ultra)$/i);
    if (match) {
      const baseId = match[1];
      const effort = match[2].toLowerCase();
      const baseLabel = m.label.replace(/\s*\((low|medium|high|xhigh|max|ultra)\)\s*$/i, "").trim() || baseId;
      let g = groups.get(baseId);
      if (!g) {
        g = { id: baseId, label: baseLabel, efforts: [] };
        groups.set(baseId, g);
      }
      if (!g.efforts.some((e) => e.id === effort)) {
        g.efforts.push({ id: effort, label: EFFORT_LABELS[effort] || effort, modelId: m.id });
      }
    } else {
      if (!groups.has(m.id)) {
        groups.set(m.id, { id: m.id, label: m.label, modelId: m.id, efforts: [] });
      }
    }
  }
  for (const g of groups.values()) {
    g.efforts.sort((a, b) => EFFORT_ORDER.indexOf(a.id) - EFFORT_ORDER.indexOf(b.id));
  }
  return Array.from(groups.values());
}

/**
 * 读取本机 ~/.codex/models_cache.json 中的真实模型列表及各自支持的思考强度
 */
function readCodexCachedModels(codexConfigModel, summaries) {
  const groups = [];
  const seen = new Set();
  try {
    const cachePath = path.join(os.homedir(), ".codex", "models_cache.json");
    if (existsSync(cachePath)) {
      const parsed = JSON.parse(readFileSync(cachePath, "utf8"));
      const list = Array.isArray(parsed.models) ? parsed.models : [];
      for (const m of list) {
        if (!m?.slug || seen.has(m.slug)) continue;
        seen.add(m.slug);
        const efforts = (m.supported_reasoning_levels || [])
          .map((x) => (typeof x === "string" ? x : x?.effort))
          .filter(Boolean)
          .map((e) => ({ id: e, label: EFFORT_LABELS[e] || e }));
        groups.push({ id: m.slug, label: m.display_name || m.slug, efforts });
      }
    }
  } catch {
    // 忽略缓存读取异常
  }

  const extras = [codexConfigModel, "gpt-6.2-sol", "gpt-6.2-astra"];
  for (const s of summaries ?? []) {
    if (s.agent === "codex" && s.model && s.model !== "default") extras.push(s.model);
  }
  for (const id of extras) {
    if (id && !seen.has(id)) {
      seen.add(id);
      groups.push({
        id,
        label: id,
        efforts: ["low", "medium", "high", "xhigh"].map((e) => ({ id: e, label: EFFORT_LABELS[e] })),
      });
    }
  }
  return groups;
}

/**
 * 获取本机可用的 agy 与 codex 分组模型列表及当前默认配置（毫秒级同步返回）
 */
function getModelsState(summaries) {
  let codexConfigModel = "";
  let codexConfigEffort = "";
  try {
    const tomlPath = path.join(os.homedir(), ".codex", "config.toml");
    if (existsSync(tomlPath)) {
      const raw = readFileSync(tomlPath, "utf8");
      const mMatch = raw.match(/^\s*model\s*=\s*["']([^"']+)["']/m);
      const eMatch = raw.match(/^\s*model_reasoning_effort\s*=\s*["']([^"']+)["']/m);
      if (mMatch) codexConfigModel = mMatch[1];
      if (eMatch) codexConfigEffort = eMatch[1];
    }
  } catch {
    // 忽略读取异常
  }

  let current = { codex: "default", codexEffort: "default", agy: "default" };
  try {
    if (existsSync(MODELS_CONFIG_PATH)) {
      const saved = JSON.parse(readFileSync(MODELS_CONFIG_PATH, "utf8"));
      current = {
        codex: typeof saved.codex === "string" && saved.codex.trim() ? saved.codex.trim() : "default",
        codexEffort: typeof saved.codexEffort === "string" && saved.codexEffort.trim() ? saved.codexEffort.trim() : "default",
        agy: typeof saved.agy === "string" && saved.agy.trim() ? saved.agy.trim() : "default",
      };
    }
  } catch {
    // 忽略格式异常
  }

  const codexGroups = readCodexCachedModels(codexConfigModel, summaries);
  const agyGroups = groupAgyModels(cachedAgyModels);

  return {
    current,
    codexConfigModel: codexConfigModel || "未读取到",
    codexConfigEffort: codexConfigEffort || "default",
    grouped: {
      codex: [
        {
          id: "default",
          label: `跟随本地配置 (${codexConfigModel || "default"})`,
          efforts: EFFORT_ORDER.map((e) => ({ id: e, label: EFFORT_LABELS[e] })),
        },
        ...codexGroups,
      ],
      agy: [
        { id: "default", label: "跟随 agy 账号默认", modelId: "default", efforts: [] },
        ...agyGroups,
      ],
    },
    available: {
      agy: [{ id: "default", label: "跟随 agy 账号默认" }, ...cachedAgyModels],
      codex: [
        { id: "default", label: `跟随 Codex 配置 (${codexConfigModel || "default"})` },
        ...codexGroups.map((g) => ({ id: g.id, label: g.label })),
      ],
    },
  };
}

function sendJson(res, status, data) {
  res.writeHead(status, { "Content-Type": "application/json; charset=utf-8" });
  res.end(JSON.stringify(data));
}

// ==================== 初始化 v2 Room Runtime / A2A 1.0 / Worktree ====================
const hubStore = new HubStore({ dataDir: DATA_DIR });
const hubAuth = new HubAuth({ dataDir: DATA_DIR });
const hubRuntime = new RoomRuntime({ store: hubStore });
const a2aClient = new A2AClient({ store: hubStore, runtime: hubRuntime });
const worktreeManager = new WorktreeManager({ dataDir: DATA_DIR, store: hubStore, runtime: hubRuntime });
hubRuntime.invokeRemoteA2A = (opts) => a2aClient.invokeRemoteParticipant(opts);
hubRuntime.worktreeManager = worktreeManager;
const a2aServer = new A2AServer({ runtime: hubRuntime, store: hubStore, baseUrl: `http://127.0.0.1:${PORT}` });
const handleV2Request = createV2HttpHandler({
  runtime: hubRuntime,
  store: hubStore,
  auth: hubAuth,
  a2aServer,
  a2aClient,
  worktreeManager,
});
hubRuntime.ensureDefaultRoom(ROOT_DIR);

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url || "/", `http://${req.headers.host || "127.0.0.1"}`);

    if (!hubAuth.isLoopbackHost(req) && !url.pathname.startsWith("/.well-known/") && url.pathname !== "/a2a") {
      sendJson(res, 403, { error: "Forbidden host" });
      return;
    }

    // 优先交由 v2 路由（/api/v2/*、/.well-known/agent-card.json、/a2a）处理
    if (await handleV2Request(req, res, url)) {
      return;
    }

    if (req.method === "GET" && (url.pathname === "/" || url.pathname === "/index.html")) {
      const headers = { "Content-Type": "text/html; charset=utf-8" };
      const cookie = hubAuth.issueBrowserSessionHeader(req);
      if (cookie) headers["Set-Cookie"] = cookie;
      res.writeHead(200, headers);
      res.end(readFileSync(existsSync(HUB_HTML_PATH) ? HUB_HTML_PATH : HTML_PATH));
      return;
    }

    if (req.method === "GET" && (url.pathname === "/telemetry" || url.pathname === "/telemetry.html")) {
      const headers = { "Content-Type": "text/html; charset=utf-8" };
      const cookie = hubAuth.issueBrowserSessionHeader(req);
      if (cookie) headers["Set-Cookie"] = cookie;
      res.writeHead(200, headers);
      res.end(readFileSync(HTML_PATH));
      return;
    }

    if (req.method === "GET" && url.pathname === "/api/traces") {
      sendJson(res, 200, { traces: listTraceSummaries() });
      return;
    }

    if (req.method === "GET" && url.pathname === "/api/overview") {
      sendJson(res, 200, buildOverview(listTraceSummaries()));
      return;
    }

    if (url.pathname === "/api/models") {
      if (req.method === "GET") {
        sendJson(res, 200, getModelsState(listTraceSummaries()));
        return;
      }
      if (req.method === "POST") {
        let body = "";
        req.on("data", (chunk) => {
          body += chunk;
          if (body.length > 16 * 1024) req.destroy();
        });
        req.on("end", () => {
          try {
            const data = JSON.parse(body || "{}");
            const next = {
              codex: typeof data.codex === "string" && data.codex.trim() ? data.codex.trim() : "default",
              codexEffort: typeof data.codexEffort === "string" && data.codexEffort.trim() ? data.codexEffort.trim() : "default",
              agy: typeof data.agy === "string" && data.agy.trim() ? data.agy.trim() : "default",
            };
            writeFileSync(MODELS_CONFIG_PATH, JSON.stringify(next, null, 2) + "\n", "utf8");
            hubRuntime.recycleIdleSessions?.().catch(() => {});
            sendJson(res, 200, { saved: true, ...getModelsState(listTraceSummaries()) });
          } catch {
            sendJson(res, 400, { error: "Invalid JSON payload" });
          }
        });
        return;
      }
    }

    if (url.pathname.startsWith("/api/traces/")) {
      let decoded;
      try {
        decoded = decodeURIComponent(url.pathname.slice("/api/traces/".length));
      } catch {
        sendJson(res, 400, { error: "Invalid trace filename encoding" });
        return;
      }
      const safePath = resolveSafeTracePath(decoded);
      if (!safePath) {
        sendJson(res, 404, { error: "Trace not found" });
        return;
      }
      if (req.method === "DELETE") {
        unlinkSync(safePath);
        summaryCache.delete(decoded);
        broadcastUpdate(decoded);
        sendJson(res, 200, { deleted: decoded });
        return;
      }
      if (req.method === "GET") {
        sendJson(res, 200, parseTraceFile(decoded, safePath));
        return;
      }
    }

    if (req.method === "GET" && url.pathname === "/api/events") {
      res.writeHead(200, {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-cache",
        Connection: "keep-alive",
      });
      res.write(`data: ${JSON.stringify({ type: "connected", ts: Date.now() })}\n\n`);
      sseClients.add(res);
      req.on("close", () => sseClients.delete(res));
      res.on("error", () => sseClients.delete(res));
      return;
    }

    res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("Not Found");
  } catch (err) {
    sendJson(res, 500, { error: err?.message ?? "Internal Server Error" });
  }
});

server.listen(PORT, "127.0.0.1", () => {
  console.log(`acp-hub v2 服务已启动: http://127.0.0.1:${PORT} (遥测看板: /telemetry)`);
  console.log(`抓包目录: ${REAL_TRACES_DIR}`);
  console.log(`数据目录: ${DATA_DIR}`);
  // 启动后后台预热摘要缓存与 agy 模型列表，保证浏览器首屏毫秒级打开
  setTimeout(() => {
    try {
      listTraceSummaries();
    } catch {}
    refreshAgyModelsAsync();
  }, 50);
});

async function gracefulShutdown() {
  try {
    await hubRuntime.shutdown();
    hubStore.close();
  } catch {}
  process.exit(0);
}
process.on("SIGINT", gracefulShutdown);
process.on("SIGTERM", gracefulShutdown);
