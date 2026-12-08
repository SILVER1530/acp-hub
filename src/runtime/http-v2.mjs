/**
 * acp-hub v2 HTTP API 与类型化实时 SSE 路由模块：
 * - 统一处理 /api/v2/*（房间、消息、取消、审批、制品、Bridge 控制面、A2A 管理、Worktree 并行与合并）
 * - 类型化 SSE（GET /api/v2/events?roomId=&sinceSeq=）支持 Last-Event-ID 与高水位无损补发
 */

import fs from "node:fs";
import path from "node:path";

const MAX_BODY_BYTES = 2 * 1024 * 1024;
const ALLOWED_IMAGE_MIME = {
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".webp": "image/webp",
  ".gif": "image/gif",
  ".svg": "image/svg+xml; charset=utf-8",
};

export function sendJson(res, status, data, extraHeaders = {}) {
  res.writeHead(status, { "Content-Type": "application/json; charset=utf-8", ...extraHeaders });
  res.end(JSON.stringify(data));
}

export function readJsonBody(req, maxBytes = MAX_BODY_BYTES) {
  return new Promise((resolve, reject) => {
    let raw = "";
    let bytes = 0;
    req.on("data", (chunk) => {
      bytes += chunk.length;
      if (bytes > maxBytes) {
        req.destroy();
        reject(new Error("Payload Too Large"));
        return;
      }
      raw += chunk;
    });
    req.on("end", () => {
      try {
        resolve(raw ? JSON.parse(raw) : {});
      } catch {
        reject(new Error("Invalid JSON payload"));
      }
    });
    req.on("error", reject);
  });
}

export function createV2HttpHandler({
  runtime,
  store,
  auth,
  a2aServer = null,
  a2aClient = null,
  worktreeManager = null,
}) {
  // 活跃 SSE 客户端集合: { res, roomId, lastSeq }
  const v2SseClients = new Set();

  // 订阅 RoomRuntime 持久与实时流式事件并推送给对应 Room 的 SSE 连接
  runtime.onEvent((ev) => {
    const isEphemeral = Boolean(ev.ephemeral) || ev.seq == null;
    const line = isEphemeral
      ? `event: ${ev.type}\ndata: ${JSON.stringify(ev)}\n\n`
      : `id: ${ev.seq}\nevent: ${ev.type}\ndata: ${JSON.stringify(ev)}\n\n`;
    for (const client of Array.from(v2SseClients)) {
      if (client.roomId && client.roomId !== ev.roomId) continue;
      if (!isEphemeral && ev.seq <= client.lastSeq) continue;
      try {
        // 慢连接背压保护
        if (client.res.writableLength > 512 * 1024) {
          client.res.end();
          v2SseClients.delete(client);
          continue;
        }
        client.res.write(line);
        if (!isEphemeral) {
          client.lastSeq = ev.seq;
        }
      } catch {
        v2SseClients.delete(client);
      }
    }
  });

  /**
   * 尝试处理 v2 路由；返回 true 表示已处理，false 表示交由 v1 路由继续处理
   */
  return async function handleV2Request(req, res, url) {
    // 1. A2A 1.0 公开协议路由（M2 启用后自动生效）
    if (a2aServer) {
      if (req.method === "GET" && (url.pathname === "/.well-known/agent-card.json" || url.pathname === "/.well-known/agent.json")) {
        await a2aServer.handleAgentCard(req, res, url);
        return true;
      }
      if (req.method === "POST" && url.pathname === "/a2a") {
        await a2aServer.handleRpc(req, res, url);
        return true;
      }
    }

    if (!url.pathname.startsWith("/api/v2/")) {
      return false;
    }

    if (!auth.isLoopbackHost(req)) {
      sendJson(res, 403, { error: "Forbidden host" });
      return true;
    }

    // Bridge 专用接口使用 Bearer Token 鉴权
    if (url.pathname.startsWith("/api/v2/bridge/")) {
      if (!auth.isAuthorizedBridge(req)) {
        sendJson(res, 401, { error: "Unauthorized bridge token" });
        return true;
      }
      if (req.method === "POST" && url.pathname === "/api/v2/bridge/register") {
        const body = await readJsonBody(req);
        if (!body.bridgeInstanceId) {
          sendJson(res, 400, { error: "Missing bridgeInstanceId" });
          return true;
        }
        sendJson(res, 200, runtime.registerBridge(body.bridgeInstanceId, { sessions: body.sessions ?? [] }));
        return true;
      }
      if (req.method === "GET" && url.pathname === "/api/v2/bridge/poll") {
        const bridgeId = url.searchParams.get("bridgeInstanceId");
        if (!bridgeId) {
          sendJson(res, 400, { error: "Missing bridgeInstanceId" });
          return true;
        }
        const commands = await runtime.pollBridgeCommands(bridgeId, 20_000);
        sendJson(res, 200, { commands });
        return true;
      }
      if (req.method === "POST" && url.pathname === "/api/v2/bridge/ack") {
        const body = await readJsonBody(req);
        const ev = store.appendEvent({
          roomId: body.roomId || "bridge",
          taskId: body.taskId || null,
          type: "bridge.command_ack",
          payload: body,
        });
        runtime.emitEvent(ev);
        sendJson(res, 200, { ok: true });
        return true;
      }
      sendJson(res, 404, { error: "Unknown bridge endpoint" });
      return true;
    }

    // 浏览器端写请求校验 Origin
    if (req.method !== "GET" && req.method !== "HEAD" && !auth.isAllowedOrigin(req)) {
      sendJson(res, 403, { error: "Forbidden origin" });
      return true;
    }

    // 校验浏览器会话或 Bridge Token（若无 Cookie 则允许本地回环只读自检或在写操作要求有效 Cookie/Token）
    if (req.method !== "GET" && !auth.isAuthorizedBrowserOrBridge(req)) {
      sendJson(res, 401, { error: "Unauthorized: please open dashboard at http://127.0.0.1:4318/ first" });
      return true;
    }

    // ==================== 房间管理 ====================
    if (req.method === "GET" && url.pathname === "/api/v2/rooms") {
      const rooms = store.listRooms();
      sendJson(res, 200, { rooms, bridgeSessions: runtime.listBridgeSessions() });
      return true;
    }

    if (req.method === "POST" && url.pathname === "/api/v2/rooms") {
      const body = await readJsonBody(req);
      const room = runtime.createRoom({
        title: String(body.title || "新协作空间").trim(),
        cwd: body.cwd || process.cwd(),
      });
      sendJson(res, 201, { room });
      return true;
    }

    // 归档/恢复协作空间: POST /api/v2/rooms/:id/archive
    const archiveRoomMatch = url.pathname.match(/^\/api\/v2\/rooms\/([^/]+)\/archive$/);
    if (req.method === "POST" && archiveRoomMatch) {
      const roomId = decodeURIComponent(archiveRoomMatch[1]);
      const body = await readJsonBody(req);
      const archived = body.archived !== false;
      const result = await runtime.archiveRoom(roomId, archived);
      sendJson(res, 200, result);
      return true;
    }

    // 删除协作空间: DELETE /api/v2/rooms/:id
    const delRoomMatch = url.pathname.match(/^\/api\/v2\/rooms\/([^/]+)$/);
    if (req.method === "DELETE" && delRoomMatch) {
      const roomId = decodeURIComponent(delRoomMatch[1]);
      const result = await runtime.deleteRoom(roomId);
      sendJson(res, result.ok ? 200 : 404, result);
      return true;
    }

    // 房间工作区图片安全预览: GET /api/v2/rooms/:id/file?path=...
    const fileMatch = url.pathname.match(/^\/api\/v2\/rooms\/([^/]+)\/file$/);
    if (req.method === "GET" && fileMatch) {
      const roomId = decodeURIComponent(fileMatch[1]);
      const room = store.getRoom(roomId);
      if (!room) {
        sendJson(res, 404, { error: "Room not found" });
        return true;
      }
      let reqPath = (url.searchParams.get("path") || "").trim();
      if (!reqPath) {
        sendJson(res, 400, { error: "Missing path" });
        return true;
      }
      if (/^file:\/\//i.test(reqPath)) {
        reqPath = decodeURIComponent(reqPath.replace(/^file:\/\/\/?/i, ""));
      }
      const ext = path.extname(reqPath).toLowerCase();
      const mime = ALLOWED_IMAGE_MIME[ext];
      if (!mime) {
        sendJson(res, 403, { error: "Only image assets are allowed" });
        return true;
      }
      const resolved = path.isAbsolute(reqPath) ? path.resolve(reqPath) : path.resolve(room.cwd, reqPath);
      if (!fs.existsSync(resolved)) {
        sendJson(res, 404, { error: "File not found" });
        return true;
      }
      const realTarget = fs.realpathSync(resolved);
      const allowedRoots = [room.cwd, store.artifactsDir].filter((d) => d && fs.existsSync(d)).map((d) => fs.realpathSync(d));
      const inAllowedRoot = allowedRoots.some((root) => {
        const rel = path.relative(root, realTarget);
        return !rel.startsWith("..") && !path.isAbsolute(rel);
      });
      if (!inAllowedRoot) {
        sendJson(res, 403, { error: "Access denied outside room workspace" });
        return true;
      }
      const buf = fs.readFileSync(realTarget);
      res.writeHead(200, {
        "Content-Type": mime,
        "Cache-Control": "no-cache",
        "X-Content-Type-Options": "nosniff",
      });
      res.end(buf);
      return true;
    }

    // 上传图片或文件附件到房间隔离目录: POST /api/v2/rooms/:id/upload
    const uploadMatch = url.pathname.match(/^\/api\/v2\/rooms\/([^/]+)\/upload$/);
    if (req.method === "POST" && uploadMatch) {
      const roomId = decodeURIComponent(uploadMatch[1]);
      const room = store.getRoom(roomId);
      if (!room) {
        sendJson(res, 404, { error: "Room not found" });
        return true;
      }
      const body = await readJsonBody(req, 16 * 1024 * 1024);
      const rawName = String(body.filename || "attachment.bin").trim();
      const safeBase = path.basename(rawName).replace(/[^a-zA-Z0-9._\-\u4e00-\u9fa5]/g, "_").slice(0, 80) || "file.bin";
      const dataBase64 = String(body.dataBase64 || "").replace(/^data:[^;]+;base64,/, "");
      if (!dataBase64) {
        sendJson(res, 400, { error: "Missing dataBase64" });
        return true;
      }
      const buf = Buffer.from(dataBase64, "base64");
      if (buf.length > 12 * 1024 * 1024) {
        sendJson(res, 413, { error: "单个附件不能超过 12MB" });
        return true;
      }
      const uploadDir = path.join(store.artifactsDir, roomId, "uploads");
      fs.mkdirSync(uploadDir, { recursive: true });
      const storedName = `${Date.now().toString(36)}-${safeBase}`;
      const absPath = path.join(uploadDir, storedName);
      fs.writeFileSync(absPath, buf);
      const ext = path.extname(safeBase).toLowerCase();
      const isImage = Boolean(ALLOWED_IMAGE_MIME[ext]);
      sendJson(res, 201, {
        ok: true,
        file: {
          name: safeBase,
          path: absPath,
          mimeType: String(body.mimeType || ALLOWED_IMAGE_MIME[ext] || "application/octet-stream"),
          size: buf.length,
          isImage,
          url: isImage ? `/api/v2/rooms/${encodeURIComponent(roomId)}/file?path=${encodeURIComponent(absPath)}` : null,
        },
      });
      return true;
    }

    // 导出整场对话为 Markdown 文档: GET /api/v2/rooms/:id/export
    const exportMatch = url.pathname.match(/^\/api\/v2\/rooms\/([^/]+)\/export$/);
    if (req.method === "GET" && exportMatch) {
      const roomId = decodeURIComponent(exportMatch[1]);
      const snap = store.getRoomSnapshot(roomId);
      if (!snap) {
        sendJson(res, 404, { error: "Room not found" });
        return true;
      }
      const lines = [
        `# ${snap.room.title}`,
        ``,
        `- **导出时间**：${new Date().toLocaleString("zh-CN", { hour12: false })}`,
        `- **工作目录**：\`${snap.room.cwd}\``,
        `- **房间 ID**：\`${snap.room.id}\``,
        ``,
        `---`,
        ``,
      ];
      for (const m of snap.messages || []) {
        if (m.senderKind === "system" && m.meta?.divider) {
          lines.push(`> *${m.content}*`, ``);
          if (m.meta.action === "context_compacted" && m.meta.summary) {
            lines.push(m.meta.summary, ``);
          }
          continue;
        }
        const who = m.senderKind === "human" ? "你" : m.senderName || m.senderId;
        const ts = m.createdAt ? new Date(m.createdAt).toLocaleTimeString("zh-CN", { hour12: false }) : "";
        lines.push(`### ${who}${ts ? ` (${ts})` : ""}`, ``);
        if (Array.isArray(m.meta?.attachments) && m.meta.attachments.length > 0) {
          for (const att of m.meta.attachments) {
            lines.push(att.isImage ? `![${att.name}](${att.path})` : `- 附件：\`${att.name}\` (\`${att.path}\`)`);
          }
          lines.push(``);
        }
        lines.push(String(m.content || ""), ``, `---`, ``);
      }
      const md = lines.join("\n");
      const safeFile = `${snap.room.title || "acp-hub-chat"}`.replace(/[\\/:*?"<>|]/g, "_").slice(0, 48);
      res.writeHead(200, {
        "Content-Type": "text/markdown; charset=utf-8",
        "Content-Disposition": `attachment; filename="acp-hub-export.md"; filename*=UTF-8''${encodeURIComponent(safeFile + ".md")}`,
      });
      res.end(md);
      return true;
    }

    // 房间快照: GET /api/v2/rooms/:id/snapshot
    const snapMatch = url.pathname.match(/^\/api\/v2\/rooms\/([^/]+)\/snapshot$/);
    if (req.method === "GET" && snapMatch) {
      const roomId = decodeURIComponent(snapMatch[1]);
      const snapshot = store.getRoomSnapshot(roomId);
      if (!snapshot) {
        sendJson(res, 404, { error: "Room not found" });
        return true;
      }
      sendJson(res, 200, {
        ...snapshot,
        liveRuns: runtime.listLiveRuns(roomId),
        bridgeSessions: runtime.listBridgeSessions(),
      });
      return true;
    }

    // 清空当前房间上下文: POST /api/v2/rooms/:id/context/clear
    const clearCtxMatch = url.pathname.match(/^\/api\/v2\/rooms\/([^/]+)\/context\/clear$/);
    if (req.method === "POST" && clearCtxMatch) {
      const roomId = decodeURIComponent(clearCtxMatch[1]);
      const result = await runtime.clearRoomContext(roomId);
      sendJson(res, 200, result);
      return true;
    }

    // 压缩当前房间上下文: POST /api/v2/rooms/:id/context/compact
    const compactCtxMatch = url.pathname.match(/^\/api\/v2\/rooms\/([^/]+)\/context\/compact$/);
    if (req.method === "POST" && compactCtxMatch) {
      const roomId = decodeURIComponent(compactCtxMatch[1]);
      const result = await runtime.compactRoomContext(roomId);
      sendJson(res, 200, result);
      return true;
    }

    // 发送对话/插话: POST /api/v2/rooms/:id/messages
    const msgMatch = url.pathname.match(/^\/api\/v2\/rooms\/([^/]+)\/messages$/);
    if (req.method === "POST" && msgMatch) {
      const roomId = decodeURIComponent(msgMatch[1]);
      const body = await readJsonBody(req);
      const content = String(body.content || "").trim();
      const attachments = Array.isArray(body.attachments) ? body.attachments : [];
      if (!content && attachments.length === 0) {
        sendJson(res, 400, { error: "Message content or attachments required" });
        return true;
      }
      const resData = await runtime.postAuthorizedMessage({
        roomId,
        taskId: body.taskId || null,
        senderId: "human",
        senderName: "你",
        senderKind: "human",
        content: content || "请查看我上传的附件并给出分析。",
        mode: body.mode === "interrupt" ? "interrupt" : "queue",
        targets: Array.isArray(body.targets) ? body.targets : null,
        policy: ["write", "readonly", "ask"].includes(body.policy) ? body.policy : "write",
        autoReview: body.autoReview !== false,
        attachments,
      });
      sendJson(res, 202, resData);
      return true;
    }

    // 修订规格并标记旧制品过期: POST /api/v2/tasks/:id/spec
    const specMatch = url.pathname.match(/^\/api\/v2\/tasks\/([^/]+)\/spec$/);
    if (req.method === "POST" && specMatch) {
      const taskId = decodeURIComponent(specMatch[1]);
      const body = await readJsonBody(req);
      const content = String(body.content || "").trim();
      if (!content) {
        sendJson(res, 400, { error: "Spec content is required" });
        return true;
      }
      const result = runtime.bumpTaskSpec(taskId, content, "你");
      sendJson(res, 200, result);
      return true;
    }

    // 取消指定 Run: POST /api/v2/runs/:id/cancel
    const cancelMatch = url.pathname.match(/^\/api\/v2\/runs\/([^/]+)\/cancel$/);
    if (req.method === "POST" && cancelMatch) {
      const runId = decodeURIComponent(cancelMatch[1]);
      const body = await readJsonBody(req);
      const result = await runtime.cancelRun(runId, body.reason || "user_cancelled");
      if (!result.found) {
        sendJson(res, 404, { error: "Run not found" });
        return true;
      }
      sendJson(res, result.immediate ? 200 : 202, result);
      return true;
    }

    // 取消 IDE Bridge 托管会话: POST /api/v2/bridge-sessions/:bridgeId/:sessionId/cancel
    const bridgeCancelMatch = url.pathname.match(/^\/api\/v2\/bridge-sessions\/([^/]+)\/([^/]+)\/cancel$/);
    if (req.method === "POST" && bridgeCancelMatch) {
      const bridgeId = decodeURIComponent(bridgeCancelMatch[1]);
      const sessionId = decodeURIComponent(bridgeCancelMatch[2]);
      const accepted = runtime.dispatchBridgeCommand(bridgeId, { type: "cancel_session", sessionId, reason: "dashboard_cancel" });
      sendJson(res, accepted ? 202 : 404, { accepted, bridgeId, sessionId });
      return true;
    }

    // 审批/澄清幂等结算: POST /api/v2/approvals/:id/resolve
    const aprMatch = url.pathname.match(/^\/api\/v2\/approvals\/([^/]+)\/resolve$/);
    if (req.method === "POST" && aprMatch) {
      const approvalId = decodeURIComponent(aprMatch[1]);
      const body = await readJsonBody(req);
      const result = runtime.resolveHumanApproval(approvalId, {
        approved: body.approved ?? null,
        optionId: body.optionId ?? null,
        answer: body.answer ?? null,
        status: body.status ?? null,
        actor: "human",
      });
      if (result.outcome === "not_found") {
        sendJson(res, 404, { error: "Approval not found" });
        return true;
      }
      if (result.outcome === "invalid_option") {
        sendJson(res, 400, { error: result.error });
        return true;
      }
      if (result.outcome === "conflict") {
        sendJson(res, 409, { error: "Approval already resolved with a different decision", approval: result.approval });
        return true;
      }
      if (result.outcome === "expired") {
        sendJson(res, 410, { error: "Approval expired", approval: result.approval });
        return true;
      }
      sendJson(res, 200, result);
      return true;
    }

    // 读取制品内容: GET /api/v2/artifacts/:id
    const artMatch = url.pathname.match(/^\/api\/v2\/artifacts\/([^/]+)$/);
    if (req.method === "GET" && artMatch) {
      const artId = decodeURIComponent(artMatch[1]);
      const data = store.readArtifactContent(artId);
      if (!data) {
        sendJson(res, 404, { error: "Artifact not found" });
        return true;
      }
      sendJson(res, 200, {
        artifact: data.artifact,
        content: data.content.toString("utf8"),
      });
      return true;
    }

    // M2：A2A 出站发现与挂载远端专家接口
    if (a2aClient) {
      if (req.method === "POST" && url.pathname === "/api/v2/a2a/discover") {
        const body = await readJsonBody(req);
        const card = await a2aClient.discoverAgentCard(body.url, { allowPrivate: Boolean(body.allowPrivate) });
        sendJson(res, 200, { card });
        return true;
      }
      if (req.method === "POST" && url.pathname === "/api/v2/a2a/mount") {
        const body = await readJsonBody(req);
        if (!body.confirmed) {
          sendJson(res, 400, { error: "必须经用户显式确认目标 Endpoint、技能与发送范围后才能挂载" });
          return true;
        }
        const mounted = await a2aClient.mountToRoom({
          roomId: body.roomId,
          cardUrl: body.cardUrl,
          participantId: body.participantId,
          displayName: body.displayName,
          allowedArtifacts: body.allowedArtifacts ?? [],
          allowPrivate: Boolean(body.allowPrivate),
        });
        sendJson(res, 200, mounted);
        return true;
      }
    }

    // M3：并行 Worktree Attempts 与安全合并接口
    if (worktreeManager) {
      const parallelMatch = url.pathname.match(/^\/api\/v2\/rooms\/([^/]+)\/parallel$/);
      if (req.method === "POST" && parallelMatch) {
        const roomId = decodeURIComponent(parallelMatch[1]);
        const body = await readJsonBody(req);
        const result = await worktreeManager.launchParallelAttempts({
          roomId,
          prompt: String(body.prompt || "").trim(),
          agents: Array.isArray(body.agents) && body.agents.length ? body.agents : ["codex", "agy"],
          targetBranch: body.targetBranch || null,
        });
        sendJson(res, 202, result);
        return true;
      }
      const mergeMatch = url.pathname.match(/^\/api\/v2\/runs\/([^/]+)\/merge$/);
      if (req.method === "POST" && mergeMatch) {
        const runId = decodeURIComponent(mergeMatch[1]);
        const body = await readJsonBody(req);
        const result = await worktreeManager.mergeRunCandidate({
          runId,
          targetBranch: body.targetBranch || null,
          mode: body.mode || "auto", // "auto" | "integration_ref"
        });
        sendJson(res, result.ok ? 200 : 409, result);
        return true;
      }
    }

    // 类型化实时 SSE: GET /api/v2/events?roomId=&sinceSeq=
    if (req.method === "GET" && url.pathname === "/api/v2/events") {
      const roomId = url.searchParams.get("roomId") || null;
      const lastEventId = req.headers["last-event-id"];
      const sinceSeq = Number(lastEventId ?? url.searchParams.get("sinceSeq") ?? 0) || 0;

      res.writeHead(200, {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-cache",
        Connection: "keep-alive",
      });

      const missed = store.getEventsSince({ roomId, sinceSeq, limit: 500 });
      let highWater = sinceSeq;
      res.write(`event: connected\ndata: ${JSON.stringify({ roomId, sinceSeq, replayed: missed.length })}\n\n`);
      for (const ev of missed) {
        res.write(`id: ${ev.seq}\nevent: ${ev.type}\ndata: ${JSON.stringify(ev)}\n\n`);
        highWater = Math.max(highWater, ev.seq);
      }

      const client = { res, roomId, lastSeq: highWater };
      v2SseClients.add(client);
      req.on("close", () => v2SseClients.delete(client));
      res.on("error", () => v2SseClients.delete(client));
      return true;
    }

    sendJson(res, 404, { error: "Unknown v2 API endpoint" });
    return true;
  };
}
