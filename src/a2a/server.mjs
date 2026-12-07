/**
 * A2A 1.0 入站服务端（Inbound Server）：
 * - 暴露标准 GET /.well-known/agent-card.json（兼容 /.well-known/agent.json）
 * - 实现 POST /a2a JSON-RPC 2.0 + SSE：
 *   SendMessage / SendStreamingMessage / GetTask / ListTasks / CancelTask / SubscribeToTask
 * - 将房间审批/澄清状态实时映射为 A2A TASK_STATE_INPUT_REQUIRED，并在人工决定后同 Task 恢复 WORKING
 */
import { readJsonBody, sendJson } from "../runtime/http-v2.mjs";

const STATE_TO_A2A = {
  submitted: "TASK_STATE_SUBMITTED",
  working: "TASK_STATE_WORKING",
  "input-required": "TASK_STATE_INPUT_REQUIRED",
  completed: "TASK_STATE_COMPLETED",
  failed: "TASK_STATE_FAILED",
  canceled: "TASK_STATE_CANCELED",
};

const TERMINAL_STATES = new Set(["completed", "failed", "canceled"]);

export function toA2AState(internalState) {
  return STATE_TO_A2A[internalState] || "TASK_STATE_UNSPECIFIED";
}

function extractMessageText(message) {
  const parts = Array.isArray(message?.parts) ? message.parts : [];
  return parts
    .map((p) => (typeof p?.text === "string" ? p.text : typeof p?.content === "string" ? p.content : ""))
    .filter(Boolean)
    .join("\n")
    .trim();
}

export class A2AServer {
  constructor({ runtime, store, baseUrl = "http://127.0.0.1:4318" }) {
    this.runtime = runtime;
    this.store = store;
    this.baseUrl = baseUrl.replace(/\/$/, "");
    // taskId -> Set<{ res, rpcId }>
    this.streamSubscribers = new Map();

    // 监听 RoomRuntime 事件，实时推送给对应外部 A2A SSE 订阅者
    this.runtime.onEvent((ev) => this.#onRuntimeEvent(ev));
  }

  buildAgentCard(originBase = this.baseUrl) {
    const endpoint = `${originBase.replace(/\/$/, "")}/a2a`;
    return {
      name: "acp-hub-warroom",
      description: "本地双编码 Agent（Codex + Antigravity）与人类共治的工程协作中枢，支持并行实现、人工澄清与可验证制品交付。",
      protocolVersion: "1.0",
      version: "2.0.0",
      url: endpoint,
      supportedInterfaces: [
        {
          url: endpoint,
          protocolBinding: "JSONRPC",
          protocolVersion: "1.0",
        },
      ],
      capabilities: {
        streaming: true,
        pushNotifications: false,
        stateTransitionHistory: true,
      },
      defaultInputModes: ["text/plain"],
      defaultOutputModes: ["text/plain", "application/json"],
      skills: [
        {
          id: "dual-agent-engineering-delivery",
          name: "双 Agent 协作实现与评审交付",
          description: "在受控协作空间内由 Codex 实现、Antigravity 评审，并支持人工现场澄清与审批，返回补丁与测试证据 Artifact。",
          tags: ["coding", "review", "hitl", "acp"],
        },
        {
          id: "workspace-code-review",
          name: "工作区只读代码审查",
          description: "对指定工作区执行只读代码审查，输出结构化风险清单与修复建议。",
          tags: ["review", "readonly"],
        },
      ],
    };
  }

  /**
   * 将内部 Task 组装为标准 A2A 1.0 Task 对象（含 Artifact 列表）
   */
  formatTask(taskId) {
    const task = this.store.getTask(taskId);
    if (!task) return null;
    const artifacts = this.store.listArtifacts({ taskId }).map((a) => ({
      artifactId: a.id,
      name: a.name,
      description: a.summary || `${a.kind} v${a.version}`,
      metadata: {
        version: a.version,
        kind: a.kind,
        status: a.status,
        sha256: a.sha256,
        sourceSpecVersion: a.sourceSpecVersion,
        baseOid: a.baseOid,
        candidateOid: a.candidateOid,
      },
      parts: [{ text: a.summary || `${a.name} (v${a.version})` }],
    }));

    const pendingApprovals = this.store.listApprovals({ taskId, status: "pending" });
    const statusMessage =
      task.state === "input-required" && pendingApprovals.length > 0
        ? {
            role: "ROLE_AGENT",
            parts: [{ text: pendingApprovals[0].prompt }],
          }
        : undefined;

    return {
      id: task.id,
      contextId: task.contextId || task.roomId,
      status: {
        state: toA2AState(task.state),
        timestamp: new Date(task.updatedAt).toISOString(),
        ...(statusMessage ? { message: statusMessage } : {}),
      },
      artifacts,
      metadata: {
        roomId: task.roomId,
        specVersion: task.specVersion,
        baseOid: task.baseOid,
      },
    };
  }

  async handleAgentCard(req, res) {
    const host = req.headers.host || "127.0.0.1:4318";
    const card = this.buildAgentCard(`http://${host}`);
    sendJson(res, 200, card, { "A2A-Version": "1.0" });
  }

  async handleRpc(req, res) {
    const a2aVersion = req.headers["a2a-version"];
    if (a2aVersion && String(a2aVersion).trim() !== "1.0") {
      sendJson(res, 400, {
        jsonrpc: "2.0",
        id: null,
        error: { code: -32600, message: `Unsupported A2A-Version: ${a2aVersion}. Supported: 1.0` },
      });
      return;
    }

    let body;
    try {
      body = await readJsonBody(req);
    } catch (err) {
      sendJson(res, 400, {
        jsonrpc: "2.0",
        id: null,
        error: { code: -32700, message: err.message },
      });
      return;
    }

    const rpcId = body?.id ?? null;
    const method = body?.method;
    const params = body?.params ?? {};
    const callerId = String(req.headers["x-a2a-caller"] || "a2a-caller");

    if (body?.jsonrpc !== "2.0" || typeof method !== "string") {
      sendJson(res, 400, {
        jsonrpc: "2.0",
        id: rpcId,
        error: { code: -32600, message: "Invalid JSON-RPC 2.0 request" },
      });
      return;
    }

    try {
      if (method === "SendMessage") {
        await this.#handleSendMessage({ rpcId, params, callerId, streaming: false, req, res });
        return;
      }
      if (method === "SendStreamingMessage") {
        await this.#handleSendMessage({ rpcId, params, callerId, streaming: true, req, res });
        return;
      }
      if (method === "GetTask") {
        const task = this.formatTask(params.id || params.taskId);
        if (!task) {
          sendJson(res, 200, { jsonrpc: "2.0", id: rpcId, error: { code: -32001, message: "Task not found" } });
          return;
        }
        sendJson(res, 200, { jsonrpc: "2.0", id: rpcId, result: { task } }, { "A2A-Version": "1.0" });
        return;
      }
      if (method === "ListTasks") {
        const tasks = this.store
          .listTasks({ roomId: params.contextId || null, limit: Number(params.pageSize) || 50 })
          .map((t) => this.formatTask(t.id))
          .filter(Boolean);
        sendJson(res, 200, { jsonrpc: "2.0", id: rpcId, result: { tasks } }, { "A2A-Version": "1.0" });
        return;
      }
      if (method === "CancelTask") {
        const taskId = params.id || params.taskId;
        const task = this.store.getTask(taskId);
        if (!task) {
          sendJson(res, 200, { jsonrpc: "2.0", id: rpcId, error: { code: -32001, message: "Task not found" } });
          return;
        }
        const runs = this.store.listRuns({ taskId });
        for (const r of runs) {
          if (r.status === "running" || r.status === "queued") {
            await this.runtime.cancelRun(r.id, "a2a_cancel_task");
          }
        }
        const upd = this.store.updateTask(taskId, { state: "canceled" }, "task.status_changed");
        if (upd) this.runtime.emitEvent(upd.event);
        sendJson(res, 200, { jsonrpc: "2.0", id: rpcId, result: { task: this.formatTask(taskId) } }, { "A2A-Version": "1.0" });
        return;
      }
      if (method === "SubscribeToTask") {
        await this.#handleSubscribeToTask({ rpcId, params, req, res });
        return;
      }

      sendJson(res, 200, {
        jsonrpc: "2.0",
        id: rpcId,
        error: { code: -32601, message: `Method not found: ${method}` },
      });
    } catch (err) {
      sendJson(res, 200, {
        jsonrpc: "2.0",
        id: rpcId,
        error: { code: -32000, message: err?.message ?? "Internal A2A error" },
      });
    }
  }

  async #handleSendMessage({ rpcId, params, callerId, streaming, req, res }) {
    const message = params.message ?? {};
    const messageId = message.messageId || null;
    const text = extractMessageText(message);
    if (!text) {
      sendJson(res, 200, { jsonrpc: "2.0", id: rpcId, error: { code: -32602, message: "message.parts text is required" } });
      return;
    }

    // 按 (callerId, messageId) 持久去重
    if (messageId && !streaming) {
      const cached = this.store.getIdempotency(`a2a:${callerId}`, messageId);
      if (cached) {
        sendJson(res, 200, { jsonrpc: "2.0", id: rpcId, result: cached }, { "A2A-Version": "1.0" });
        return;
      }
    }

    const requestedTaskId = message.taskId || params.taskId || null;
    const requestedContextId = message.contextId || params.contextId || params.metadata?.roomId || null;
    const skillId = params.metadata?.skillId || "dual-agent-engineering-delivery";

    let task = null;
    let room = null;

    if (requestedTaskId) {
      task = this.store.getTask(requestedTaskId);
      if (!task) {
        sendJson(res, 200, { jsonrpc: "2.0", id: rpcId, error: { code: -32001, message: `Task not found: ${requestedTaskId}` } });
        return;
      }
      if (requestedContextId && task.contextId && requestedContextId !== task.contextId) {
        sendJson(res, 200, { jsonrpc: "2.0", id: rpcId, error: { code: -32602, message: "contextId mismatch for existing task" } });
        return;
      }
      room = this.store.getRoom(task.roomId);

      // 如果该任务处于 input-required 且存在待回答的澄清项，优先用本条消息结算澄清
      const pendingClarifications = this.store.listApprovals({ taskId: task.id, status: "pending" }).filter((a) => a.kind === "clarification");
      if (pendingClarifications.length > 0) {
        this.runtime.resolveHumanApproval(pendingClarifications[0].id, {
          status: "resolved",
          answer: text,
          actor: callerId,
        });
      }
    } else {
      room = (requestedContextId && this.store.getRoom(requestedContextId)) || this.runtime.ensureDefaultRoom();
      const created = this.store.createTask({
        roomId: room.id,
        title: text.slice(0, 80),
        source: "a2a",
        contextId: requestedContextId || room.id,
        callerId,
        state: "submitted",
      });
      task = created.task;
      this.runtime.emitEvent(created.event);
    }

    const isReadonlySkill = skillId === "workspace-code-review";
    await this.runtime.postAuthorizedMessage({
      roomId: room.id,
      taskId: task.id,
      senderId: callerId,
      senderName: `A2A · ${callerId}`,
      senderKind: "a2a_caller",
      content: text,
      policy: isReadonlySkill ? "readonly" : "write",
      autoReview: !isReadonlySkill,
      meta: { skillId, a2aMessageId: messageId },
    });

    if (streaming) {
      this.#openTaskSseStream({ taskId: task.id, rpcId, req, res });
      return;
    }

    const returnImmediately = Boolean(params.configuration?.returnImmediately);
    if (!returnImmediately) {
      await this.#waitForTaskPauseOrFinish(task.id, 15_000);
    }

    const resultPayload = { task: this.formatTask(task.id) };
    if (messageId) {
      this.store.saveIdempotency(`a2a:${callerId}`, messageId, resultPayload);
    }
    sendJson(res, 200, { jsonrpc: "2.0", id: rpcId, result: resultPayload }, { "A2A-Version": "1.0" });
  }

  async #handleSubscribeToTask({ rpcId, params, req, res }) {
    const taskId = params.id || params.taskId;
    const task = this.store.getTask(taskId);
    if (!task) {
      sendJson(res, 200, { jsonrpc: "2.0", id: rpcId, error: { code: -32001, message: "Task not found" } });
      return;
    }
    this.#openTaskSseStream({ taskId, rpcId, req, res });
  }

  #openTaskSseStream({ taskId, rpcId, req, res }) {
    res.writeHead(200, {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache",
      Connection: "keep-alive",
      "A2A-Version": "1.0",
    });

    const snapshot = this.formatTask(taskId);
    res.write(`data: ${JSON.stringify({ jsonrpc: "2.0", id: rpcId, result: { task: snapshot } })}\n\n`);

    const cur = this.store.getTask(taskId);
    if (!cur || TERMINAL_STATES.has(cur.state)) {
      res.end();
      return;
    }

    if (!this.streamSubscribers.has(taskId)) {
      this.streamSubscribers.set(taskId, new Set());
    }
    const sub = { res, rpcId };
    this.streamSubscribers.get(taskId).add(sub);

    const cleanup = () => {
      const set = this.streamSubscribers.get(taskId);
      if (set) {
        set.delete(sub);
        if (set.size === 0) this.streamSubscribers.delete(taskId);
      }
    };
    // 断开外部 SSE 连接时绝不中止房间内任务执行
    req.on("close", cleanup);
    res.on("error", cleanup);
  }

  #onRuntimeEvent(ev) {
    if (!ev.taskId) return;

    // 无论当前是否有外部 SSE 订阅者，所有 Run 结束且无 pending 审批时均应自动流转 Task 终态
    if (ev.type === "run.completed" || ev.type === "run.failed") {
      const runs = this.store.listRuns({ taskId: ev.taskId });
      const anyActive = runs.some((r) => r.status === "running" || r.status === "queued");
      const pending = this.store.listApprovals({ taskId: ev.taskId, status: "pending" });
      const task = this.store.getTask(ev.taskId);
      if (!anyActive && pending.length === 0 && task && task.state === "working") {
        const allFailed = runs.length > 0 && runs.every((r) => r.status === "failed");
        const done = this.store.updateTask(ev.taskId, { state: allFailed ? "failed" : "completed" }, "task.status_changed");
        if (done) this.runtime.emitEvent(done.event);
      }
      return;
    }

    const subs = this.streamSubscribers.get(ev.taskId);
    if (!subs || subs.size === 0) return;

    let framePayload = null;
    let shouldClose = false;

    if (ev.type === "task.status_changed" || ev.type === "task.updated") {
      const task = this.store.getTask(ev.taskId);
      if (!task) return;
      shouldClose = TERMINAL_STATES.has(task.state);
      framePayload = {
        statusUpdate: {
          taskId: task.id,
          contextId: task.contextId || task.roomId,
          status: {
            state: toA2AState(task.state),
            timestamp: new Date(ev.createdAt).toISOString(),
            ...(ev.payload?.prompt ? { message: { role: "ROLE_AGENT", parts: [{ text: ev.payload.prompt }] } } : {}),
          },
          final: shouldClose,
        },
      };
    } else if (ev.type === "artifact.created") {
      const a = ev.payload;
      framePayload = {
        artifactUpdate: {
          taskId: ev.taskId,
          contextId: ev.roomId,
          artifact: {
            artifactId: a.id,
            name: a.name,
            description: a.summary || `${a.kind} v${a.version}`,
            parts: [{ text: a.summary || `${a.name} (v${a.version})` }],
          },
        },
      };
    }

    if (!framePayload) return;

    for (const sub of Array.from(subs)) {
      try {
        sub.res.write(`data: ${JSON.stringify({ jsonrpc: "2.0", id: sub.rpcId, result: framePayload })}\n\n`);
        if (shouldClose) {
          sub.res.end();
          subs.delete(sub);
        }
      } catch {
        subs.delete(sub);
      }
    }
  }

  #waitForTaskPauseOrFinish(taskId, timeoutMs) {
    return new Promise((resolve) => {
      const check = () => {
        const t = this.store.getTask(taskId);
        if (!t || TERMINAL_STATES.has(t.state) || t.state === "input-required") {
          cleanup();
          resolve();
        }
      };
      const off = this.runtime.onEvent((ev) => {
        if (ev.taskId === taskId) check();
      });
      const timer = setTimeout(() => {
        cleanup();
        resolve();
      }, timeoutMs);
      timer.unref?.();
      const cleanup = () => {
        clearTimeout(timer);
        off();
      };
      check();
    });
  }
}
