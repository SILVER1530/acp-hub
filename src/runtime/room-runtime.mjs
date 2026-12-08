/**
 * acp-hub v2 Room Runtime 核心引擎：
 * - 统一管理 Room / Task / Run / Message / Artifact / Approval 的完整生命周期
 * - 固化 @路由（仅授权人类/A2A调用方可触发，杜绝 Agent 互 @ 死循环）
 * - 支持同一 ACP 会话串行队列、interrupt 先取消并等待旧回合确认退出、幂等审批/澄清结算
 * - 多阻塞项全部结算后自动将关联 Task 从 input-required 恢复为 working
 * - 内置 IDE Bridge 控制面注册表（支持跨进程精准取消与回执）
 */
import crypto from "node:crypto";
import { spawnAcpSession } from "../acp-adapter.mjs";

export class RoomRuntime {
  constructor({
    store,
    spawnSession = spawnAcpSession,
    invokeRemoteA2A = null,
    worktreeManager = null,
    approvalTimeoutMs = 10 * 60_000,
  }) {
    this.store = store;
    this.spawnSession = spawnSession;
    this.invokeRemoteA2A = invokeRemoteA2A;
    this.worktreeManager = worktreeManager;
    this.approvalTimeoutMs = approvalTimeoutMs;

    this.eventListeners = new Set();
    // (roomId:participantId) -> ACP session state
    this.acpSessions = new Map();
    // (roomId:participantId) -> { running: boolean, activeRunId: string|null, activeCancel: fn|null, queue: [] }
    this.lanes = new Map();
    // approvalId -> { resolve(decision), timer }
    this.pendingApprovalWaiters = new Map();
    // IDE Bridge 注册表: bridgeInstanceId -> { sessions: Map, pendingCommands: [], pollWaiters: Set }
    this.bridges = new Map();
    // 内存态实时运行进度: runId -> { runId, roomId, taskId, participantId, participantName, startedAt, text, lastTool, toolCount, updatedAt }
    this.liveRuns = new Map();
    // 压缩后的房间上下文摘要: roomId -> { summary: string, injectedSessions: Set<string> }
    this.roomContextSummaries = new Map();

    // 启动时核对上次异常退出残留的 daemon running run
    this.store.reconcileOnStartup();
  }

  listLiveRuns(roomId = null) {
    const out = [];
    for (const item of this.liveRuns.values()) {
      if (roomId && item.roomId !== roomId) continue;
      out.push({ ...item });
    }
    return out;
  }

  onEvent(listener) {
    this.eventListeners.add(listener);
    return () => this.eventListeners.delete(listener);
  }

  emitEvent(ev) {
    if (!ev) return;
    for (const fn of this.eventListeners) {
      try {
        fn(ev);
      } catch {
        // 忽略单个监听者异常
      }
    }
  }

  #laneKey(roomId, participantId) {
    return `${roomId}:${participantId}`;
  }

  #getLane(roomId, participantId) {
    const key = this.#laneKey(roomId, participantId);
    if (!this.lanes.has(key)) {
      this.lanes.set(key, {
        running: false,
        activeRunId: null,
        activePromise: null,
        queue: [],
      });
    }
    return this.lanes.get(key);
  }

  /**
   * 创建或获取默认房间
   */
  ensureDefaultRoom(cwd = process.cwd()) {
    const rooms = this.store.listRooms();
    if (rooms.length > 0) return rooms[0];
    const { room, event } = this.store.createRoom({
      title: "默认协作空间",
      cwd,
    });
    this.emitEvent(event);
    return room;
  }

  createRoom({ title, cwd, participants }) {
    const { room, event } = this.store.createRoom({ title, cwd, participants });
    this.emitEvent(event);
    return room;
  }

  /**
   * 仅从授权消息文本中解析固化的目标参与者列表
   */
  resolveTargets(roomId, text, explicitTargets = null) {
    const participants = this.store.listParticipants(roomId).filter((p) => p.kind !== "human");
    const byId = new Map(participants.map((p) => [p.id.toLowerCase(), p]));
    const byName = new Map(participants.map((p) => [p.displayName.toLowerCase(), p]));

    if (Array.isArray(explicitTargets) && explicitTargets.length > 0) {
      return explicitTargets
        .map((t) => byId.get(String(t).toLowerCase()) || byName.get(String(t).toLowerCase()))
        .filter(Boolean);
    }

    const found = [];
    const seen = new Set();
    const matches = String(text || "").matchAll(/@([A-Za-z0-9_-]+)/g);
    for (const m of matches) {
      const token = m[1].toLowerCase();
      if (token === "all") {
        return participants.filter((p) => p.kind === "acp");
      }
      const p = byId.get(token) || byName.get(token);
      if (p && !seen.has(p.id)) {
        seen.add(p.id);
        found.push(p);
      }
    }

    if (found.length > 0) return found;

    // 若用户虽未写 @，但明确表达多方共同参与/各自产出（如“你们各自画一个”、“一起讨论”），直接让所有本地 ACP 协作者平等接力
    const localAcps = participants.filter((p) => p.kind === "acp");
    if (localAcps.length > 1 && /(你们|各自|分别|各画|各写|两个|两位|一起|讨论|对比|pk|PK)/.test(String(text || ""))) {
      return localAcps;
    }

    // 默认自然协作路径：优先 Codex 实现，若有 Antigravity 则顺接评审
    const codex = byId.get("codex");
    if (codex) return [codex];
    return participants.slice(0, 1);
  }

  /**
   * 授权消息入口（人类或外部 A2A 调用方）：入库、固化路由目标并派发执行
   */
  async postAuthorizedMessage({
    roomId,
    taskId = null,
    senderId = "human",
    senderName = "你",
    senderKind = "human",
    content,
    mode = "queue", // "queue" | "interrupt"
    targets = null,
    policy = "write",
    autoReview = true,
    attachments = [],
    meta = {},
  }) {
    const room = this.store.getRoom(roomId);
    if (!room) throw new Error(`房间不存在: ${roomId}`);
    if (!["human", "a2a_caller"].includes(senderKind)) {
      throw new Error("非授权消息来源禁止触发路由");
    }

    // 新对话收到第一条人类消息时，自动以消息前缀命名，免去手动填表
    if (senderKind === "human" && (room.title === "新对话" || room.title === "新协作空间")) {
      const autoTitle = String(content)
        .replace(/@[A-Za-z0-9_-]+\s*/g, "")
        .replace(/\s+/g, " ")
        .trim()
        .slice(0, 26);
      if (autoTitle) {
        const renamed = this.store.updateRoomTitle(roomId, autoTitle);
        if (renamed) this.emitEvent(renamed.event);
      }
    }

    // 若未指定 taskId，则取当前房间最近未终结 Task 或新建一个
    let task = taskId ? this.store.getTask(taskId) : null;
    if (!task) {
      const created = this.store.createTask({
        roomId,
        title: String(content).slice(0, 80),
        source: senderKind === "a2a_caller" ? "a2a" : "web",
        state: "working",
      });
      task = created.task;
      this.emitEvent(created.event);
    } else if (task.state === "submitted") {
      const upd = this.store.updateTask(task.id, { state: "working" }, "task.status_changed");
      if (upd) {
        task = upd.task;
        this.emitEvent(upd.event);
      }
    }

    const cleanAttachments = Array.isArray(attachments)
      ? attachments
          .filter((a) => a && typeof a.path === "string" && a.path.trim())
          .map((a) => ({
            name: String(a.name || "attachment"),
            path: String(a.path),
            mimeType: String(a.mimeType || "application/octet-stream"),
            size: Number(a.size || 0),
            isImage: Boolean(a.isImage),
            url: a.url || null,
          }))
      : [];

    const resolvedTargets = this.resolveTargets(roomId, content, targets);
    const { message, event: msgEv } = this.store.addMessage({
      roomId,
      taskId: task.id,
      senderId,
      senderName,
      senderKind,
      content,
      meta: { ...meta, routedTargets: resolvedTargets.map((p) => p.id), mode, attachments: cleanAttachments },
    });
    this.emitEvent(msgEv);

    const promptWithAttachments =
      cleanAttachments.length > 0
        ? `${content}\n\n[Attached Files — inspect directly from local disk]\n` +
          cleanAttachments.map((a) => `- ${a.name} (${a.mimeType}): ${a.path}`).join("\n")
        : content;

    const hasExplicitMention = /@[A-Za-z0-9_-]+/.test(content) || (Array.isArray(targets) && targets.length > 0);
    const participants = this.store.listParticipants(roomId);
    const agyParticipant = participants.find((p) => p.id === "agy" && p.kind === "acp");

    const queuedRuns = [];
    if (resolvedTargets.length > 1) {
      // 多位协作者被同时点名（如 @all / @agy @codex）时，启动自主接力与主动收敛讨论模式
      const [firstTarget] = resolvedTargets;
      const run = await this.enqueueParticipantWork({
        roomId,
        taskId: task.id,
        participant: firstTarget,
        prompt: promptWithAttachments,
        policy,
        mode,
        followUpReviewer: null,
        followUpChain: [],
        autoDiscussion: {
          participants: resolvedTargets,
          currentIndex: 0,
          hopCount: 1,
          maxHops: 6,
        },
        originalPrompt: promptWithAttachments,
        priorReplies: [],
      });
      queuedRuns.push(run);
    } else {
      for (const target of resolvedTargets) {
        const followUpReviewer =
          !hasExplicitMention && autoReview && target.id === "codex" && agyParticipant ? agyParticipant : null;
        const run = await this.enqueueParticipantWork({
          roomId,
          taskId: task.id,
          participant: target,
          prompt: promptWithAttachments,
          policy,
          mode,
          followUpReviewer,
          followUpChain: [],
          autoDiscussion: null,
          originalPrompt: promptWithAttachments,
          priorReplies: [],
        });
        queuedRuns.push(run);
      }
    }

    return { task, message, runs: queuedRuns };
  }

  /**
   * 向单个参与者的执行队列入队；若 mode === "interrupt"，先取消旧 Run 并等待其退出后再派发
   */
  async enqueueParticipantWork({
    roomId,
    taskId,
    participant,
    prompt,
    policy = "write",
    mode = "queue",
    worktreePath = null,
    followUpReviewer = null,
    followUpChain = [],
    autoDiscussion = null,
    originalPrompt = null,
    priorReplies = [],
  }) {
    const lane = this.#getLane(roomId, participant.id);

    if (mode === "interrupt" && lane.running && lane.activeRunId) {
      await this.cancelRun(lane.activeRunId, "interrupted_by_user");
      if (lane.activePromise) {
        await lane.activePromise.catch(() => {});
      }
    }

    const { run, event } = this.store.createRun({
      taskId,
      roomId,
      participantId: participant.id,
      executorType: "daemon",
      worktreePath,
      status: "queued",
    });
    this.emitEvent(event);

    lane.queue.push({
      run,
      participant,
      prompt,
      policy,
      worktreePath,
      followUpReviewer,
      followUpChain,
      autoDiscussion,
      originalPrompt: originalPrompt ?? prompt,
      priorReplies,
    });
    this.#drainLane(roomId, participant.id);
    return run;
  }

  #drainLane(roomId, participantId) {
    const lane = this.#getLane(roomId, participantId);
    if (lane.running || lane.queue.length === 0) return;

    const item = lane.queue.shift();
    lane.running = true;
    lane.activeRunId = item.run.id;

    const p = this.#executeRunItem(item).finally(() => {
      lane.running = false;
      lane.activeRunId = null;
      lane.activePromise = null;
      this.#drainLane(roomId, participantId);
    });
    lane.activePromise = p;
  }

  #buildRoomSafePrompt(roomId, participant, rawPrompt, autoDiscussion = null) {
    if (String(rawPrompt).includes("[Collaborative Room Context]")) {
      return rawPrompt;
    }
    const others = this.store
      .listParticipants(roomId)
      .filter((p) => p.kind !== "human" && p.id !== participant.id)
      .map((p) => p.displayName)
      .join(", ");

    let handoffRule = "";
    if (autoDiscussion) {
      const isFinalHop = autoDiscussion.hopCount >= autoDiscussion.maxHops;
      handoffRule = isFinalHop
        ? `4. AUTONOMOUS CONVERGENCE (FINAL TURN ${autoDiscussion.hopCount}/${autoDiscussion.maxHops}): This is the final turn of this discussion. Give a crisp concluding answer/summary without asking new open questions, and end your message with a standalone line: [CONVERGED]\n`
        : `4. AUTONOMOUS CONVERGENCE (Turn ${autoDiscussion.hopCount}/${autoDiscussion.maxHops}):\n` +
          `   - If the other participant still needs to answer your question, respond to your points, or resolve an open disagreement, end your message with a standalone line: [HANDOFF: next]\n` +
          `   - If all questions have been answered and the discussion has naturally converged, end your message with a standalone line: [CONVERGED]\n` +
          `   - Never drag out the discussion with filler; converge proactively once the goal is met.\n`;
    }

    return (
      `[Collaborative Room Context]\n` +
      `You are "${participant.displayName}" in a shared multi-agent collaboration room with the human user` +
      (others ? ` and other agents (${others})` : "") +
      `.\n` +
      `CRITICAL RULES:\n` +
      `1. Reply directly in this room with your own perspective. Do NOT call any MCP tool such as acp_ask, acp_list_sessions, acp-codex, or acp-antigravity to privately message other agents — the room runtime coordinates turns between agents automatically.\n` +
      `2. If asked to draw/plot/visualize a chart or image, generate a real .png or .svg image file in the workspace and embed it using standard Markdown image syntax ![title](relative-or-absolute-path.png) — the room UI renders local workspace images inline automatically. Do NOT fall back to raw mermaid/xychart text blocks.\n` +
      `3. Keep your response focused, structured, and concise.\n` +
      handoffRule +
      `\nUser / Room Prompt:\n${rawPrompt}`
    );
  }

  /**
   * 解析并剥离 Agent 末尾的自主交接/收敛标记（[HANDOFF: next] / [CONVERGED]）
   */
  #parseConvergenceSignal(rawText) {
    const text = String(rawText || "").trim();
    const match = text.match(/(?:\r?\n|\s)*\[(HANDOFF(?:\s*:\s*[^\]]+)?|CONVERGED)\]\s*$/i);
    if (!match) {
      return { cleanText: text, signal: null };
    }
    const cleanText = text.slice(0, match.index).trim();
    const signal = match[1].toUpperCase().startsWith("CONVERGED") ? "converged" : "handoff";
    return { cleanText, signal };
  }

  async #executeRunItem({
    run,
    participant,
    prompt,
    policy,
    worktreePath,
    followUpReviewer,
    followUpChain = [],
    autoDiscussion = null,
    originalPrompt = null,
    priorReplies = [],
  }) {
    const room = this.store.getRoom(run.roomId);
    const effectiveCwd = worktreePath || room.cwd;

    const liveState = {
      runId: run.id,
      roomId: run.roomId,
      taskId: run.taskId,
      participantId: participant.id,
      participantName: participant.displayName,
      startedAt: Date.now(),
      text: "",
      lastTool: null,
      toolCount: 0,
      updatedAt: Date.now(),
    };
    this.liveRuns.set(run.id, liveState);

    const started = this.store.updateRun(run.id, { status: "running" }, "run.running");
    if (started) this.emitEvent(started.event);

    let lastDeltaBroadcastAt = 0;
    let pendingDeltaChars = 0;
    const broadcastLiveDelta = (force = false) => {
      const now = Date.now();
      if (!force && now - lastDeltaBroadcastAt < 120 && pendingDeltaChars < 32) return;
      lastDeltaBroadcastAt = now;
      pendingDeltaChars = 0;
      liveState.updatedAt = now;
      this.emitEvent({
        ephemeral: true,
        seq: null,
        roomId: run.roomId,
        taskId: run.taskId,
        type: "run.delta",
        payload: { ...liveState },
        createdAt: now,
      });
    };

    try {
      if (participant.kind === "a2a_remote") {
        if (typeof this.invokeRemoteA2A !== "function") {
          throw new Error("A2A 出站客户端尚未初始化");
        }
        const remoteRes = await this.invokeRemoteA2A({
          roomId: run.roomId,
          taskId: run.taskId,
          runId: run.id,
          participant,
          prompt,
        });
        const done = this.store.updateRun(run.id, { status: "completed" }, "run.completed");
        if (done) this.emitEvent(done.event);

        const { message, event: msgEv } = this.store.addMessage({
          roomId: run.roomId,
          taskId: run.taskId,
          runId: run.id,
          senderId: participant.id,
          senderName: participant.displayName,
          senderKind: "a2a_remote",
          content: remoteRes?.text || "(远端 A2A Agent 无文本返回)",
          meta: { remoteTaskId: remoteRes?.remoteTaskId ?? null, artifacts: remoteRes?.artifacts ?? [] },
        });
        this.emitEvent(msgEv);
        return { run: done?.run, message };
      }

      // 本地 ACP Agent 执行
      const session = await this.#getOrCreateAcpSession({
        roomId: run.roomId,
        participant,
        cwd: effectiveCwd,
        policy,
      });

      const bindEv = this.store.updateRun(run.id, { acpSessionId: session.id }, "run.session_bound");
      if (bindEv) this.emitEvent(bindEv.event);

      let promptForTurn = prompt;
      const summaryEntry = this.roomContextSummaries.get(run.roomId);
      if (summaryEntry && !summaryEntry.injectedSessions.has(session.id)) {
        summaryEntry.injectedSessions.add(session.id);
        promptForTurn =
          `[Compacted Previous Conversation Summary]\n${summaryEntry.summary}\n\n` +
          `[Current Request]\n${prompt}`;
      }
      const guardedPrompt = this.#buildRoomSafePrompt(run.roomId, participant, promptForTurn, autoDiscussion);
      const turnRes = await session.runTurn({
        prompt: guardedPrompt,
        policy,
        onUpdate: (upd) => {
          if (upd.type === "text_chunk" && upd.text) {
            liveState.text += upd.text;
            pendingDeltaChars += upd.text.length;
            broadcastLiveDelta(false);
          } else if (upd.type === "tool_call") {
            liveState.lastTool = upd.title;
            liveState.toolCount += 1;
            broadcastLiveDelta(true);
            const ev = this.store.appendEvent({
              roomId: run.roomId,
              taskId: run.taskId,
              type: "run.tool_call",
              payload: { runId: run.id, participantId: participant.id, title: upd.title, kind: upd.kind },
            });
            this.emitEvent(ev);
          }
        },
        onPermissionRequest: async (permReq) => {
          return await this.requestHumanApproval({
            roomId: run.roomId,
            taskId: run.taskId,
            runId: run.id,
            kind: "permission",
            prompt: `${participant.displayName} 请求执行操作：${permReq.title}`,
            payload: {
              participantId: participant.id,
              kind: permReq.kind,
              title: permReq.title,
              options: permReq.options,
            },
          });
        },
      });

      if (turnRes.cancelled) {
        const cancelled = this.store.updateRun(run.id, { status: "cancelled" }, "run.cancelled");
        if (cancelled) this.emitEvent(cancelled.event);
        return { run: cancelled?.run };
      }

      const done = this.store.updateRun(run.id, { status: "completed" }, "run.completed");
      if (done) this.emitEvent(done.event);

      const { cleanText, signal } = autoDiscussion
        ? this.#parseConvergenceSignal(turnRes.text)
        : { cleanText: turnRes.text, signal: null };

      const { message, event: msgEv } = this.store.addMessage({
        roomId: run.roomId,
        taskId: run.taskId,
        runId: run.id,
        senderId: participant.id,
        senderName: participant.displayName,
        senderKind: "acp",
        content: cleanText || "(无文本输出)",
        meta: {
          stopReason: turnRes.stopReason,
          toolCount: turnRes.toolCalls.length,
          tools: turnRes.toolCalls.slice(0, 12),
          worktreePath,
          convergenceSignal: signal,
        },
      });
      this.emitEvent(msgEv);

      // 自主接力与主动收敛模式（多方 @all / @agy @codex）
      if (autoDiscussion && cleanText) {
        const { participants: discList, currentIndex, hopCount, maxHops } = autoDiscussion;
        const reachedLimit = hopCount >= maxHops;
        // 决定是否继续交棒：
        // 1) 明确 [CONVERGED] 或达到上限 -> 停止并落收敛提示；
        // 2) 明确 [HANDOFF: next] -> 交棒给下一位；
        // 3) 未写标记时兜底：若尚未每人发满 1 次，或回复以问号结尾仍抛出了问题 -> 继续交棒，否则主动收敛
        const endsWithQuestion = /[?？]\s*$/.test(cleanText);
        const shouldContinue =
          !reachedLimit &&
          (signal === "handoff" ||
            (signal === null && (hopCount < discList.length || endsWithQuestion)));

        if (shouldContinue) {
          const nextIndex = (currentIndex + 1) % discList.length;
          const nextParticipant = discList[nextIndex];
          const nextPrior = [...priorReplies, { name: participant.displayName, text: cleanText }];
          const historyBlock = nextPrior
            .map((item) => `--- ${item.name} ---\n${item.text}`)
            .join("\n\n");
          const relayPrompt =
            `Continue this multi-agent discussion in the room. Respond directly to ${participant.displayName}'s latest message (answer their question, challenge assumptions, or converge on a conclusion).\n\n` +
            `Original user request:\n${originalPrompt ?? prompt}\n\n` +
            `Conversation so far:\n${historyBlock}`;
          await this.enqueueParticipantWork({
            roomId: run.roomId,
            taskId: run.taskId,
            participant: nextParticipant,
            prompt: relayPrompt,
            policy,
            mode: "queue",
            worktreePath,
            followUpReviewer: null,
            followUpChain: [],
            autoDiscussion: {
              participants: discList,
              currentIndex: nextIndex,
              hopCount: hopCount + 1,
              maxHops,
            },
            originalPrompt: originalPrompt ?? prompt,
            priorReplies: nextPrior,
          });
        } else {
          const { event: convEv } = this.store.addMessage({
            roomId: run.roomId,
            taskId: run.taskId,
            senderId: "system",
            senderName: "系统",
            senderKind: "system",
            content: reachedLimit
              ? `已达自主讨论上限（${hopCount} 棒），暂停等待你的指示`
              : `双方已主动收敛（共 ${hopCount} 棒）`,
            meta: { divider: true, action: "discussion_converged", hopCount },
          });
          this.emitEvent(convEv);
        }
      } else if (Array.isArray(followUpChain) && followUpChain.length > 0 && cleanText) {
        const [nextParticipant, ...remainingChain] = followUpChain;
        const nextPrior = [...priorReplies, { name: participant.displayName, text: turnRes.text }];
        const historyBlock = nextPrior
          .map((item) => `--- ${item.name} ---\n${item.text}`)
          .join("\n\n");
        const relayPrompt =
          `Continue the multi-agent discussion in this room. Respond directly to the previous participant(s)' points — highlight agreements, disagreements, blind spots, or complementary perspectives.\n\n` +
          `Original user request:\n${originalPrompt ?? prompt}\n\n` +
          `Previous responses in this room:\n${historyBlock}`;
        await this.enqueueParticipantWork({
          roomId: run.roomId,
          taskId: run.taskId,
          participant: nextParticipant,
          prompt: relayPrompt,
          policy,
          mode: "queue",
          worktreePath,
          followUpReviewer: null,
          followUpChain: remainingChain,
          originalPrompt: originalPrompt ?? prompt,
          priorReplies: nextPrior,
        });
      } else if (followUpReviewer && turnRes.text) {
        // 若配置了默认自动评审队友（例如 Codex 完成后由 Antigravity 发表评审观点）
        const reviewPrompt =
          `You are reviewing ${participant.displayName}'s response in a collaborative room. ` +
          `Provide a concise, high-signal review (edge cases, risks, or approval). Do not edit files.\n\n` +
          `Original user request:\n${prompt}\n\n${participant.displayName}'s output:\n${turnRes.text}`;
        await this.enqueueParticipantWork({
          roomId: run.roomId,
          taskId: run.taskId,
          participant: followUpReviewer,
          prompt: reviewPrompt,
          policy: "readonly",
          mode: "queue",
          worktreePath,
          followUpReviewer: null,
        });
      }

      return { run: done?.run, message };
    } catch (err) {
      const failed = this.store.updateRun(run.id, { status: "failed" }, "run.failed");
      if (failed) this.emitEvent(failed.event);
      const { event: errMsgEv } = this.store.addMessage({
        roomId: run.roomId,
        taskId: run.taskId,
        runId: run.id,
        senderId: participant.id,
        senderName: participant.displayName,
        senderKind: "system",
        content: `执行失败：${err?.message ?? String(err)}`,
        meta: { error: true },
      });
      this.emitEvent(errMsgEv);
      return { error: err };
    } finally {
      this.liveRuns.delete(run.id);
    }
  }

  async #getOrCreateAcpSession({ roomId, participant, cwd, policy }) {
    const key = `${roomId}:${participant.id}:${cwd}`;
    const existing = this.acpSessions.get(key);
    if (existing && !existing.exited && !existing.isolated && existing.policy === policy) {
      return existing;
    }
    if (existing) {
      await existing.close("recreate_for_policy_or_exit").catch(() => {});
      this.acpSessions.delete(key);
    }

    const agentKey = participant.config?.agentKey || participant.id;
    const session = await this.spawnSession({
      id: `${agentKey}-${Date.now().toString(36).slice(-5)}`,
      agentKey,
      cwd,
      policy,
      caller: `Room:${roomId}`,
      groupId: roomId,
      source: "room-runtime",
      onExit: () => {
        if (this.acpSessions.get(key) === session) {
          this.acpSessions.delete(key);
        }
      },
    });
    this.acpSessions.set(key, session);
    return session;
  }

  /**
   * 精准中止指定 Run：先结算其全部挂起审批为 cancelled，再向目标 ACP 会话发取消信号
   */
  async cancelRun(runId, reason = "user_cancelled") {
    const run = this.store.getRun(runId);
    if (!run) return { found: false };

    const reqEv = this.store.appendEvent({
      roomId: run.roomId,
      taskId: run.taskId,
      type: "run.cancel_requested",
      payload: { runId, reason },
    });
    this.emitEvent(reqEv);

    // 结算所有关联的 pending 审批，避免继续阻塞
    const cancelledApprovals = this.store.cancelPendingApprovalsForRun(runId);
    for (const apr of cancelledApprovals) {
      const waiter = this.pendingApprovalWaiters.get(apr.id);
      if (waiter) {
        clearTimeout(waiter.timer);
        this.pendingApprovalWaiters.delete(apr.id);
        waiter.resolve({ cancelled: true });
      }
    }

    if (run.status === "queued") {
      const lane = this.#getLane(run.roomId, run.participantId);
      lane.queue = lane.queue.filter((q) => q.run.id !== runId);
      const upd = this.store.updateRun(runId, { status: "cancelled" }, "run.cancelled");
      if (upd) this.emitEvent(upd.event);
      return { found: true, accepted: true, immediate: true, run: upd?.run };
    }

    // 查找并取消对应的活跃 ACP 会话回合
    for (const session of this.acpSessions.values()) {
      if (session.id === run.acpSessionId && session.busy) {
        session.cancelActiveTurn(reason);
        return { found: true, accepted: true, immediate: false };
      }
    }

    // 若为 IDE Bridge 托管会话，投递取消命令
    if (run.executorType === "ide_bridge" && run.executorLease) {
      const dispatched = this.dispatchBridgeCommand(run.executorLease, {
        type: "cancel_session",
        sessionId: run.acpSessionId,
        runId,
        reason,
      });
      return { found: true, accepted: dispatched, immediate: false };
    }

    return { found: true, accepted: false, reason: "run_not_active" };
  }

  // ==================== 审批与澄清状态机（与 A2A input-required 双向联动） ====================

  /**
   * 创建一个挂起的审批或澄清请求，并将关联 Task 状态切换为 input-required
   */
  requestHumanApproval({ roomId, taskId, runId, kind = "permission", prompt, payload = {} }) {
    const deadlineAt = Date.now() + this.approvalTimeoutMs;
    const { approval, event } = this.store.createApproval({
      roomId,
      taskId,
      runId,
      kind,
      prompt,
      payload,
      deadlineAt,
    });
    this.emitEvent(event);

    if (taskId) {
      const curTask = this.store.getTask(taskId);
      if (curTask && curTask.state !== "input-required") {
        const upd = this.store.updateTask(
          taskId,
          { state: "input-required" },
          "task.status_changed",
          { ...curTask, state: "input-required", blockingApprovalId: approval.id, prompt }
        );
        if (upd) this.emitEvent(upd.event);
      }
    }

    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        this.pendingApprovalWaiters.delete(approval.id);
        const res = this.store.resolveApproval(approval.id, {
          status: "expired",
          decision: { reason: "timeout" },
          actor: "system",
        });
        if (res.event) this.emitEvent(res.event);
        this.#maybeResumeTaskAfterApproval(taskId);
        resolve({ cancelled: true, expired: true });
      }, this.approvalTimeoutMs);
      timer.unref?.();

      this.pendingApprovalWaiters.set(approval.id, { resolve, timer });
    });
  }

  /**
   * 结算审批或澄清请求（幂等 + 冲突返回 409）；多个阻塞项全部结算后才恢复 Task 为 working
   */
  resolveHumanApproval(approvalId, { approved = null, optionId = null, answer = null, status = null, actor = "human" }) {
    const cur = this.store.getApproval(approvalId);
    if (!cur) return { outcome: "not_found" };

    // 校验 permission 的 optionId 必须存在于原始 options 中（若传了 optionId）
    if (cur.kind === "permission" && optionId) {
      const opts = cur.payload?.options ?? [];
      if (opts.length > 0 && !opts.some((o) => o.optionId === optionId)) {
        return { outcome: "invalid_option", error: "无效的 optionId" };
      }
    }

    const finalStatus =
      status ||
      (cur.kind === "clarification" ? "resolved" : approved === true ? "approved" : approved === false ? "denied" : "resolved");
    const decision = { approved, optionId, answer };

    const res = this.store.resolveApproval(approvalId, { status: finalStatus, decision, actor });
    if (res.outcome !== "resolved") {
      return res;
    }

    this.emitEvent(res.event);

    // 唤醒挂起的 Promise
    const waiter = this.pendingApprovalWaiters.get(approvalId);
    if (waiter) {
      clearTimeout(waiter.timer);
      this.pendingApprovalWaiters.delete(approvalId);
      waiter.resolve({
        approved: finalStatus === "approved",
        optionId,
        answer,
        cancelled: finalStatus === "cancelled",
      });
    }

    // 仅当同一 Task 下不再有其他 pending 阻塞项时，才恢复 Task 为 working
    this.#maybeResumeTaskAfterApproval(cur.taskId);
    return res;
  }

  #maybeResumeTaskAfterApproval(taskId) {
    if (!taskId) return;
    const remaining = this.store.listApprovals({ taskId, status: "pending" });
    if (remaining.length > 0) return;
    const task = this.store.getTask(taskId);
    if (task && task.state === "input-required") {
      const upd = this.store.updateTask(taskId, { state: "working" }, "task.status_changed");
      if (upd) this.emitEvent(upd.event);
    }
  }

  // ==================== 规格升版与旧制品过期 ====================

  bumpTaskSpec(taskId, newSpecContent, actorName = "你") {
    const task = this.store.getTask(taskId);
    if (!task) throw new Error(`Task 不存在: ${taskId}`);
    const nextSpecVer = Number(task.specVersion) + 1;

    const { artifact, event: artEv } = this.store.createArtifact({
      roomId: task.roomId,
      taskId,
      name: "spec.md",
      kind: "spec",
      sourceSpecVersion: nextSpecVer,
      baseOid: task.baseOid,
      content: newSpecContent,
      summary: `${actorName} 更新规格至 v${nextSpecVer}`,
    });
    this.emitEvent(artEv);

    const upd = this.store.updateTask(taskId, { specVersion: nextSpecVer }, "task.spec_bumped");
    if (upd) this.emitEvent(upd.event);

    const staleIds = this.store.markStaleArtifacts({
      roomId: task.roomId,
      taskId,
      currentSpecVersion: nextSpecVer,
      currentBaseOid: task.baseOid,
    });
    return { task: upd?.task, artifact, staleIds };
  }

  // ==================== IDE Bridge 认证长轮询控制面 ====================

  registerBridge(bridgeInstanceId, { sessions = [] } = {}) {
    if (!this.bridges.has(bridgeInstanceId)) {
      this.bridges.set(bridgeInstanceId, {
        bridgeInstanceId,
        lastSeenAt: Date.now(),
        sessions: new Map(),
        pendingCommands: [],
        pollWaiters: new Set(),
      });
    }
    const entry = this.bridges.get(bridgeInstanceId);
    entry.lastSeenAt = Date.now();
    entry.sessions.clear();
    for (const s of sessions) {
      entry.sessions.set(s.sessionId, s);
    }
    return { ok: true, bridgeInstanceId, registeredCount: entry.sessions.size };
  }

  listBridgeSessions() {
    const now = Date.now();
    const out = [];
    for (const [bridgeId, entry] of this.bridges.entries()) {
      if (now - entry.lastSeenAt > 120_000) continue;
      for (const s of entry.sessions.values()) {
        out.push({ ...s, bridgeInstanceId: bridgeId, lastSeenAt: entry.lastSeenAt });
      }
    }
    return out;
  }

  dispatchBridgeCommand(bridgeInstanceId, command) {
    const entry = this.bridges.get(bridgeInstanceId);
    if (!entry) return false;
    const cmd = { commandId: crypto.randomUUID(), ts: Date.now(), ...command };
    entry.pendingCommands.push(cmd);
    for (const resolve of entry.pollWaiters) {
      resolve(entry.pendingCommands.splice(0));
    }
    entry.pollWaiters.clear();
    return true;
  }

  pollBridgeCommands(bridgeInstanceId, timeoutMs = 20_000) {
    const entry = this.bridges.get(bridgeInstanceId);
    if (!entry) return Promise.resolve([]);
    entry.lastSeenAt = Date.now();
    if (entry.pendingCommands.length > 0) {
      return Promise.resolve(entry.pendingCommands.splice(0));
    }
    return new Promise((resolve) => {
      const done = (cmds) => {
        clearTimeout(timer);
        entry.pollWaiters.delete(done);
        resolve(cmds);
      };
      const timer = setTimeout(() => done([]), timeoutMs);
      timer.unref?.();
      entry.pollWaiters.add(done);
    });
  }

  /**
   * 关闭指定房间关联的所有底层 ACP 会话并清空排队任务
   */
  async #resetRoomSessions(roomId, reason = "context_reset") {
    // 清空该房间各参与者的待执行队列，并中止活跃回合
    for (const [key, lane] of this.lanes.entries()) {
      if (!key.startsWith(`${roomId}:`)) continue;
      lane.queue.length = 0;
      if (lane.running && lane.activeRunId) {
        await this.cancelRun(lane.activeRunId, reason).catch(() => {});
      }
    }
    // 关闭并移除该房间的全部 ACP 进程会话
    const toClose = [];
    for (const [key, session] of this.acpSessions.entries()) {
      if (!key.startsWith(`${roomId}:`)) continue;
      this.acpSessions.delete(key);
      toClose.push(session.close(reason).catch(() => {}));
    }
    await Promise.all(toClose);
  }

  /**
   * 清空房间上下文：销毁底层 ACP 会话，清除旧摘要，并在时间线插入清晰分割线
   */
  async clearRoomContext(roomId) {
    const room = this.store.getRoom(roomId);
    if (!room) throw new Error(`房间不存在: ${roomId}`);
    await this.#resetRoomSessions(roomId, "context_cleared");
    this.roomContextSummaries.delete(roomId);
    const { message, event } = this.store.addMessage({
      roomId,
      senderId: "system",
      senderName: "系统",
      senderKind: "system",
      content: "上下文已清空，以下为全新会话",
      meta: { divider: true, action: "context_cleared" },
    });
    this.emitEvent(event);
    return { ok: true, message };
  }

  /**
   * 压缩房间上下文：将自上次重置/压缩以来的对话浓缩为结构化摘要，销毁旧 ACP 会话释放 Token，下次发言自动带入摘要
   */
  async compactRoomContext(roomId) {
    const room = this.store.getRoom(roomId);
    if (!room) throw new Error(`房间不存在: ${roomId}`);
    const snap = this.store.getRoomSnapshot(roomId);
    const allMsgs = snap?.messages || [];

    // 仅取最近一次清空/压缩之后的对话
    let startIdx = 0;
    for (let i = allMsgs.length - 1; i >= 0; i--) {
      if (allMsgs[i].meta?.action === "context_cleared" || allMsgs[i].meta?.action === "context_compacted") {
        startIdx = i;
        break;
      }
    }
    const slice = allMsgs
      .slice(startIdx)
      .filter((m) => m.senderKind !== "system" || m.meta?.action === "context_compacted");

    if (slice.length === 0) {
      return { ok: true, empty: true, summary: "" };
    }

    const lines = [];
    for (const m of slice) {
      if (m.meta?.action === "context_compacted" && m.meta?.summary) {
        lines.push(`【历史前情摘要】\n${String(m.meta.summary).slice(0, 600)}`);
        continue;
      }
      const role = m.senderKind === "human" ? "用户" : m.senderName || m.senderId;
      const clean = String(m.content || "")
        .replace(/```[\s\S]*?```/g, "[代码块已省略]")
        .replace(/\s+/g, " ")
        .trim();
      const snippet = clean.length > 260 ? clean.slice(0, 260) + "…" : clean;
      lines.push(`- **${role}**：${snippet}`);
    }
    const summary = lines.join("\n").slice(0, 3200);

    await this.#resetRoomSessions(roomId, "context_compacted");
    this.roomContextSummaries.set(roomId, { summary, injectedSessions: new Set() });

    const { message, event } = this.store.addMessage({
      roomId,
      senderId: "system",
      senderName: "系统",
      senderKind: "system",
      content: `已压缩 ${slice.length} 条对话为上下文摘要（旧会话已释放，后续将基于此摘要继续）`,
      meta: { divider: true, action: "context_compacted", summary, count: slice.length },
    });
    this.emitEvent(event);
    return { ok: true, count: slice.length, summary, message };
  }

  /**
   * 归档或恢复协作空间：归档时先释放底层活跃 ACP 会话
   */
  async archiveRoom(roomId, archived = true) {
    const room = this.store.getRoom(roomId);
    if (!room) throw new Error(`房间不存在: ${roomId}`);
    if (archived) {
      await this.#resetRoomSessions(roomId, "room_archived");
      this.roomContextSummaries.delete(roomId);
    }
    const res = this.store.setRoomStatus(roomId, archived ? "archived" : "active");
    if (res) this.emitEvent(res.event);
    return { ok: true, room: res?.room };
  }

  /**
   * 彻底删除协作空间：先销毁底层 ACP 会话与内存态进度，再级联删除数据库记录
   */
  async deleteRoom(roomId) {
    const room = this.store.getRoom(roomId);
    if (!room) return { ok: false, error: "Room not found" };
    await this.#resetRoomSessions(roomId, "room_deleted");
    this.roomContextSummaries.delete(roomId);
    for (const [runId, lr] of this.liveRuns.entries()) {
      if (lr.roomId === roomId) this.liveRuns.delete(runId);
    }
    const deleted = this.store.deleteRoom(roomId);
    return { ok: deleted, roomId };
  }

  /**
   * 温和回收所有空闲中的底层 ACP 会话（用于切换模型/思考强度后让下一轮立刻生效）
   */
  async recycleIdleSessions() {
    const closing = [];
    for (const [key, session] of this.acpSessions.entries()) {
      if (session.busy) continue;
      this.acpSessions.delete(key);
      closing.push(session.close("model_config_updated").catch(() => {}));
    }
    await Promise.all(closing);
    return closing.length;
  }

  async shutdown() {
    for (const waiter of this.pendingApprovalWaiters.values()) {
      clearTimeout(waiter.timer);
      waiter.resolve({ cancelled: true });
    }
    this.pendingApprovalWaiters.clear();
    await Promise.all(Array.from(this.acpSessions.values()).map((s) => s.close("runtime_shutdown").catch(() => {})));
    this.acpSessions.clear();
  }
}
