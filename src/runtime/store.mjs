/**
 * acp-hub v2 持久化存储层（基于 Node 24 原生 node:sqlite DatabaseSync）：
 * - 单进程（Hub Daemon）写库，开启 WAL + 外键 + 有限锁等待
 * - 业务状态变更与持久 events 行同事务提交，确保 SSE 游标与快照强一致
 * - 制品文件先写同卷临时文件、校验 SHA-256 后原子改名，防止半写损坏与路径穿越
 */
import crypto from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";

const SAFE_SEGMENT_RE = /^[A-Za-z0-9._-]+$/;

function genId(prefix) {
  return `${prefix}_${Date.now().toString(36)}_${crypto.randomBytes(4).toString("hex")}`;
}

function safeJsonParse(str, fallback = null) {
  if (typeof str !== "string" || !str) return fallback;
  try {
    return JSON.parse(str);
  } catch {
    return fallback;
  }
}

export class HubStore {
  constructor({ dataDir }) {
    this.dataDir = path.resolve(dataDir);
    this.dbPath = path.join(this.dataDir, "hub.sqlite");
    this.artifactsDir = path.join(this.dataDir, "artifacts");
    mkdirSync(this.dataDir, { recursive: true });
    mkdirSync(this.artifactsDir, { recursive: true });
    this.realArtifactsDir = realpathSync(this.artifactsDir);

    this.db = new DatabaseSync(this.dbPath);
    this.db.exec("PRAGMA journal_mode = WAL;");
    this.db.exec("PRAGMA foreign_keys = ON;");
    this.db.exec("PRAGMA busy_timeout = 5000;");

    this.#migrate();
    this.#cleanupOrphanTemps();
  }

  #migrate() {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS rooms (
        id TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        cwd TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'active',
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS participants (
        room_id TEXT NOT NULL,
        id TEXT NOT NULL,
        kind TEXT NOT NULL,
        display_name TEXT NOT NULL,
        config_json TEXT NOT NULL DEFAULT '{}',
        status TEXT NOT NULL DEFAULT 'idle',
        created_at INTEGER NOT NULL,
        PRIMARY KEY (room_id, id),
        FOREIGN KEY (room_id) REFERENCES rooms(id) ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS tasks (
        id TEXT PRIMARY KEY,
        room_id TEXT NOT NULL,
        title TEXT NOT NULL,
        source TEXT NOT NULL DEFAULT 'web',
        external_task_id TEXT,
        context_id TEXT,
        caller_id TEXT,
        state TEXT NOT NULL DEFAULT 'submitted',
        base_oid TEXT,
        spec_version INTEGER NOT NULL DEFAULT 1,
        merge_intent_json TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        FOREIGN KEY (room_id) REFERENCES rooms(id) ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS idx_tasks_room ON tasks(room_id, updated_at DESC);
      CREATE INDEX IF NOT EXISTS idx_tasks_ext ON tasks(external_task_id);

      CREATE TABLE IF NOT EXISTS runs (
        id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL,
        room_id TEXT NOT NULL,
        participant_id TEXT NOT NULL,
        acp_session_id TEXT,
        generation INTEGER NOT NULL DEFAULT 1,
        executor_type TEXT NOT NULL DEFAULT 'daemon',
        executor_lease TEXT,
        worktree_path TEXT,
        candidate_oid TEXT,
        status TEXT NOT NULL DEFAULT 'queued',
        started_at INTEGER NOT NULL,
        ended_at INTEGER,
        FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE,
        FOREIGN KEY (room_id) REFERENCES rooms(id) ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS idx_runs_room ON runs(room_id, started_at DESC);
      CREATE INDEX IF NOT EXISTS idx_runs_task ON runs(task_id, started_at ASC);

      CREATE TABLE IF NOT EXISTS messages (
        id TEXT PRIMARY KEY,
        room_id TEXT NOT NULL,
        task_id TEXT,
        run_id TEXT,
        sender_id TEXT NOT NULL,
        sender_name TEXT NOT NULL,
        sender_kind TEXT NOT NULL,
        content TEXT NOT NULL,
        meta_json TEXT NOT NULL DEFAULT '{}',
        created_at INTEGER NOT NULL,
        FOREIGN KEY (room_id) REFERENCES rooms(id) ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS idx_messages_room ON messages(room_id, created_at ASC);

      CREATE TABLE IF NOT EXISTS artifacts (
        id TEXT PRIMARY KEY,
        room_id TEXT NOT NULL,
        task_id TEXT,
        run_id TEXT,
        name TEXT NOT NULL,
        version INTEGER NOT NULL DEFAULT 1,
        kind TEXT NOT NULL DEFAULT 'text',
        source_spec_version INTEGER NOT NULL DEFAULT 1,
        base_oid TEXT,
        candidate_oid TEXT,
        file_path TEXT NOT NULL,
        sha256 TEXT NOT NULL,
        summary TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT 'active',
        created_at INTEGER NOT NULL,
        FOREIGN KEY (room_id) REFERENCES rooms(id) ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS idx_artifacts_room ON artifacts(room_id, created_at DESC);
      CREATE INDEX IF NOT EXISTS idx_artifacts_task ON artifacts(task_id, created_at ASC);

      CREATE TABLE IF NOT EXISTS approvals (
        id TEXT PRIMARY KEY,
        room_id TEXT NOT NULL,
        task_id TEXT,
        run_id TEXT,
        kind TEXT NOT NULL,
        prompt TEXT NOT NULL,
        payload_json TEXT NOT NULL DEFAULT '{}',
        status TEXT NOT NULL DEFAULT 'pending',
        decision_json TEXT,
        actor TEXT,
        deadline_at INTEGER,
        resolved_at INTEGER,
        created_at INTEGER NOT NULL,
        FOREIGN KEY (room_id) REFERENCES rooms(id) ON DELETE CASCADE
      );
      CREATE INDEX IF NOT EXISTS idx_approvals_room ON approvals(room_id, status);
      CREATE INDEX IF NOT EXISTS idx_approvals_task ON approvals(task_id, status);

      CREATE TABLE IF NOT EXISTS events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        room_id TEXT NOT NULL,
        task_id TEXT,
        type TEXT NOT NULL,
        payload_json TEXT NOT NULL DEFAULT '{}',
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_events_room_seq ON events(room_id, seq ASC);
      CREATE INDEX IF NOT EXISTS idx_events_task_seq ON events(task_id, seq ASC);

      CREATE TABLE IF NOT EXISTS idempotency_keys (
        scope TEXT NOT NULL,
        key TEXT NOT NULL,
        response_json TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (scope, key)
      );
    `);
  }

  #cleanupOrphanTemps() {
    try {
      const walk = (dir) => {
        for (const entry of readdirSync(dir, { withFileTypes: true })) {
          const full = path.join(dir, entry.name);
          if (entry.isDirectory()) {
            walk(full);
          } else if (entry.name.startsWith(".tmp-")) {
            try {
              unlinkSync(full);
            } catch {}
          }
        }
      };
      walk(this.realArtifactsDir);
    } catch {
      // 忽略清理异常
    }
  }

  close() {
    try {
      this.db.close();
    } catch {}
  }

  /**
   * 在单个短事务内执行变更（支持嵌套调用时复用当前事务）
   */
  transaction(fn) {
    if (this._inTx) return fn();
    this._inTx = true;
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = fn();
      this.db.exec("COMMIT");
      return result;
    } catch (err) {
      try {
        this.db.exec("ROLLBACK");
      } catch {}
      throw err;
    } finally {
      this._inTx = false;
    }
  }

  appendEvent({ roomId, taskId = null, type, payload = {} }) {
    const now = Date.now();
    const stmt = this.db.prepare(
      "INSERT INTO events (room_id, task_id, type, payload_json, created_at) VALUES (?, ?, ?, ?, ?)"
    );
    const info = stmt.run(roomId, taskId, type, JSON.stringify(payload), now);
    return {
      seq: Number(info.lastInsertRowid),
      roomId,
      taskId,
      type,
      payload,
      createdAt: now,
    };
  }

  getLatestSeq(roomId = null) {
    if (roomId) {
      const row = this.db.prepare("SELECT COALESCE(MAX(seq), 0) AS m FROM events WHERE room_id = ?").get(roomId);
      return Number(row?.m ?? 0);
    }
    const row = this.db.prepare("SELECT COALESCE(MAX(seq), 0) AS m FROM events").get();
    return Number(row?.m ?? 0);
  }

  getEventsSince({ roomId = null, taskId = null, sinceSeq = 0, limit = 500 }) {
    let sql = "SELECT seq, room_id, task_id, type, payload_json, created_at FROM events WHERE seq > ?";
    const args = [Number(sinceSeq) || 0];
    if (roomId) {
      sql += " AND room_id = ?";
      args.push(roomId);
    }
    if (taskId) {
      sql += " AND task_id = ?";
      args.push(taskId);
    }
    sql += " ORDER BY seq ASC LIMIT ?";
    args.push(limit);
    return this.db.prepare(sql).all(...args).map((r) => ({
      seq: Number(r.seq),
      roomId: r.room_id,
      taskId: r.task_id,
      type: r.type,
      payload: safeJsonParse(r.payload_json, {}),
      createdAt: r.created_at,
    }));
  }

  // ==================== Rooms & Participants ====================

  createRoom({ id = genId("room"), title, cwd, participants = [] }) {
    const now = Date.now();
    const resolvedCwd = path.resolve(cwd || process.cwd());
    return this.transaction(() => {
      this.db
        .prepare("INSERT INTO rooms (id, title, cwd, status, created_at, updated_at) VALUES (?, ?, ?, 'active', ?, ?)")
        .run(id, title, resolvedCwd, now, now);

      const defaults = participants.length
        ? participants
        : [
            { id: "human", kind: "human", displayName: "你", config: {} },
            { id: "codex", kind: "acp", displayName: "Codex", config: { agentKey: "codex" } },
            { id: "agy", kind: "acp", displayName: "Antigravity", config: { agentKey: "agy" } },
          ];

      const ins = this.db.prepare(
        "INSERT INTO participants (room_id, id, kind, display_name, config_json, status, created_at) VALUES (?, ?, ?, ?, ?, 'idle', ?)"
      );
      for (const p of defaults) {
        ins.run(id, p.id, p.kind, p.displayName, JSON.stringify(p.config ?? {}), now);
      }

      const ev = this.appendEvent({ roomId: id, type: "room.created", payload: { id, title, cwd: resolvedCwd } });
      return { room: this.getRoom(id), event: ev };
    });
  }

  listRooms() {
    return this.db
      .prepare("SELECT id, title, cwd, status, created_at, updated_at FROM rooms ORDER BY updated_at DESC")
      .all()
      .map((r) => ({
        id: r.id,
        title: r.title,
        cwd: r.cwd,
        status: r.status,
        createdAt: r.created_at,
        updatedAt: r.updated_at,
      }));
  }

  getRoom(roomId) {
    const r = this.db.prepare("SELECT id, title, cwd, status, created_at, updated_at FROM rooms WHERE id = ?").get(roomId);
    if (!r) return null;
    return {
      id: r.id,
      title: r.title,
      cwd: r.cwd,
      status: r.status,
      createdAt: r.created_at,
      updatedAt: r.updated_at,
    };
  }

  updateRoomTitle(roomId, title) {
    const now = Date.now();
    const cleanTitle = String(title || "").trim().slice(0, 48);
    if (!cleanTitle) return null;
    return this.transaction(() => {
      this.db.prepare("UPDATE rooms SET title = ?, updated_at = ? WHERE id = ?").run(cleanTitle, now, roomId);
      const room = this.getRoom(roomId);
      if (!room) return null;
      const ev = this.appendEvent({ roomId, type: "room.updated", payload: room });
      return { room, event: ev };
    });
  }

  setRoomStatus(roomId, status) {
    const allowed = status === "archived" ? "archived" : "active";
    const now = Date.now();
    return this.transaction(() => {
      const existing = this.getRoom(roomId);
      if (!existing) return null;
      this.db.prepare("UPDATE rooms SET status = ?, updated_at = ? WHERE id = ?").run(allowed, now, roomId);
      const room = this.getRoom(roomId);
      const ev = this.appendEvent({ roomId, type: "room.updated", payload: room });
      return { room, event: ev };
    });
  }

  deleteRoom(roomId) {
    return this.transaction(() => {
      const existing = this.getRoom(roomId);
      if (!existing) return false;
      this.db.prepare("DELETE FROM events WHERE room_id = ?").run(roomId);
      this.db.prepare("DELETE FROM rooms WHERE id = ?").run(roomId);
      return true;
    });
  }

  upsertParticipant(roomId, { id, kind, displayName, config = {}, status = "idle" }) {
    const now = Date.now();
    return this.transaction(() => {
      this.db
        .prepare(
          `INSERT INTO participants (room_id, id, kind, display_name, config_json, status, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(room_id, id) DO UPDATE SET
             display_name = excluded.display_name,
             config_json = excluded.config_json,
             status = excluded.status`
        )
        .run(roomId, id, kind, displayName, JSON.stringify(config), status, now);
      const ev = this.appendEvent({
        roomId,
        type: "participant.updated",
        payload: { id, kind, displayName, status, config },
      });
      return { participant: this.getParticipant(roomId, id), event: ev };
    });
  }

  getParticipant(roomId, participantId) {
    const r = this.db
      .prepare("SELECT room_id, id, kind, display_name, config_json, status, created_at FROM participants WHERE room_id = ? AND id = ?")
      .get(roomId, participantId);
    if (!r) return null;
    return {
      roomId: r.room_id,
      id: r.id,
      kind: r.kind,
      displayName: r.display_name,
      config: safeJsonParse(r.config_json, {}),
      status: r.status,
      createdAt: r.created_at,
    };
  }

  listParticipants(roomId) {
    return this.db
      .prepare("SELECT room_id, id, kind, display_name, config_json, status, created_at FROM participants WHERE room_id = ? ORDER BY created_at ASC")
      .all(roomId)
      .map((r) => ({
        roomId: r.room_id,
        id: r.id,
        kind: r.kind,
        displayName: r.display_name,
        config: safeJsonParse(r.config_json, {}),
        status: r.status,
        createdAt: r.created_at,
      }));
  }

  // ==================== Tasks & Runs ====================

  createTask({
    id = genId("task"),
    roomId,
    title,
    source = "web",
    externalTaskId = null,
    contextId = null,
    callerId = null,
    state = "submitted",
    baseOid = null,
    specVersion = 1,
  }) {
    const now = Date.now();
    return this.transaction(() => {
      this.db
        .prepare(
          `INSERT INTO tasks (id, room_id, title, source, external_task_id, context_id, caller_id, state, base_oid, spec_version, created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
        )
        .run(id, roomId, title, source, externalTaskId, contextId, callerId, state, baseOid, specVersion, now, now);
      this.db.prepare("UPDATE rooms SET updated_at = ? WHERE id = ?").run(now, roomId);
      const task = this.getTask(id);
      const ev = this.appendEvent({ roomId, taskId: id, type: "task.created", payload: task });
      return { task, event: ev };
    });
  }

  getTask(taskId) {
    const r = this.db.prepare("SELECT * FROM tasks WHERE id = ?").get(taskId);
    if (!r) return null;
    return this.#mapTask(r);
  }

  getTaskByExternalId(externalTaskId) {
    const r = this.db.prepare("SELECT * FROM tasks WHERE external_task_id = ?").get(externalTaskId);
    return r ? this.#mapTask(r) : null;
  }

  listTasks({ roomId = null, callerId = null, limit = 50 } = {}) {
    let sql = "SELECT * FROM tasks WHERE 1=1";
    const args = [];
    if (roomId) {
      sql += " AND room_id = ?";
      args.push(roomId);
    }
    if (callerId) {
      sql += " AND caller_id = ?";
      args.push(callerId);
    }
    sql += " ORDER BY updated_at DESC LIMIT ?";
    args.push(limit);
    return this.db.prepare(sql).all(...args).map((r) => this.#mapTask(r));
  }

  #mapTask(r) {
    return {
      id: r.id,
      roomId: r.room_id,
      title: r.title,
      source: r.source,
      externalTaskId: r.external_task_id,
      contextId: r.context_id,
      callerId: r.caller_id,
      state: r.state,
      baseOid: r.base_oid,
      specVersion: r.spec_version,
      mergeIntent: safeJsonParse(r.merge_intent_json, null),
      createdAt: r.created_at,
      updatedAt: r.updated_at,
    };
  }

  updateTask(taskId, patch, eventType = "task.updated", eventPayload = null) {
    const now = Date.now();
    return this.transaction(() => {
      const cur = this.getTask(taskId);
      if (!cur) return null;
      const nextState = patch.state ?? cur.state;
      const nextSpec = patch.specVersion ?? cur.specVersion;
      const nextBase = patch.baseOid !== undefined ? patch.baseOid : cur.baseOid;
      const nextMerge = patch.mergeIntent !== undefined ? JSON.stringify(patch.mergeIntent) : cur.mergeIntent ? JSON.stringify(cur.mergeIntent) : null;
      this.db
        .prepare("UPDATE tasks SET state = ?, spec_version = ?, base_oid = ?, merge_intent_json = ?, updated_at = ? WHERE id = ?")
        .run(nextState, nextSpec, nextBase, nextMerge, now, taskId);
      this.db.prepare("UPDATE rooms SET updated_at = ? WHERE id = ?").run(now, cur.roomId);
      const updated = this.getTask(taskId);
      const ev = this.appendEvent({
        roomId: cur.roomId,
        taskId,
        type: eventType,
        payload: eventPayload ?? updated,
      });
      return { task: updated, event: ev };
    });
  }

  createRun({
    id = genId("run"),
    taskId,
    roomId,
    participantId,
    acpSessionId = null,
    generation = 1,
    executorType = "daemon",
    executorLease = null,
    worktreePath = null,
    status = "running",
  }) {
    const now = Date.now();
    return this.transaction(() => {
      this.db
        .prepare(
          `INSERT INTO runs (id, task_id, room_id, participant_id, acp_session_id, generation, executor_type, executor_lease, worktree_path, status, started_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
        )
        .run(id, taskId, roomId, participantId, acpSessionId, generation, executorType, executorLease, worktreePath, status, now);
      const run = this.getRun(id);
      const ev = this.appendEvent({ roomId, taskId, type: "run.started", payload: run });
      return { run, event: ev };
    });
  }

  getRun(runId) {
    const r = this.db.prepare("SELECT * FROM runs WHERE id = ?").get(runId);
    return r ? this.#mapRun(r) : null;
  }

  listRuns({ roomId = null, taskId = null } = {}) {
    let sql = "SELECT * FROM runs WHERE 1=1";
    const args = [];
    if (roomId) {
      sql += " AND room_id = ?";
      args.push(roomId);
    }
    if (taskId) {
      sql += " AND task_id = ?";
      args.push(taskId);
    }
    sql += " ORDER BY started_at ASC";
    return this.db.prepare(sql).all(...args).map((r) => this.#mapRun(r));
  }

  #mapRun(r) {
    return {
      id: r.id,
      taskId: r.task_id,
      roomId: r.room_id,
      participantId: r.participant_id,
      acpSessionId: r.acp_session_id,
      generation: r.generation,
      executorType: r.executor_type,
      executorLease: r.executor_lease,
      worktreePath: r.worktree_path,
      candidateOid: r.candidate_oid,
      status: r.status,
      startedAt: r.started_at,
      endedAt: r.ended_at,
    };
  }

  updateRun(runId, patch, eventType = "run.updated") {
    const now = Date.now();
    return this.transaction(() => {
      const cur = this.getRun(runId);
      if (!cur) return null;
      const nextStatus = patch.status ?? cur.status;
      const nextSession = patch.acpSessionId !== undefined ? patch.acpSessionId : cur.acpSessionId;
      const nextWt = patch.worktreePath !== undefined ? patch.worktreePath : cur.worktreePath;
      const nextCand = patch.candidateOid !== undefined ? patch.candidateOid : cur.candidateOid;
      const endedAt =
        patch.endedAt !== undefined
          ? patch.endedAt
          : ["completed", "cancelled", "failed", "interrupted_pending_reconcile"].includes(nextStatus)
            ? cur.endedAt ?? now
            : cur.endedAt;
      this.db
        .prepare("UPDATE runs SET status = ?, acp_session_id = ?, worktree_path = ?, candidate_oid = ?, ended_at = ? WHERE id = ?")
        .run(nextStatus, nextSession, nextWt, nextCand, endedAt, runId);
      const updated = this.getRun(runId);
      const ev = this.appendEvent({ roomId: cur.roomId, taskId: cur.taskId, type: eventType, payload: updated });
      return { run: updated, event: ev };
    });
  }

  /**
   * 守护进程启动时核对孤立的 running 态记录：
   * daemon 自有 run 标记为 interrupted_pending_reconcile，保留 IDE bridge 租约供重连核对
   */
  reconcileOnStartup() {
    return this.transaction(() => {
      const stale = this.db
        .prepare("SELECT * FROM runs WHERE status = 'running' AND executor_type = 'daemon'")
        .all();
      const updated = [];
      for (const r of stale) {
        const res = this.updateRun(r.id, { status: "interrupted_pending_reconcile" }, "run.interrupted");
        if (res) updated.push(res.run);
      }
      return updated;
    });
  }

  // ==================== Messages ====================

  addMessage({ id = genId("msg"), roomId, taskId = null, runId = null, senderId, senderName, senderKind, content, meta = {} }) {
    const now = Date.now();
    return this.transaction(() => {
      this.db
        .prepare(
          `INSERT INTO messages (id, room_id, task_id, run_id, sender_id, sender_name, sender_kind, content, meta_json, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
        )
        .run(id, roomId, taskId, runId, senderId, senderName, senderKind, content, JSON.stringify(meta), now);
      this.db.prepare("UPDATE rooms SET updated_at = ? WHERE id = ?").run(now, roomId);
      const msg = {
        id,
        roomId,
        taskId,
        runId,
        senderId,
        senderName,
        senderKind,
        content,
        meta,
        createdAt: now,
      };
      const ev = this.appendEvent({ roomId, taskId, type: "message.created", payload: msg });
      return { message: msg, event: ev };
    });
  }

  listMessages(roomId, limit = 200) {
    return this.db
      .prepare("SELECT * FROM messages WHERE room_id = ? ORDER BY created_at ASC LIMIT ?")
      .all(roomId, limit)
      .map((r) => ({
        id: r.id,
        roomId: r.room_id,
        taskId: r.task_id,
        runId: r.run_id,
        senderId: r.sender_id,
        senderName: r.sender_name,
        senderKind: r.sender_kind,
        content: r.content,
        meta: safeJsonParse(r.meta_json, {}),
        createdAt: r.created_at,
      }));
  }

  // ==================== Artifacts (原子落盘 + SHA-256 校验) ====================

  #safeArtifactDir(roomId) {
    if (!SAFE_SEGMENT_RE.test(roomId)) {
      throw new Error(`非法 roomId: ${roomId}`);
    }
    const dir = path.join(this.realArtifactsDir, roomId);
    mkdirSync(dir, { recursive: true });
    const real = realpathSync(dir);
    if (!real.startsWith(this.realArtifactsDir + path.sep)) {
      throw new Error("制品目录越界");
    }
    return real;
  }

  createArtifact({
    id = genId("art"),
    roomId,
    taskId = null,
    runId = null,
    name,
    kind = "text",
    sourceSpecVersion = 1,
    baseOid = null,
    candidateOid = null,
    content,
    summary = "",
  }) {
    const cleanName = path.basename(String(name || "artifact.txt")).replace(/[^A-Za-z0-9._-]/g, "_");
    const roomArtDir = this.#safeArtifactDir(roomId);
    const buf = Buffer.isBuffer(content) ? content : Buffer.from(String(content ?? ""), "utf8");
    const sha256 = crypto.createHash("sha256").update(buf).digest("hex");

    // 同一房间同名制品版本号递增
    const prev = this.db
      .prepare("SELECT COALESCE(MAX(version), 0) AS v FROM artifacts WHERE room_id = ? AND name = ?")
      .get(roomId, cleanName);
    const version = Number(prev?.v ?? 0) + 1;

    const ext = path.extname(cleanName) || ".txt";
    const stem = path.basename(cleanName, ext);
    const finalName = `${stem}_v${version}_${id}${ext}`;
    const tmpPath = path.join(roomArtDir, `.tmp-${crypto.randomBytes(6).toString("hex")}`);
    const finalPath = path.join(roomArtDir, finalName);

    // 先写同卷临时文件并校验哈希，再原子重命名
    writeFileSync(tmpPath, buf);
    const verifyHash = crypto.createHash("sha256").update(readFileSync(tmpPath)).digest("hex");
    if (verifyHash !== sha256) {
      try {
        unlinkSync(tmpPath);
      } catch {}
      throw new Error("制品写入哈希校验失败");
    }
    renameSync(tmpPath, finalPath);

    const relPath = path.relative(this.realArtifactsDir, finalPath).replace(/\\/g, "/");
    const now = Date.now();

    return this.transaction(() => {
      this.db
        .prepare(
          `INSERT INTO artifacts (id, room_id, task_id, run_id, name, version, kind, source_spec_version, base_oid, candidate_oid, file_path, sha256, summary, status, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', ?)`
        )
        .run(id, roomId, taskId, runId, cleanName, version, kind, sourceSpecVersion, baseOid, candidateOid, relPath, sha256, summary, now);
      const artifact = this.getArtifact(id);
      const ev = this.appendEvent({ roomId, taskId, type: "artifact.created", payload: artifact });
      return { artifact, event: ev };
    });
  }

  getArtifact(artifactId) {
    const r = this.db.prepare("SELECT * FROM artifacts WHERE id = ?").get(artifactId);
    return r ? this.#mapArtifact(r) : null;
  }

  listArtifacts({ roomId = null, taskId = null } = {}) {
    let sql = "SELECT * FROM artifacts WHERE 1=1";
    const args = [];
    if (roomId) {
      sql += " AND room_id = ?";
      args.push(roomId);
    }
    if (taskId) {
      sql += " AND task_id = ?";
      args.push(taskId);
    }
    sql += " ORDER BY created_at DESC";
    return this.db.prepare(sql).all(...args).map((r) => this.#mapArtifact(r));
  }

  #mapArtifact(r) {
    return {
      id: r.id,
      roomId: r.room_id,
      taskId: r.task_id,
      runId: r.run_id,
      name: r.name,
      version: r.version,
      kind: r.kind,
      sourceSpecVersion: r.source_spec_version,
      baseOid: r.base_oid,
      candidateOid: r.candidate_oid,
      filePath: r.file_path,
      sha256: r.sha256,
      summary: r.summary,
      status: r.status,
      createdAt: r.created_at,
    };
  }

  readArtifactContent(artifactId) {
    const art = this.getArtifact(artifactId);
    if (!art) return null;
    const candidate = path.resolve(this.realArtifactsDir, art.filePath);
    if (!existsSync(candidate)) return null;
    const real = realpathSync(candidate);
    if (!real.startsWith(this.realArtifactsDir + path.sep)) {
      throw new Error("制品读取路径越界");
    }
    return { artifact: art, content: readFileSync(real) };
  }

  /**
   * 规格升版或基线变化时，自动将基于旧版本的评审与候选制品标记为 stale
   */
  markStaleArtifacts({ roomId, taskId, currentSpecVersion, currentBaseOid = null }) {
    return this.transaction(() => {
      const rows = this.db
        .prepare("SELECT id, source_spec_version, base_oid FROM artifacts WHERE room_id = ? AND task_id = ? AND status = 'active' AND kind != 'spec'")
        .all(roomId, taskId);
      const staleIds = [];
      for (const r of rows) {
        const specOld = Number(r.source_spec_version) < Number(currentSpecVersion);
        const baseOld = Boolean(currentBaseOid && r.base_oid && r.base_oid !== currentBaseOid);
        if (specOld || baseOld) {
          this.db.prepare("UPDATE artifacts SET status = 'stale' WHERE id = ?").run(r.id);
          staleIds.push(r.id);
        }
      }
      if (staleIds.length > 0) {
        this.appendEvent({ roomId, taskId, type: "artifacts.marked_stale", payload: { staleIds, currentSpecVersion, currentBaseOid } });
      }
      return staleIds;
    });
  }

  // ==================== Approvals (事务抢占 + 幂等/冲突 409) ====================

  createApproval({ id = genId("apr"), roomId, taskId = null, runId = null, kind, prompt, payload = {}, deadlineAt = null }) {
    const now = Date.now();
    return this.transaction(() => {
      this.db
        .prepare(
          `INSERT INTO approvals (id, room_id, task_id, run_id, kind, prompt, payload_json, status, deadline_at, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)`
        )
        .run(id, roomId, taskId, runId, kind, prompt, JSON.stringify(payload), deadlineAt, now);
      const approval = this.getApproval(id);
      const ev = this.appendEvent({ roomId, taskId, type: "approval.requested", payload: approval });
      return { approval, event: ev };
    });
  }

  getApproval(approvalId) {
    const r = this.db.prepare("SELECT * FROM approvals WHERE id = ?").get(approvalId);
    return r ? this.#mapApproval(r) : null;
  }

  listApprovals({ roomId = null, taskId = null, status = null } = {}) {
    let sql = "SELECT * FROM approvals WHERE 1=1";
    const args = [];
    if (roomId) {
      sql += " AND room_id = ?";
      args.push(roomId);
    }
    if (taskId) {
      sql += " AND task_id = ?";
      args.push(taskId);
    }
    if (status) {
      sql += " AND status = ?";
      args.push(status);
    }
    sql += " ORDER BY created_at ASC";
    return this.db.prepare(sql).all(...args).map((r) => this.#mapApproval(r));
  }

  #mapApproval(r) {
    return {
      id: r.id,
      roomId: r.room_id,
      taskId: r.task_id,
      runId: r.run_id,
      kind: r.kind,
      prompt: r.prompt,
      payload: safeJsonParse(r.payload_json, {}),
      status: r.status,
      decision: safeJsonParse(r.decision_json, null),
      actor: r.actor,
      deadlineAt: r.deadline_at,
      resolvedAt: r.resolved_at,
      createdAt: r.created_at,
    };
  }

  /**
   * 事务抢占审批结算：
   * - 首次结算：更新状态并写入事件，返回 { outcome: 'resolved', approval, event }
   * - 重复同决议：幂等返回原结果 { outcome: 'idempotent', approval }
   * - 冲突决议：返回 { outcome: 'conflict', approval }（供 HTTP 返回 409）
   */
  resolveApproval(approvalId, { status, decision = {}, actor = "human" }) {
    const now = Date.now();
    return this.transaction(() => {
      const cur = this.getApproval(approvalId);
      if (!cur) return { outcome: "not_found" };

      if (cur.status !== "pending") {
        const sameDecision = cur.status === status && JSON.stringify(cur.decision ?? {}) === JSON.stringify(decision ?? {});
        return { outcome: sameDecision ? "idempotent" : "conflict", approval: cur };
      }

      if (cur.deadlineAt && now > cur.deadlineAt && status !== "cancelled" && status !== "expired") {
        this.db
          .prepare("UPDATE approvals SET status = 'expired', resolved_at = ? WHERE id = ? AND status = 'pending'")
          .run(now, approvalId);
        const expired = this.getApproval(approvalId);
        this.appendEvent({ roomId: cur.roomId, taskId: cur.taskId, type: "approval.expired", payload: expired });
        return { outcome: "expired", approval: expired };
      }

      const info = this.db
        .prepare("UPDATE approvals SET status = ?, decision_json = ?, actor = ?, resolved_at = ? WHERE id = ? AND status = 'pending'")
        .run(status, JSON.stringify(decision), actor, now, approvalId);

      if (info.changes === 0) {
        const latest = this.getApproval(approvalId);
        return { outcome: "conflict", approval: latest };
      }

      const resolved = this.getApproval(approvalId);
      const ev = this.appendEvent({ roomId: cur.roomId, taskId: cur.taskId, type: "approval.resolved", payload: resolved });
      return { outcome: "resolved", approval: resolved, event: ev };
    });
  }

  /**
   * 取消指定 Run 关联的全部 pending 审批（在 interrupt/cancel 时调用）
   */
  cancelPendingApprovalsForRun(runId) {
    return this.transaction(() => {
      const pending = this.db.prepare("SELECT id FROM approvals WHERE run_id = ? AND status = 'pending'").all(runId);
      const cancelled = [];
      for (const row of pending) {
        const res = this.resolveApproval(row.id, { status: "cancelled", decision: { reason: "run_cancelled" }, actor: "system" });
        if (res.outcome === "resolved") cancelled.push(res.approval);
      }
      return cancelled;
    });
  }

  // ==================== Idempotency Keys (M2 A2A messageId 去重) ====================

  getIdempotency(scope, key) {
    const r = this.db.prepare("SELECT response_json FROM idempotency_keys WHERE scope = ? AND key = ?").get(scope, key);
    return r ? safeJsonParse(r.response_json, null) : null;
  }

  saveIdempotency(scope, key, response) {
    this.db
      .prepare("INSERT OR REPLACE INTO idempotency_keys (scope, key, response_json, created_at) VALUES (?, ?, ?, ?)")
      .run(scope, key, JSON.stringify(response), Date.now());
  }

  // ==================== 一致性快照（与 SSE 高水位游标同步） ====================

  getRoomSnapshot(roomId) {
    return this.transaction(() => {
      const room = this.getRoom(roomId);
      if (!room) return null;
      return {
        room,
        latestSeq: this.getLatestSeq(roomId),
        participants: this.listParticipants(roomId),
        tasks: this.listTasks({ roomId, limit: 20 }),
        runs: this.listRuns({ roomId }),
        messages: this.listMessages(roomId, 200),
        artifacts: this.listArtifacts({ roomId }),
        approvals: this.listApprovals({ roomId }),
      };
    });
  }
}
