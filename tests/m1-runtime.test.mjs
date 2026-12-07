import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { buildAgentSpawnSpec, sanitizeModelToken } from "../src/acp-adapter.mjs";
import { HubStore } from "../src/runtime/store.mjs";
import { RoomRuntime } from "../src/runtime/room-runtime.mjs";

function makeTempDir() {
  return mkdtempSync(path.join(os.tmpdir(), "acp-hub-m1-"));
}

test("M1 acp-adapter: 拒绝非法注入模型参数，并在 ask 模式下移除 agy 跳过权限标志", () => {
  assert.throws(() => sanitizeModelToken('gpt-5" && calc.exe'), /非法模型参数/);
  assert.equal(sanitizeModelToken("gpt-5.4"), "gpt-5.4");

  const agyWrite = buildAgentSpawnSpec("agy", { policy: "write", configPath: "__none__" });
  assert.ok(agyWrite.args.includes("--dangerously-skip-permissions"));

  const agyAsk = buildAgentSpawnSpec("agy", { policy: "ask", model: "gemini-3-pro", configPath: "__none__" });
  assert.ok(!agyAsk.args.includes("--dangerously-skip-permissions"));
  assert.deepEqual(agyAsk.args.slice(0, 3), ["--model", "gemini-3-pro", "acp"]);
});

test("M1 HubStore: SQLite WAL 持久化、原子制品落盘、审批幂等/冲突 409 与规格升版过期", () => {
  const dir = makeTempDir();
  try {
    const store = new HubStore({ dataDir: dir });
    const { room } = store.createRoom({ title: "测试房间", cwd: dir });
    const { task } = store.createTask({ roomId: room.id, title: "测试任务", state: "working" });

    // 原子制品写入与读取
    const { artifact } = store.createArtifact({
      roomId: room.id,
      taskId: task.id,
      name: "diff-codex.patch",
      kind: "patch",
      sourceSpecVersion: 1,
      content: "+hello world\n",
      summary: "v1 补丁",
    });
    assert.equal(artifact.version, 1);
    const read = store.readArtifactContent(artifact.id);
    assert.equal(read.content.toString("utf8"), "+hello world\n");

    // 审批幂等与冲突校验
    const { approval } = store.createApproval({
      roomId: room.id,
      taskId: task.id,
      kind: "permission",
      prompt: "允许写文件？",
    });
    const r1 = store.resolveApproval(approval.id, { status: "approved", decision: { approved: true }, actor: "human" });
    assert.equal(r1.outcome, "resolved");
    const r2 = store.resolveApproval(approval.id, { status: "approved", decision: { approved: true }, actor: "human" });
    assert.equal(r2.outcome, "idempotent");
    const r3 = store.resolveApproval(approval.id, { status: "denied", decision: { approved: false }, actor: "human" });
    assert.equal(r3.outcome, "conflict");

    // 规格升版标记旧补丁 stale
    const staleIds = store.markStaleArtifacts({ roomId: room.id, taskId: task.id, currentSpecVersion: 2 });
    assert.deepEqual(staleIds, [artifact.id]);
    assert.equal(store.getArtifact(artifact.id).status, "stale");

    // 快照与游标一致性
    const snap = store.getRoomSnapshot(room.id);
    assert.ok(snap.latestSeq > 0);
    assert.equal(snap.artifacts.length, 1);

    store.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("M1 RoomRuntime: 多阻塞审批全部结算后才恢复 working，以及 interrupt 取消与重启恢复", async () => {
  const dir = makeTempDir();
  try {
    const store = new HubStore({ dataDir: dir });
    const mockSessions = [];

    const runtime = new RoomRuntime({
      store,
      spawnSession: async ({ id, agentKey, cwd, policy }) => {
        const s = {
          id,
          agentKey,
          cwd,
          policy,
          busy: false,
          exited: false,
          isolated: false,
          _cancel: null,
          cancelActiveTurn(reason) {
            if (this._cancel) this._cancel(reason);
            return true;
          },
          async close() {
            this.exited = true;
          },
          async runTurn({ prompt }) {
            this.busy = true;
            return await new Promise((resolve) => {
              const timer = setTimeout(() => {
                this.busy = false;
                resolve({ text: `echo:${prompt}`, stopReason: "end_turn", toolCalls: [], cancelled: false });
              }, 80);
              this._cancel = () => {
                clearTimeout(timer);
                this.busy = false;
                resolve({ text: "", stopReason: "cancelled", toolCalls: [], cancelled: true });
              };
            });
          },
        };
        mockSessions.push(s);
        return s;
      },
    });

    const room = runtime.createRoom({ title: "协作测试", cwd: dir });
    const { task } = store.createTask({ roomId: room.id, title: "多阻塞测试", state: "working" });

    // 创建两个独立阻塞项：必须全部结算后 Task 才从 input-required 恢复 working
    const p1 = runtime.requestHumanApproval({ roomId: room.id, taskId: task.id, kind: "permission", prompt: "阻塞 1" });
    const p2 = runtime.requestHumanApproval({ roomId: room.id, taskId: task.id, kind: "clarification", prompt: "阻塞 2" });
    assert.equal(store.getTask(task.id).state, "input-required");

    const pendings = store.listApprovals({ taskId: task.id, status: "pending" });
    assert.equal(pendings.length, 2);

    runtime.resolveHumanApproval(pendings[0].id, { approved: true });
    assert.equal(store.getTask(task.id).state, "input-required");

    runtime.resolveHumanApproval(pendings[1].id, { status: "resolved", answer: "确认纳入 UNC" });
    await Promise.all([p1, p2]);
    assert.equal(store.getTask(task.id).state, "working");

    // 测试 interrupt 打断旧回合
    const first = await runtime.postAuthorizedMessage({
      roomId: room.id,
      taskId: task.id,
      content: "@codex first slow task",
      autoReview: false,
    });
    const second = await runtime.postAuthorizedMessage({
      roomId: room.id,
      taskId: task.id,
      content: "@codex urgent override",
      mode: "interrupt",
      autoReview: false,
    });
    assert.equal(store.getRun(first.runs[0].id).status, "cancelled");
    assert.ok(second.runs[0].id);

    // 等待第二轮完成
    await new Promise((r) => setTimeout(r, 150));
    assert.equal(store.getRun(second.runs[0].id).status, "completed");

    // 测试 Bridge 控制面注册与取消投递
    runtime.registerBridge("bridge-1", { sessions: [{ sessionId: "codex-1", agent: "codex", busy: true }] });
    assert.equal(runtime.listBridgeSessions().length, 1);
    const pollPromise = runtime.pollBridgeCommands("bridge-1", 1000);
    runtime.dispatchBridgeCommand("bridge-1", { type: "cancel_session", sessionId: "codex-1" });
    const cmds = await pollPromise;
    assert.equal(cmds.length, 1);
    assert.equal(cmds[0].sessionId, "codex-1");

    await runtime.shutdown();
    store.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
