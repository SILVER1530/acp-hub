import test from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { HubStore } from "../src/runtime/store.mjs";
import { RoomRuntime } from "../src/runtime/room-runtime.mjs";
import { WorktreeManager } from "../src/runtime/worktree-manager.mjs";

function git(cwd, args) {
  return execFileSync("git", args, { cwd, windowsHide: true, encoding: "utf8" }).trim();
}

test("M3 WorktreeManager: 双隔离并行、含空格/CRLF 补丁捕获、脏工作树与基线前移阻断、--ff-only 与 CAS 安全合并", async () => {
  const root = mkdtempSync(path.join(os.tmpdir(), "acp-hub-m3-"));
  const repoDir = path.join(root, "repo");
  const dataDir = path.join(root, "data");

  let store;
  let runtime;

  try {
    // 1. 初始化临时 Git 仓库
    execFileSync("git", ["init", repoDir], { windowsHide: true });
    git(repoDir, ["config", "user.name", "tester"]);
    git(repoDir, ["config", "user.email", "tester@local"]);
    writeFileSync(path.join(repoDir, "app.txt"), "line1\r\n", "utf8");
    git(repoDir, ["add", "."]);
    git(repoDir, ["commit", "-m", "initial"]);
    const baseOid = git(repoDir, ["rev-parse", "HEAD"]);

    store = new HubStore({ dataDir });
    runtime = new RoomRuntime({ store });
    const wtMgr = new WorktreeManager({ dataDir, store, runtime });

    const room = runtime.createRoom({ title: "Worktree 测试", cwd: repoDir });
    const { task } = store.createTask({ roomId: room.id, title: "并行补丁", state: "working", baseOid, specVersion: 1 });

    // 2. 创建两个同 baseOid 的 detached worktree
    const { run: run1 } = store.createRun({ taskId: task.id, roomId: room.id, participantId: "codex", status: "running" });
    const { run: run2 } = store.createRun({ taskId: task.id, roomId: room.id, participantId: "agy", status: "running" });

    const wt1 = await wtMgr.createDetachedWorktree({ repoDir, roomId: room.id, runId: run1.id, baseOid });
    const wt2 = await wtMgr.createDetachedWorktree({ repoDir, roomId: room.id, runId: run2.id, baseOid });
    store.updateRun(run1.id, { worktreePath: wt1.worktreePath });
    store.updateRun(run2.id, { worktreePath: wt2.worktreePath });

    // 两个 Worktree 写入含空格路径 + CRLF 的不同实现
    writeFileSync(path.join(wt1.worktreePath, "path fix.txt"), "codex fix\r\n", "utf8");
    writeFileSync(path.join(wt2.worktreePath, "agy fix.txt"), "agy fix\r\n", "utf8");

    const cap1 = await wtMgr.captureCandidateCommitAndPatch({
      worktreePath: wt1.worktreePath,
      baseOid,
      roomId: room.id,
      taskId: task.id,
      runId: run1.id,
      specVersion: 1,
      agentName: "codex",
    });
    const cap2 = await wtMgr.captureCandidateCommitAndPatch({
      worktreePath: wt2.worktreePath,
      baseOid,
      roomId: room.id,
      taskId: task.id,
      runId: run2.id,
      specVersion: 1,
      agentName: "agy",
    });

    assert.ok(cap1.hasChanges && cap1.candidateOid !== baseOid);
    assert.ok(cap2.hasChanges && cap2.candidateOid !== baseOid);
    const patchBytes = store.readArtifactContent(cap1.artifact.id).content;
    assert.ok(patchBytes.includes(Buffer.from("path fix.txt")));

    // 3. 验证 integration_ref 原子 CAS 合并成功
    const casRes = await wtMgr.mergeRunCandidate({ runId: run2.id, mode: "integration_ref" });
    assert.equal(casRes.ok, true);
    assert.equal(git(repoDir, ["rev-parse", casRes.ref]), cap2.candidateOid);

    // 4. 验证主工作树脏时阻断 --ff-only 合并
    writeFileSync(path.join(repoDir, "dirty.tmp"), "uncommitted", "utf8");
    const dirtyRes = await wtMgr.mergeRunCandidate({ runId: run1.id, mode: "auto" });
    assert.equal(dirtyRes.ok, false);
    assert.match(dirtyRes.error, /未提交改动/);
    rmSync(path.join(repoDir, "dirty.tmp"));

    // 5. 验证干净工作树 + 基线一致时 --ff-only 合并成功并清理 Worktree
    const okRes = await wtMgr.mergeRunCandidate({ runId: run1.id, mode: "auto" });
    assert.equal(okRes.ok, true);
    assert.equal(git(repoDir, ["rev-parse", "HEAD"]), cap1.candidateOid);
    assert.equal(readFileSync(path.join(repoDir, "path fix.txt"), "utf8"), "codex fix\r\n");

    // 6. 验证主分支前移后，run2 尝试 --ff-only 被基线校验阻断
    const movedRes = await wtMgr.mergeRunCandidate({ runId: run2.id, mode: "auto" });
    assert.equal(movedRes.ok, false);
    assert.match(movedRes.error, /目标分支已前移/);

    // 清理剩余 worktree
    await wtMgr.removeWorktreeSafely({ repoDir, worktreePath: wt2.worktreePath });
  } finally {
    if (runtime) await runtime.shutdown();
    if (store) store.close();
    rmSync(root, { recursive: true, force: true });
  }
});
