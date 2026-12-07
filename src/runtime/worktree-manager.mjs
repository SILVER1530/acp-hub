/**
 * acp-hub v2 M3 Git Worktree 并行执行与安全合并管理器：
 * - 全部 Git 操作通过 execFile("git", argv, { windowsHide: true }) 执行，零 Shell 注入
 * - 从同一完整 baseOid 创建 detached worktree，互不踩踏
 * - 捕获所有变更生成不可变 candidateOid 与原始字节 .patch（兼容 CRLF、二进制、含空格路径）
 * - 合并前校验规格新鲜度、落盘合并意图，按「未 checkout 集成 ref 走原子 update-ref CAS / 已 checkout 分支走干净工作树 + --ff-only」防竞态合并
 */
import { execFile } from "node:child_process";
import { existsSync, mkdirSync } from "node:fs";
import path from "node:path";

function execGit(cwd, args, { encoding = "utf8", maxBuffer = 20 * 1024 * 1024 } = {}) {
  return new Promise((resolve, reject) => {
    execFile("git", args, { cwd, windowsHide: true, encoding, maxBuffer }, (err, stdout, stderr) => {
      if (err) {
        const errText = Buffer.isBuffer(stderr) ? stderr.toString("utf8") : String(stderr || err.message);
        reject(new Error(`git ${args[0]} 失败: ${errText.trim()}`));
        return;
      }
      resolve(stdout);
    });
  });
}

export class WorktreeManager {
  constructor({ dataDir, store, runtime }) {
    this.worktreesRoot = path.join(path.resolve(dataDir), "worktrees");
    mkdirSync(this.worktreesRoot, { recursive: true });
    this.store = store;
    this.runtime = runtime;
    // 按仓库路径串行化合并操作，防止并发合并竞态
    this.mergeLocks = new Map();
  }

  async #withRepoLock(repoDir, fn) {
    const key = path.resolve(repoDir).toLowerCase();
    const prev = this.mergeLocks.get(key) || Promise.resolve();
    let release;
    const next = new Promise((r) => {
      release = r;
    });
    this.mergeLocks.set(key, prev.then(() => next));
    await prev;
    try {
      return await fn();
    } finally {
      release();
    }
  }

  async resolveRepoRoot(cwd) {
    const out = await execGit(cwd, ["rev-parse", "--show-toplevel"]);
    return path.resolve(out.trim());
  }

  async getHeadOid(repoDir) {
    const out = await execGit(repoDir, ["rev-parse", "HEAD"]);
    return out.trim();
  }

  async getCurrentBranch(repoDir) {
    const out = await execGit(repoDir, ["symbolic-ref", "--short", "HEAD"]).catch(() => "");
    return out.trim() || null;
  }

  async isWorkingTreeClean(repoDir) {
    const out = await execGit(repoDir, ["status", "--porcelain"]);
    return out.trim().length === 0;
  }

  /**
   * 为指定 Run 从完整 baseOid 创建独立 detached worktree
   */
  async createDetachedWorktree({ repoDir, roomId, runId, baseOid = null }) {
    const root = await this.resolveRepoRoot(repoDir);
    const oid = baseOid || (await this.getHeadOid(root));
    const roomDir = path.join(this.worktreesRoot, roomId);
    mkdirSync(roomDir, { recursive: true });
    const wtPath = path.join(roomDir, runId);

    await execGit(root, ["worktree", "add", "--detach", wtPath, oid]);
    return { repoRoot: root, baseOid: oid, worktreePath: wtPath };
  }

  /**
   * 在独立 Worktree 内将变更固化为不可变 candidateOid，并捕获原始字节 .patch 存入制品库
   */
  async captureCandidateCommitAndPatch({ worktreePath, baseOid, roomId, taskId, runId, specVersion = 1, agentName = "agent" }) {
    const status = (await execGit(worktreePath, ["status", "--porcelain"])).trim();
    if (!status) {
      return { hasChanges: false, candidateOid: baseOid, artifact: null };
    }

    await execGit(worktreePath, ["add", "-A"]);
    await execGit(worktreePath, [
      "-c",
      "user.name=acp-hub",
      "-c",
      "user.email=acp-hub@local",
      "commit",
      "-m",
      `acp-hub candidate (${agentName} / ${runId})`,
      "--no-verify",
    ]);

    const candidateOid = (await execGit(worktreePath, ["rev-parse", "HEAD"])).trim();
    const patchBuf = await execGit(worktreePath, ["diff", "--binary", baseOid, candidateOid], { encoding: "buffer" });

    const { artifact, event } = this.store.createArtifact({
      roomId,
      taskId,
      runId,
      name: `diff-${agentName}.patch`,
      kind: "patch",
      sourceSpecVersion: specVersion,
      baseOid,
      candidateOid,
      content: patchBuf,
      summary: `${agentName} 候选补丁 (${candidateOid.slice(0, 7)})`,
    });
    this.runtime.emitEvent(event);

    const upd = this.store.updateRun(runId, { candidateOid }, "run.candidate_captured");
    if (upd) this.runtime.emitEvent(upd.event);

    return { hasChanges: true, candidateOid, artifact };
  }

  /**
   * 启动双 Worktree 并行尝试（例如 Codex ∥ Antigravity），完成后自动捕获候选补丁
   */
  async launchParallelAttempts({ roomId, prompt, agents = ["codex", "agy"], targetBranch = null }) {
    const room = this.store.getRoom(roomId);
    if (!room) throw new Error(`房间不存在: ${roomId}`);

    const repoRoot = await this.resolveRepoRoot(room.cwd);
    const baseOid = await this.getHeadOid(repoRoot);
    const branch = targetBranch || (await this.getCurrentBranch(repoRoot));

    const { task, event: taskEv } = this.store.createTask({
      roomId,
      title: prompt.slice(0, 80),
      source: "web",
      state: "working",
      baseOid,
      specVersion: 1,
    });
    this.runtime.emitEvent(taskEv);

    const { event: msgEv } = this.store.addMessage({
      roomId,
      taskId: task.id,
      senderId: "human",
      senderName: "你",
      senderKind: "human",
      content: `[双 Worktree 并行 · 基线 ${baseOid.slice(0, 7)}] ${prompt}`,
      meta: { parallel: true, agents, baseOid, targetBranch: branch },
    });
    this.runtime.emitEvent(msgEv);

    const participants = this.store.listParticipants(roomId);
    const runs = [];

    for (const agentId of agents) {
      const p = participants.find((x) => x.id === agentId);
      if (!p) continue;
      const tempRunId = `wt_${agentId}_${Date.now().toString(36)}`;
      const { worktreePath } = await this.createDetachedWorktree({
        repoDir: repoRoot,
        roomId,
        runId: tempRunId,
        baseOid,
      });

      const run = await this.runtime.enqueueParticipantWork({
        roomId,
        taskId: task.id,
        participant: p,
        prompt: `${prompt}\n\n[Worktree Isolation] You are working in an isolated git worktree at ${worktreePath} based on ${baseOid}. Make focused changes and verify with tests.`,
        policy: "write",
        mode: "queue",
        worktreePath,
        followUpReviewer: null,
      });
      runs.push({ run, worktreePath });
    }

    return { task, baseOid, targetBranch: branch, runs };
  }

  /**
   * 合并指定 Run 的不可变候选提交：
   * - mode === "integration_ref": 使用 git update-ref <fullRef> <candidateOid> <expectedOld> 原子 CAS
   * - mode === "auto": 对已 checkout 分支校验干净工作树 + 基线一致 + git merge --ff-only <candidateOid>
   */
  async mergeRunCandidate({ runId, targetBranch = null, mode = "auto", expectedSpecVersion = null }) {
    const run = this.store.getRun(runId);
    if (!run) return { ok: false, error: "Run 不存在" };
    if (!run.candidateOid) return { ok: false, error: "该 Run 尚未生成候选提交 (candidateOid)" };

    const task = this.store.getTask(run.taskId);
    const room = this.store.getRoom(run.roomId);
    if (!task || !room) return { ok: false, error: "关联的 Task 或 Room 不存在" };

    // 合并前复核规格新鲜度
    const artifacts = this.store.listArtifacts({ taskId: task.id }).filter((a) => a.runId === runId && a.kind === "patch");
    if (artifacts.some((a) => a.status === "stale")) {
      return { ok: false, error: "该候选补丁基于已过期的规格或基线（stale），已阻断合并，请基于最新规格重新生成。" };
    }
    if (expectedSpecVersion !== null && Number(expectedSpecVersion) !== Number(task.specVersion)) {
      return { ok: false, error: `规格版本已变更为 v${task.specVersion}，请刷新确认后再合并。` };
    }

    const repoRoot = await this.resolveRepoRoot(room.cwd);

    return await this.#withRepoLock(repoRoot, async () => {
      const baseOid = task.baseOid;
      const candidateOid = run.candidateOid;

      // 校验候选提交确实是 baseOid 的后代
      if (baseOid) {
        try {
          await execGit(repoRoot, ["merge-base", "--is-ancestor", baseOid, candidateOid]);
        } catch {
          return { ok: false, error: `候选提交 ${candidateOid.slice(0, 7)} 不是基线 ${baseOid.slice(0, 7)} 的有效后代` };
        }
      }

      // 在 SQLite 先落盘合并意图，确保异常崩溃后可按实际 Git ref 对账
      const intent = {
        runId,
        candidateOid,
        baseOid,
        mode,
        targetBranch: targetBranch || (await this.getCurrentBranch(repoRoot)),
        recordedAt: Date.now(),
      };
      this.store.updateTask(task.id, { mergeIntent: intent }, "task.merge_intent_recorded");

      if (mode === "integration_ref") {
        const fullRef = `refs/acp-hub/integrated/${room.id}`;
        const existingRef = (await execGit(repoRoot, ["rev-parse", "--verify", fullRef]).catch(() => "")).trim();
        const expectedOld = existingRef || "0000000000000000000000000000000000000000";
        await execGit(repoRoot, ["update-ref", fullRef, candidateOid, expectedOld]);
        const upd = this.store.updateTask(task.id, { state: "completed", mergeIntent: { ...intent, merged: true, ref: fullRef } }, "task.status_changed");
        if (upd) this.runtime.emitEvent(upd.event);
        return { ok: true, mode, ref: fullRef, candidateOid, message: `已原子更新集成引用 ${fullRef} → ${candidateOid.slice(0, 7)}` };
      }

      // 已 checkout 用户分支的安全 --ff-only 合并路径
      const clean = await this.isWorkingTreeClean(repoRoot);
      if (!clean) {
        return { ok: false, error: "主工作树存在未提交改动，已阻断盲合并并保留候选提交 " + candidateOid.slice(0, 7) };
      }
      const currentHead = await this.getHeadOid(repoRoot);
      if (baseOid && currentHead !== baseOid) {
        return {
          ok: false,
          error: `目标分支已前移（当前 ${currentHead.slice(0, 7)} ≠ 审批基线 ${baseOid.slice(0, 7)}），已阻断盲合并，请重新验证`,
        };
      }

      await execGit(repoRoot, ["merge", "--ff-only", candidateOid]);

      const upd = this.store.updateTask(
        task.id,
        { state: "completed", mergeIntent: { ...intent, merged: true } },
        "task.status_changed"
      );
      if (upd) this.runtime.emitEvent(upd.event);

      // 安全清理已合并的 Worktree
      if (run.worktreePath) {
        await this.removeWorktreeSafely({ repoDir: repoRoot, worktreePath: run.worktreePath });
      }

      return {
        ok: true,
        mode: "ff-only",
        candidateOid,
        message: `基线 ${baseOid?.slice(0, 7) || ""} 校验通过，已快进合并 ${candidateOid.slice(0, 7)} 并清理 Worktree`,
      };
    });
  }

  /**
   * 仅对登记路径执行 git worktree remove（绝不执行全库激进 prune）
   */
  async removeWorktreeSafely({ repoDir, worktreePath }) {
    if (!worktreePath || !existsSync(worktreePath)) return { removed: true };
    try {
      await execGit(repoDir, ["worktree", "remove", "--force", worktreePath]);
      return { removed: true };
    } catch (err) {
      // Windows 句柄锁冲突时保留记录供后续重试，不崩溃
      return { removed: false, error: err.message };
    }
  }
}
