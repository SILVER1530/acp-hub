import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { HubStore } from "../src/runtime/store.mjs";
import { HubAuth } from "../src/runtime/auth.mjs";
import { RoomRuntime } from "../src/runtime/room-runtime.mjs";
import { createV2HttpHandler } from "../src/runtime/http-v2.mjs";
import { A2AServer } from "../src/a2a/server.mjs";
import { A2AClient, assertSafeOutboundUrl } from "../src/a2a/client.mjs";

function makeTempDir() {
  return mkdtempSync(path.join(os.tmpdir(), "acp-hub-m2-"));
}

test("M2 A2A 1.0: Agent Card、SendMessage 去重、Streaming/SubscribeToTask 与 SSRF 阻断", async () => {
  const dir = makeTempDir();
  let server;
  let store;
  let runtime;

  try {
    // 1. SSRF 阻断验证
    await assert.rejects(() => assertSafeOutboundUrl("http://127.0.0.1:4318/.well-known/agent-card.json"), /SSRF/);
    await assert.rejects(() => assertSafeOutboundUrl("http://192.168.1.10/a2a"), /SSRF/);
    await assert.rejects(() => assertSafeOutboundUrl("http://localhost:8080/a2a"), /SSRF/);
    await assert.doesNotReject(() => assertSafeOutboundUrl("http://127.0.0.1:4318/.well-known/agent-card.json", { allowPrivate: true }));

    // 2. 启动本地 Hub HTTP 测试服务
    store = new HubStore({ dataDir: dir });
    const auth = new HubAuth({ dataDir: dir });
    runtime = new RoomRuntime({
      store,
      spawnSession: async ({ id, agentKey, cwd, policy }) => ({
        id,
        agentKey,
        cwd,
        policy,
        busy: false,
        exited: false,
        isolated: false,
        cancelActiveTurn: () => true,
        close: async () => {},
        runTurn: async ({ prompt }) => {
          await new Promise((r) => setTimeout(r, 40));
          return { text: `handled:${prompt}`, stopReason: "end_turn", toolCalls: [], cancelled: false };
        },
      }),
    });

    const a2aClient = new A2AClient({ store, runtime });
    runtime.invokeRemoteA2A = (opts) => a2aClient.invokeRemoteParticipant(opts);

    let baseUrl = "";
    const a2aServer = new A2AServer({ runtime, store, baseUrl: "http://127.0.0.1" });
    const handler = createV2HttpHandler({ runtime, store, auth, a2aServer, a2aClient });

    server = http.createServer(async (req, res) => {
      const url = new URL(req.url || "/", baseUrl);
      const handled = await handler(req, res, url);
      if (!handled) {
        res.writeHead(404);
        res.end("Not Found");
      }
    });

    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = server.address().port;
    baseUrl = `http://127.0.0.1:${port}`;
    a2aServer.baseUrl = baseUrl;

    // 3. 验证标准发现路径 /.well-known/agent-card.json
    const cardRes = await fetch(`${baseUrl}/.well-known/agent-card.json`);
    assert.equal(cardRes.status, 200);
    assert.equal(cardRes.headers.get("a2a-version"), "1.0");
    const card = await cardRes.json();
    assert.equal(card.protocolVersion, "1.0");
    assert.equal(card.supportedInterfaces[0].protocolBinding, "JSONRPC");
    assert.ok(card.skills.some((s) => s.id === "dual-agent-engineering-delivery"));

    // 4. 验证 SendMessage + messageId 去重 + GetTask + ListTasks
    const rpcReq = {
      jsonrpc: "2.0",
      id: "req-1",
      method: "SendMessage",
      params: {
        message: {
          messageId: "dedup-msg-1",
          role: "ROLE_USER",
          parts: [{ text: "请检查 Windows 路径规范化" }],
        },
        configuration: { returnImmediately: true },
      },
    };
    const r1 = await (await fetch(`${baseUrl}/a2a`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "A2A-Version": "1.0" },
      body: JSON.stringify(rpcReq),
    })).json();
    const taskId = r1.result.task.id;
    assert.ok(taskId);

    const r1Dup = await (await fetch(`${baseUrl}/a2a`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "A2A-Version": "1.0" },
      body: JSON.stringify(rpcReq),
    })).json();
    assert.equal(r1Dup.result.task.id, taskId);

    // GetTask & ListTasks
    const getRes = await (await fetch(`${baseUrl}/a2a`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "A2A-Version": "1.0" },
      body: JSON.stringify({ jsonrpc: "2.0", id: "req-2", method: "GetTask", params: { id: taskId } }),
    })).json();
    assert.equal(getRes.result.task.id, taskId);

    const listRes = await (await fetch(`${baseUrl}/a2a`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "A2A-Version": "1.0" },
      body: JSON.stringify({ jsonrpc: "2.0", id: "req-3", method: "ListTasks", params: {} }),
    })).json();
    assert.ok(listRes.result.tasks.length >= 1);

    // 5. 验证 SubscribeToTask 首帧快照与流式完成
    await new Promise((r) => setTimeout(r, 200));
    const subRes = await fetch(`${baseUrl}/a2a`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "A2A-Version": "1.0" },
      body: JSON.stringify({ jsonrpc: "2.0", id: "req-4", method: "SubscribeToTask", params: { id: taskId } }),
    });
    const subBody = await subRes.text();
    assert.ok(subBody.includes(taskId));

    // 6. 验证 A2AClient 发现并挂载（本机显式 allowPrivate 联调）
    const room = runtime.ensureDefaultRoom(dir);
    const mounted = await a2aClient.mountToRoom({
      roomId: room.id,
      cardUrl: `${baseUrl}/.well-known/agent-card.json`,
      participantId: "self-audit",
      displayName: "远端自检专家",
      allowPrivate: true,
    });
    assert.equal(mounted.participant.kind, "a2a_remote");
    assert.equal(mounted.participant.id, "self-audit");
  } finally {
    if (server) await new Promise((r) => server.close(r));
    if (runtime) await runtime.shutdown();
    if (store) store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});
