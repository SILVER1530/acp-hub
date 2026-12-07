/**
 * A2A 1.0 出站客户端（Outbound Client）：
 * - 请求层 SSRF 防护：解析目标 URL 与 DNS 实际 IP，默认拒绝私网/回环/链路本地地址（支持显式 allowPrivate 白名单用于本机联调）
 * - 限制重定向、响应大小与超时
 * - 发现远端 Agent Card 并在用户显式确认后挂载为 Room 参与者（a2a_remote）
 */
import dns from "node:dns/promises";
import net from "node:net";

const MAX_RESPONSE_BYTES = 1024 * 1024;
const REQUEST_TIMEOUT_MS = 15_000;

/**
 * 判断 IPv4 / IPv6 地址是否属于私网、回环或链路本地地址
 */
export function isPrivateOrLoopbackIp(ip) {
  if (!ip) return true;
  if (net.isIPv4(ip)) {
    const parts = ip.split(".").map(Number);
    if (parts[0] === 127) return true; // loopback
    if (parts[0] === 10) return true; // 10.0.0.0/8
    if (parts[0] === 172 && parts[1] >= 16 && parts[1] <= 31) return true; // 172.16.0.0/12
    if (parts[0] === 192 && parts[1] === 168) return true; // 192.168.0.0/16
    if (parts[0] === 169 && parts[1] === 254) return true; // link-local
    if (parts[0] === 0) return true;
    return false;
  }
  if (net.isIPv6(ip)) {
    const lower = ip.toLowerCase();
    if (lower === "::1" || lower === "::") return true;
    if (lower.startsWith("fc") || lower.startsWith("fd") || lower.startsWith("fe80:")) return true;
    if (lower.startsWith("::ffff:")) {
      return isPrivateOrLoopbackIp(lower.slice("::ffff:".length));
    }
    return false;
  }
  return true;
}

/**
 * 校验出站 URL 协议与目标实际解析 IP，阻断 SSRF
 */
export async function assertSafeOutboundUrl(rawUrl, { allowPrivate = false } = {}) {
  let u;
  try {
    u = new URL(rawUrl);
  } catch {
    throw new Error(`无效的远端 URL: ${rawUrl}`);
  }
  if (u.protocol !== "http:" && u.protocol !== "https:") {
    throw new Error(`仅支持 http/https 协议，拒绝: ${u.protocol}`);
  }
  const host = u.hostname.replace(/^\[|\]$/g, "");
  if (net.isIP(host)) {
    if (!allowPrivate && isPrivateOrLoopbackIp(host)) {
      throw new Error(`SSRF 防护已拦截私网/回环目标地址: ${host}`);
    }
    return u;
  }
  if (!allowPrivate && (host.toLowerCase() === "localhost" || host.toLowerCase().endsWith(".local"))) {
    throw new Error(`SSRF 防护已拦截本地主机名: ${host}`);
  }
  const records = await dns.lookup(host, { all: true });
  for (const r of records) {
    if (!allowPrivate && isPrivateOrLoopbackIp(r.address)) {
      throw new Error(`SSRF 防护已拦截解析到私网/回环的域名: ${host} -> ${r.address}`);
    }
  }
  return u;
}

async function fetchBoundedJson(url, { method = "GET", headers = {}, body = null, allowPrivate = false } = {}) {
  await assertSafeOutboundUrl(url, { allowPrivate });
  const res = await fetch(url, {
    method,
    headers,
    body,
    redirect: "error", // 禁止自动跨源重定向绕过 SSRF 校验
    signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
  });
  if (!res.ok) {
    throw new Error(`远端请求失败 (${res.status} ${res.statusText})`);
  }
  const buf = Buffer.from(await res.arrayBuffer());
  if (buf.length > MAX_RESPONSE_BYTES) {
    throw new Error("远端响应体积超过 1MB 上限");
  }
  return JSON.parse(buf.toString("utf8"));
}

export class A2AClient {
  constructor({ store, runtime }) {
    this.store = store;
    this.runtime = runtime;
  }

  /**
   * 拉取并校验远端 Agent Card
   */
  async discoverAgentCard(cardUrl, { allowPrivate = false } = {}) {
    const card = await fetchBoundedJson(cardUrl, {
      headers: { Accept: "application/json", "A2A-Version": "1.0" },
      allowPrivate,
    });
    const endpoint = card?.supportedInterfaces?.[0]?.url || card?.url;
    if (!endpoint) {
      throw new Error("远端 Agent Card 缺少有效 RPC 端点 (supportedInterfaces / url)");
    }
    // 同时校验 Card 宣告的 RPC 端点安全性
    await assertSafeOutboundUrl(endpoint, { allowPrivate });
    return {
      name: card.name || "Remote A2A Agent",
      description: card.description || "",
      protocolVersion: card.protocolVersion || "1.0",
      endpoint,
      streaming: Boolean(card.capabilities?.streaming),
      skills: Array.isArray(card.skills) ? card.skills : [],
      raw: card,
    };
  }

  /**
   * 经用户确认后将远端 Agent 挂载为当前 Room 的参与者
   */
  async mountToRoom({ roomId, cardUrl, participantId = null, displayName = null, allowedArtifacts = [], allowPrivate = false }) {
    const card = await this.discoverAgentCard(cardUrl, { allowPrivate });
    const safeId =
      participantId ||
      String(card.name)
        .toLowerCase()
        .replace(/[^a-z0-9_-]+/g, "-")
        .replace(/^-|-$/g, "")
        .slice(0, 24) ||
      "remote-a2a";

    const { participant, event } = this.store.upsertParticipant(roomId, {
      id: safeId,
      kind: "a2a_remote",
      displayName: displayName || card.name,
      config: {
        cardUrl,
        endpoint: card.endpoint,
        skills: card.skills.map((s) => s.id),
        allowedArtifacts,
        allowPrivate,
      },
      status: "idle",
    });
    this.runtime.emitEvent(event);
    return { participant, card };
  }

  /**
   * 在 Room 中调用已挂载的远端 A2A 参与者
   */
  async invokeRemoteParticipant({ roomId, taskId, runId, participant, prompt }) {
    const cfg = participant.config || {};
    const endpoint = cfg.endpoint;
    if (!endpoint) throw new Error(`远端参与者 ${participant.id} 缺少 endpoint 配置`);

    const rpcPayload = {
      jsonrpc: "2.0",
      id: `out-${runId}`,
      method: "SendMessage",
      params: {
        message: {
          messageId: `msg-${runId}`,
          role: "ROLE_USER",
          parts: [{ text: prompt }],
        },
        configuration: { returnImmediately: false },
      },
    };

    const resp = await fetchBoundedJson(endpoint, {
      method: "POST",
      headers: { "Content-Type": "application/json", "A2A-Version": "1.0" },
      body: JSON.stringify(rpcPayload),
      allowPrivate: Boolean(cfg.allowPrivate),
    });

    if (resp?.error) {
      throw new Error(`远端 A2A 返回错误: ${resp.error.message || JSON.stringify(resp.error)}`);
    }

    const remoteTask = resp?.result?.task || resp?.result;
    const remoteArtifacts = Array.isArray(remoteTask?.artifacts) ? remoteTask.artifacts : [];
    const savedArtifacts = [];

    for (const ra of remoteArtifacts) {
      const content = (ra.parts || []).map((p) => p.text || "").join("\n");
      const { artifact, event } = this.store.createArtifact({
        roomId,
        taskId,
        runId,
        name: ra.name || "remote-audit.md",
        kind: "audit_report",
        content: content || JSON.stringify(ra, null, 2),
        summary: ra.description || `来自远端 A2A (${participant.displayName})`,
      });
      this.runtime.emitEvent(event);
      savedArtifacts.push(artifact);
    }

    const statusText = (remoteTask?.status?.message?.parts || []).map((p) => p.text || "").join("\n").trim();
    const artifactText = remoteArtifacts
      .map((a) => (a.parts || []).map((p) => p.text || "").join("\n"))
      .filter(Boolean)
      .join("\n\n");

    return {
      remoteTaskId: remoteTask?.id || null,
      text: statusText || artifactText || `远端 A2A 任务已完成 (${remoteTask?.status?.state || "completed"})`,
      artifacts: savedArtifacts,
    };
  }
}
