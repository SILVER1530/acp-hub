/**
 * acp-hub v2 三端回环安全与鉴权边界：
 * - 浏览器端：同源 HttpOnly; SameSite=Strict 短期 Cookie（原生兼容 EventSource）+ 写请求 Origin 校验 + 固定回环 Host
 * - 本地 IDE Bridge：凭 data/runtime-token Bearer 鉴权（不对外提供静态访问，已入 .gitignore）
 * - A2A 外部入口：独立鉴权校验，与本地控制面隔离
 */
import crypto from "node:crypto";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";

const SESSION_COOKIE_NAME = "acp_hub_session";
const SESSION_TTL_MS = 12 * 60 * 60_000;

export class HubAuth {
  constructor({ dataDir }) {
    this.dataDir = path.resolve(dataDir);
    mkdirSync(this.dataDir, { recursive: true });
    this.tokenPath = path.join(this.dataDir, "runtime-token");
    this.bridgeToken = this.#loadOrCreateBridgeToken();
    this.browserSessions = new Map(); // token -> expiresAt
  }

  #loadOrCreateBridgeToken() {
    try {
      if (existsSync(this.tokenPath)) {
        const existing = readFileSync(this.tokenPath, "utf8").trim();
        if (existing.length >= 32) return existing;
      }
    } catch {
      // 忽略读取异常，重新生成
    }
    const token = crypto.randomBytes(32).toString("hex");
    writeFileSync(this.tokenPath, token + "\n", { encoding: "utf8", mode: 0o600 });
    return token;
  }

  /**
   * 校验 Host 头必须是合法回环地址，防止 DNS Rebinding
   */
  isLoopbackHost(req) {
    const rawHost = String(req.headers.host || "").trim().toLowerCase();
    if (!rawHost) return true;
    const hostWithoutPort = rawHost.replace(/:\d+$/, "");
    return hostWithoutPort === "127.0.0.1" || hostWithoutPort === "localhost" || hostWithoutPort === "[::1]";
  }

  /**
   * 校验浏览器写请求的 Origin（允许同源回环或无 Origin 的本机直连脚本）
   */
  isAllowedOrigin(req) {
    const origin = req.headers.origin;
    if (!origin) return true;
    try {
      const u = new URL(origin);
      const h = u.hostname.toLowerCase();
      return h === "127.0.0.1" || h === "localhost" || h === "::1";
    } catch {
      return false;
    }
  }

  parseCookies(req) {
    const header = String(req.headers.cookie || "");
    const out = {};
    for (const part of header.split(";")) {
      const idx = part.indexOf("=");
      if (idx === -1) continue;
      out[part.slice(0, idx).trim()] = decodeURIComponent(part.slice(idx + 1).trim());
    }
    return out;
  }

  /**
   * 为本地浏览器签发短期 HttpOnly; SameSite=Strict 会话 Cookie
   */
  issueBrowserSessionHeader(req) {
    const existing = this.parseCookies(req)[SESSION_COOKIE_NAME];
    const now = Date.now();
    if (existing && (this.browserSessions.get(existing) ?? 0) > now + 60_000) {
      return null;
    }
    const token = crypto.randomBytes(24).toString("hex");
    this.browserSessions.set(token, now + SESSION_TTL_MS);
    // 清理过期会话
    for (const [k, exp] of this.browserSessions.entries()) {
      if (exp <= now) this.browserSessions.delete(k);
    }
    return `${SESSION_COOKIE_NAME}=${token}; HttpOnly; SameSite=Strict; Path=/; Max-Age=${Math.floor(SESSION_TTL_MS / 1000)}`;
  }

  /**
   * 检查请求是否携带合法浏览器 Cookie 或本地 Bridge Bearer Token
   */
  isAuthorizedBrowserOrBridge(req) {
    if (!this.isLoopbackHost(req)) return false;
    if (this.isAuthorizedBridge(req)) return true;
    const cookieToken = this.parseCookies(req)[SESSION_COOKIE_NAME];
    if (cookieToken && (this.browserSessions.get(cookieToken) ?? 0) > Date.now()) {
      return true;
    }
    return false;
  }

  isAuthorizedBridge(req) {
    const auth = String(req.headers.authorization || "");
    if (!auth.startsWith("Bearer ")) return false;
    const token = auth.slice("Bearer ".length).trim();
    if (token.length !== this.bridgeToken.length) return false;
    try {
      return crypto.timingSafeEqual(Buffer.from(token), Buffer.from(this.bridgeToken));
    } catch {
      return false;
    }
  }
}

/**
 * 读取本地 runtime-token（供 mcp-acp-server.mjs 等本地 Bridge 使用）
 */
export function readLocalBridgeToken(dataDir) {
  try {
    const p = path.join(path.resolve(dataDir), "runtime-token");
    if (!existsSync(p)) return null;
    return readFileSync(p, "utf8").trim() || null;
  } catch {
    return null;
  }
}
