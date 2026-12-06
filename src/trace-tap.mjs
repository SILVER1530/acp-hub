/**
 * ACP 通信无侵入抓包器（NDJSON Tap）：
 * 使用 WebStreams TransformStream 保持完整背压（backpressure），
 * 并通过有界异步写队列旁路落盘到仓库根目录的 traces\*.jsonl，绝不阻塞主通信链路。
 */
import { createWriteStream, mkdirSync } from "node:fs";
import path from "node:path";
import { Readable, Writable } from "node:stream";
import { fileURLToPath } from "node:url";

const TRACES_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "traces");
const MAX_LINE_BYTES = 1024 * 1024; // 单行超过 1MB 时跳过抓包解析，防止异常流撑爆内存
const MAX_QUEUE_LEN = 2000; // 写队列上限，极端高吞吐下丢弃新日志也不拖垮 ACP

/**
 * 按行解析流式 NDJSON 文本并触发回调（带行长度上限保护）
 */
function createLineParser(onLine) {
  let buffer = "";
  let oversized = false;
  const decoder = new TextDecoder();
  return {
    push(chunk) {
      const text = typeof chunk === "string" ? chunk : decoder.decode(chunk, { stream: true });
      let start = 0;
      for (;;) {
        const nl = text.indexOf("\n", start);
        if (nl === -1) {
          const rest = text.slice(start);
          if (!oversized) {
            if (buffer.length + rest.length > MAX_LINE_BYTES) {
              oversized = true;
              buffer = "";
            } else {
              buffer += rest;
            }
          }
          break;
        }
        const piece = text.slice(start, nl);
        if (oversized) {
          oversized = false;
          buffer = "";
        } else if (buffer.length + piece.length <= MAX_LINE_BYTES) {
          const line = (buffer + piece).trim();
          buffer = "";
          if (line) onLine(line);
        } else {
          buffer = "";
        }
        start = nl + 1;
      }
    },
    flush() {
      const tail = decoder.decode();
      if (!oversized) {
        const line = (buffer + tail).trim();
        if (line && line.length <= MAX_LINE_BYTES) onLine(line);
      }
      buffer = "";
      oversized = false;
    },
  };
}

/**
 * 为单个 ACP 会话创建抓包器，返回可直接传给 ndJsonStream 的 Web 流
 */
export function createTraceTap({ traceId, agent, title, caller, groupId, source, cwd, childStdin, childStdout }) {
  let stream = null;
  let dropped = 0;
  let filePath = "";

  try {
    mkdirSync(TRACES_DIR, { recursive: true });
    const stamp = new Date().toISOString().replace(/[:.]/g, "-");
    const safeId = String(traceId).replace(/[^a-zA-Z0-9_-]/g, "_");
    filePath = path.join(TRACES_DIR, `${stamp}_${safeId}.jsonl`);
    stream = createWriteStream(filePath, { flags: "a", encoding: "utf8", highWaterMark: 64 * 1024 });
    stream.on("error", () => {
      stream = null;
    });
  } catch {
    stream = null;
  }

  const writeRecord = (record) => {
    if (!stream || stream.destroyed) return;
    if (stream.writableLength > 4 * 1024 * 1024 || dropped > MAX_QUEUE_LEN) {
      dropped++;
      return;
    }
    try {
      stream.write(JSON.stringify({ ts: Date.now(), ...record }) + "\n");
    } catch {
      // 抓包失败绝不影响主通信
    }
  };

  writeRecord({ type: "meta", traceId, agent, title, caller: caller || "", groupId: groupId || "", source, cwd });

  const parseAndLog = (dir, rawLine) => {
    try {
      const msg = JSON.parse(rawLine);
      writeRecord({ type: "wire", dir, msg });
    } catch {
      writeRecord({ type: "wire_raw", dir, raw: rawLine.slice(0, 2000) });
    }
  };

  const txParser = createLineParser((line) => parseAndLog("tx", line));
  const rxParser = createLineParser((line) => parseAndLog("rx", line));

  // 使用 WebStreams TransformStream + pipeTo/pipeThrough，完整保留背压语义
  const txTap = new TransformStream({
    transform(chunk, controller) {
      txParser.push(chunk);
      controller.enqueue(chunk);
    },
    flush() {
      txParser.flush();
    },
  });

  const nodeStdinWritable = Writable.toWeb(childStdin);
  txTap.readable.pipeTo(nodeStdinWritable).catch(() => {});

  const rxTap = new TransformStream({
    transform(chunk, controller) {
      rxParser.push(chunk);
      controller.enqueue(chunk);
    },
    flush() {
      rxParser.flush();
    },
  });

  const readable = Readable.toWeb(childStdout).pipeThrough(rxTap);

  return {
    filePath,
    writable: txTap.writable,
    readable,
    logEvent(event, data = {}) {
      writeRecord({ type: "event", event, ...data });
    },
    close() {
      if (dropped > 0) {
        writeRecord({ type: "event", event: "trace_dropped", count: dropped });
      }
      try {
        stream?.end();
      } catch {
        // 忽略关闭异常
      }
    },
  };
}

export { TRACES_DIR };
