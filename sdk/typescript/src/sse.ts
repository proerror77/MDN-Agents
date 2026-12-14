import { MdnAgentError } from "./errors.ts";
import type { SessionEvent } from "./types.ts";

export interface SseFrame {
  id: string | null;
  event: string;
  data: string;
  retry?: number;
}

export interface StreamSessionOptions {
  /** Initial cursor sequence number (`?after_seq=<n>`). */
  afterSeq?: number;
  /** Optional `Last-Event-ID` header value for initial connection. */
  lastEventId?: string;
  /** Automatically reconnect on transient stream drop using `Last-Event-ID` and `?after_seq=`. Default: true. */
  reconnect?: boolean;
  /** Maximum reconnect attempts after an unexpected disconnect or retryable HTTP status. Default: 5. */
  maxReconnects?: number;
  /** Initial backoff delay in ms before reconnecting. Default: 100. */
  reconnectDelayMs?: number;
  /** Stop yielding once an event matches this predicate (useful for bounded runs / tests). */
  stopWhen?: (event: SessionEvent) => boolean;
  /** AbortSignal to cancel the stream cleanly. */
  signal?: AbortSignal;
}

/**
 * Parses an incremental UTF-8 SSE byte stream into discrete SSE frames.
 * Handles CRLF/LF delimiters, multi-line `data:` fields, `id:`, `event:`, `retry:`, and comment lines (`:`).
 */
export async function* parseSseStream(
  body: ReadableStream<Uint8Array>,
  signal?: AbortSignal,
): AsyncGenerator<SseFrame, void, void> {
  const reader = body.getReader();
  const decoder = new TextDecoder("utf-8");
  let buffer = "";
  let currentEvent = "message";
  let currentId: string | null = null;
  let currentRetry: number | undefined;
  let dataLines: string[] = [];

  const flushFrame = (): SseFrame | null => {
    if (dataLines.length === 0 && currentId === null && currentEvent === "message") {
      return null;
    }
    const frame: SseFrame = {
      id: currentId,
      event: currentEvent,
      data: dataLines.join("\n"),
      ...(currentRetry !== undefined ? { retry: currentRetry } : {}),
    };
    currentEvent = "message";
    currentId = null;
    currentRetry = undefined;
    dataLines = [];
    return frame;
  };

  try {
    while (true) {
      if (signal?.aborted) {
        return;
      }
      const { value, done } = await reader.read();
      if (done) {
        break;
      }
      buffer += decoder.decode(value, { stream: true });

      let lineEndIndex = findLineBreak(buffer);
      while (lineEndIndex !== -1) {
        const line = buffer.slice(0, lineEndIndex);
        const advance = buffer[lineEndIndex] === "\r" && buffer[lineEndIndex + 1] === "\n" ? 2 : 1;
        buffer = buffer.slice(lineEndIndex + advance);

        if (line === "") {
          const frame = flushFrame();
          if (frame && frame.data.length > 0) {
            yield frame;
            if (signal?.aborted) {
              return;
            }
          }
        } else if (line.startsWith(":")) {
          // SSE keep-alive comment — ignore.
        } else {
          const colonIndex = line.indexOf(":");
          const field = colonIndex === -1 ? line : line.slice(0, colonIndex);
          let rawVal = colonIndex === -1 ? "" : line.slice(colonIndex + 1);
          if (rawVal.startsWith(" ")) {
            rawVal = rawVal.slice(1);
          }
          switch (field) {
            case "event":
              currentEvent = rawVal || "message";
              break;
            case "id":
              if (!rawVal.includes("\0")) {
                currentId = rawVal;
              }
              break;
            case "data":
              dataLines.push(rawVal);
              break;
            case "retry": {
              const parsed = Number.parseInt(rawVal, 10);
              if (Number.isFinite(parsed) && parsed >= 0) {
                currentRetry = parsed;
              }
              break;
            }
            default:
              break;
          }
        }
        lineEndIndex = findLineBreak(buffer);
      }
    }

    buffer += decoder.decode();
    if (buffer.length > 0) {
      const colonIndex = buffer.indexOf(":");
      if (!buffer.startsWith(":") && colonIndex !== -1) {
        const field = buffer.slice(0, colonIndex);
        let rawVal = buffer.slice(colonIndex + 1);
        if (rawVal.startsWith(" ")) rawVal = rawVal.slice(1);
        if (field === "data") dataLines.push(rawVal);
        if (field === "id" && !rawVal.includes("\0")) currentId = rawVal;
        if (field === "event") currentEvent = rawVal || "message";
      }
    }
    const trailing = flushFrame();
    if (trailing && trailing.data.length > 0) {
      yield trailing;
    }
  } finally {
    try {
      await reader.cancel();
    } catch {
      // Ignore cancel errors on already-closed streams.
    }
    reader.releaseLock();
  }
}

function findLineBreak(input: string): number {
  for (let i = 0; i < input.length; i += 1) {
    const ch = input[i];
    if (ch === "\n") return i;
    if (ch === "\r") {
      // If `\r` is the very last char in buffer, wait for next chunk to check for `\n`.
      if (i === input.length - 1) return -1;
      return i;
    }
  }
  return -1;
}

export async function sleepWithAbort(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0 || signal?.aborted) return;
  await new Promise<void>((resolve) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

export function parseSessionEventFromFrame(frame: SseFrame): SessionEvent {
  try {
    const parsed = JSON.parse(frame.data) as SessionEvent;
    if (
      typeof parsed !== "object" ||
      parsed === null ||
      typeof parsed.seq !== "number" ||
      typeof parsed.event_type !== "string"
    ) {
      throw new Error("missing required SessionEvent fields (seq, event_type)");
    }
    return parsed;
  } catch (error) {
    throw new MdnAgentError(
      `Failed to parse SSE SessionEvent frame (event=${frame.event}, id=${frame.id ?? "none"})`,
      {
        code: "SSE_PARSE_ERROR",
        body: frame,
        retryable: false,
        cause: error,
      },
    );
  }
}
