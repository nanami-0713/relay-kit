// E2EResponder — runs one E2E session as the responder and dispatches the
// decrypted inner frames (hreq/hreqend/ack/wopen/wmsg/wclose) to the local port.
// Supports both tunnel v1 (JSON + base64) and tunnel v2 (binary frames,
// streamed uploads with `hack` credit, and per-stream downstream `ack` credit).

import WebSocket from "ws";
import {
  AckBatcher,
  BIN,
  BODY_WINDOW,
  E2ESession,
  STREAM_WINDOW,
  sanitizeCloseCode,
  sanitizeCloseReason,
} from "@hsinsekai-nanami/core";
import type { BinaryFrame, ClientFrame } from "@hsinsekai-nanami/core";

const CHUNK_SIZE = 32_768;

interface UploadEntry {
  chunks: Uint8Array[];
  queuedBytes: number;
  ended: boolean;
  error: Error | null;
  waiter: (() => void) | null;
  aborted: boolean;
}

interface StreamCredit {
  unacked: number;
  wake: (() => void) | null;
  ws?: WebSocket;
  paused?: boolean;
}

export interface E2EResponderOpts {
  code: string;
  localPort: number;
  send: (data: string | Uint8Array) => void;
  waitForDrain?: () => Promise<void>;
  onError?: (message: string) => void;
}

export class E2EResponder {
  #session: E2ESession;
  #localPort: number;
  #httpAborts = new Map<string, AbortController>();
  #localSockets = new Map<string, WebSocket>();
  #uploads = new Map<string, UploadEntry>();
  #streams = new Map<string, StreamCredit>();
  #hackBatcher: AckBatcher;
  #destroyed = false;
  #sendRaw: (data: string | Uint8Array) => void;
  #waitForDrain?: () => Promise<void>;
  #dec = new TextDecoder("utf-8", { ignoreBOM: true });

  constructor(opts: E2EResponderOpts) {
    this.#localPort = opts.localPort;
    this.#sendRaw = opts.send;
    this.#waitForDrain = opts.waitForDrain;
    this.#hackBatcher = new AckBatcher((id, n) => this.#send({ t: "hack", id, n }));
    this.#session = new E2ESession({
      role: "responder",
      code: opts.code,
      send: (data) => {
        if (!this.#destroyed) this.#sendRaw(data);
      },
      onReady: () => {},
      onFrame: (frame) => this.#onInnerFrame(frame as ClientFrame),
      onBinary: (frame) => this.#onBinaryFrame(frame),
      onError: (message) => {
        opts.onError?.(message);
        this.destroy();
      },
    });
  }

  onMessage(data: string | Uint8Array) {
    return this.#session.onMessage(data);
  }

  destroy() {
    if (this.#destroyed) return;
    this.#destroyed = true;
    this.#hackBatcher.clear();
    for (const a of this.#httpAborts.values()) a.abort();
    this.#httpAborts.clear();
    for (const u of this.#uploads.values()) {
      u.aborted = true;
      u.waiter?.();
      u.waiter = null;
    }
    this.#uploads.clear();
    for (const st of this.#streams.values()) {
      st.wake?.();
      st.wake = null;
    }
    this.#streams.clear();
    for (const s of this.#localSockets.values()) {
      try {
        s.close();
      } catch {}
    }
    this.#localSockets.clear();
  }

  #send(frame: ClientFrame | { t: string; [k: string]: unknown }) {
    if (!this.#destroyed) void this.#session.sendFrame(frame).catch(() => {});
  }

  #onBinaryFrame(frame: BinaryFrame) {
    if (this.#destroyed) return;
    if (frame.kind === BIN.HBODY) {
      const upload = this.#uploads.get(frame.id);
      if (!upload || upload.ended || upload.aborted) return;
      if (upload.queuedBytes + frame.data.byteLength > BODY_WINDOW * 2) {
        upload.error = new Error("Upload credit window exceeded");
        upload.waiter?.();
        upload.waiter = null;
        this.#httpAborts.get(frame.id)?.abort();
        return;
      }
      const copy = new Uint8Array(frame.data);
      upload.chunks.push(copy);
      upload.queuedBytes += copy.byteLength;
      upload.waiter?.();
      upload.waiter = null;
      return;
    }
    if (frame.kind === BIN.WBIN || frame.kind === BIN.WTEXT) {
      const ws = this.#localSockets.get(frame.id);
      if (!ws || ws.readyState !== WebSocket.OPEN) return;
      if (frame.kind === BIN.WTEXT) ws.send(this.#dec.decode(frame.data));
      else ws.send(frame.data);
    }
  }

  #onInnerFrame(frame: any) {
    if (this.#destroyed) return;
    switch (frame.t) {
      case "hreq":
        void this.#proxyHttp(frame);
        break;
      case "hreqend": {
        const upload = this.#uploads.get(String(frame.id));
        if (upload) {
          upload.ended = true;
          upload.waiter?.();
          upload.waiter = null;
        }
        break;
      }
      case "hcancel": {
        const id = String(frame.id);
        const a = this.#httpAborts.get(id);
        if (a) {
          this.#httpAborts.delete(id);
          a.abort();
        }
        const upload = this.#uploads.get(id);
        if (upload) {
          upload.aborted = true;
          upload.waiter?.();
          upload.waiter = null;
          this.#uploads.delete(id);
        }
        const st = this.#streams.get(id);
        if (st) {
          st.wake?.();
          st.wake = null;
        }
        break;
      }
      case "ack": {
        const id = String(frame.id);
        const n = Number(frame.n);
        const st = this.#streams.get(id);
        if (st && n > 0) {
          st.unacked = Math.max(0, st.unacked - n);
          if (st.unacked < STREAM_WINDOW) {
            st.wake?.();
            st.wake = null;
            if (st.paused && st.ws && st.ws.readyState === WebSocket.OPEN) {
              st.paused = false;
              st.ws.resume();
            }
          }
        }
        break;
      }
      case "wopen":
        this.#proxyWsOpen(String(frame.id), String(frame.path || "/"));
        break;
      case "wmsg": {
        const id = String(frame.id);
        const ws = this.#localSockets.get(id);
        if (!ws || ws.readyState !== WebSocket.OPEN) return;
        if (typeof frame.s === "string") ws.send(frame.s);
        else if (typeof frame.b === "string") ws.send(Buffer.from(frame.b, "base64"));
        break;
      }
      case "wclose": {
        const id = String(frame.id);
        const ws = this.#localSockets.get(id);
        this.#streams.delete(id);
        if (!ws) return;
        this.#localSockets.delete(id);
        try {
          ws.close(sanitizeCloseCode(frame.code), sanitizeCloseReason(frame.reason));
        } catch {}
        break;
      }
    }
  }

  async #proxyHttp(frame: any) {
    if (this.#destroyed) return;
    const id = String(frame.id);
    const abort = new AbortController();
    this.#httpAborts.set(id, abort);
    let upload: UploadEntry | null = null;
    try {
      const method = String(frame.method ?? "GET").toUpperCase();
      const streamingUpload = frame.stream === true && method !== "GET" && method !== "HEAD";
      const headers: Record<string, string> = {};
      for (const [k, v] of Object.entries(frame.headers || {})) {
        const lower = k.toLowerCase();
        if (lower !== "host" && lower !== "connection" && lower !== "content-length" && lower !== "accept-encoding" && typeof v === "string") {
          headers[lower] = v;
        }
      }
      headers["accept-encoding"] = "identity";

      let body: BodyInit | undefined;
      if (streamingUpload) {
        const u: UploadEntry = { chunks: [], queuedBytes: 0, ended: false, error: null, waiter: null, aborted: false };
        upload = u;
        this.#uploads.set(id, u);
        body = new ReadableStream<Uint8Array>({
          pull: async (controller) => {
            for (;;) {
              if (u.aborted || this.#destroyed) {
                controller.close();
                return;
              }
              if (u.error) {
                controller.error(u.error);
                return;
              }
              if (u.chunks.length > 0) {
                const chunk = u.chunks.shift()!;
                u.queuedBytes -= chunk.byteLength;
                controller.enqueue(chunk);
                this.#hackBatcher.add(id, chunk.byteLength);
                return;
              }
              if (u.ended) {
                controller.close();
                return;
              }
              await new Promise<void>((resolve) => {
                u.waiter = resolve;
              });
            }
          },
          cancel: () => {
            u.aborted = true;
            u.waiter?.();
            u.waiter = null;
            this.#uploads.delete(id);
          },
        });
      } else if (frame.b && method !== "GET" && method !== "HEAD") {
        body = Buffer.from(frame.b, "base64");
      }

      if (this.#destroyed || abort.signal.aborted) return;
      const init: RequestInit & { duplex?: "half" } = {
        method,
        headers,
        body,
        signal: abort.signal,
        redirect: "manual",
        ...(streamingUpload ? { duplex: "half" } : {}),
      };
      const res = await fetch(`http://127.0.0.1:${this.#localPort}${frame.path}`, init);
      const resHeaders: Record<string, string> = {};
      res.headers.forEach((v, k) => {
        const lower = k.toLowerCase();
        if (lower !== "connection" && lower !== "keep-alive" && lower !== "transfer-encoding") resHeaders[lower] = v;
      });
      this.#send({ t: "hres", id, status: res.status, headers: resHeaders });

      if (res.body) {
        const useV2 = (this.#session.version ?? 1) >= 2;
        const st: StreamCredit | null = useV2 ? { unacked: 0, wake: null } : null;
        if (st) this.#streams.set(id, st);
        const reader = res.body.getReader();
        try {
          for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            let o = 0;
            while (o < value.length) {
              if (this.#destroyed || !this.#httpAborts.has(id)) {
                void reader.cancel().catch(() => {});
                return;
              }
              if (st) {
                while (st.unacked >= STREAM_WINDOW) {
                  if (this.#destroyed || !this.#httpAborts.has(id)) {
                    void reader.cancel().catch(() => {});
                    return;
                  }
                  await new Promise<void>((resolve) => {
                    st.wake = resolve;
                  });
                }
                if (this.#destroyed || !this.#httpAborts.has(id)) {
                  void reader.cancel().catch(() => {});
                  return;
                }
                const take = Math.min(CHUNK_SIZE, STREAM_WINDOW - st.unacked, value.length - o);
                const slice = value.subarray(o, o + take);
                o += take;
                st.unacked += slice.byteLength;
                await this.#session.sendBinary(BIN.HCHUNK, id, slice);
              } else {
                const slice = value.subarray(o, o + CHUNK_SIZE);
                o += slice.byteLength;
                await this.#waitForDrain?.();
                await this.#session.sendFrame({ t: "hchunk", id, b: Buffer.from(slice).toString("base64") });
              }
            }
          }
        } finally {
          if (st) {
            this.#streams.delete(id);
            st.wake?.();
            st.wake = null;
          }
        }
      }
      this.#send({ t: "hend", id });
    } catch (e) {
      // best-effort herr("cancelled") on hcancel aborts — see PROTOCOL.md §4
      this.#send({
        t: "herr",
        id,
        message: abort.signal.aborted ? "cancelled" : e instanceof Error ? e.message : String(e),
      });
    } finally {
      this.#httpAborts.delete(id);
      if (upload) {
        upload.aborted = true;
        upload.waiter?.();
        upload.waiter = null;
        this.#uploads.delete(id);
      }
      const st = this.#streams.get(id);
      if (st) {
        this.#streams.delete(id);
        st.wake?.();
        st.wake = null;
      }
    }
  }

  #proxyWsOpen(id: string, path: string) {
    if (this.#destroyed) return;
    let ws: WebSocket;
    try {
      ws = new WebSocket(`ws://127.0.0.1:${this.#localPort}${path}`);
    } catch (e) {
      this.#send({ t: "werr", id, message: e instanceof Error ? e.message : String(e) });
      return;
    }
    this.#localSockets.set(id, ws);
    const st: StreamCredit = { unacked: 0, wake: null, ws, paused: false };
    this.#streams.set(id, st);
    ws.on("open", () => this.#send({ t: "wopened", id }));
    ws.on("message", (data: Buffer | ArrayBuffer | Buffer[], isBinary: boolean) => {
      if (this.#destroyed) return;
      if ((this.#session.version ?? 1) >= 2) {
        const bytes = Buffer.isBuffer(data)
          ? data
          : Array.isArray(data)
            ? Buffer.concat(data)
            : Buffer.from(data);
        st.unacked += bytes.byteLength;
        void this.#session.sendBinary(isBinary ? BIN.WBIN : BIN.WTEXT, id, bytes).catch(() => {});
        if (st.unacked >= STREAM_WINDOW && !st.paused) {
          st.paused = true;
          ws.pause();
        }
        return;
      }
      if (isBinary) {
        const buf = Buffer.isBuffer(data) ? data : Buffer.from(data as any);
        this.#send({ t: "wmsg", id, b: buf.toString("base64") });
      } else {
        this.#send({ t: "wmsg", id, s: data.toString() });
      }
    });
    ws.on("close", (code: number, reason: Buffer) => {
      this.#streams.delete(id);
      if (this.#localSockets.has(id)) {
        this.#localSockets.delete(id);
        this.#send({ t: "wclose", id, code: sanitizeCloseCode(code), reason: sanitizeCloseReason(reason?.toString()) });
      }
    });
    ws.on("error", (e: Error) => {
      if (this.#localSockets.has(id) && ws.readyState === WebSocket.CONNECTING) {
        this.#localSockets.delete(id);
        this.#streams.delete(id);
        this.#send({ t: "werr", id, message: e.message });
      }
    });
  }
}
