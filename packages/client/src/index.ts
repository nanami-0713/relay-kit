// RelayTunnelClient — the phone/browser side. Connects to the relay, completes
// the E2E handshake as initiator, then exposes fetch(), fetchStream(), and a
// WebSocket-like stream over the encrypted tunnel. Ported from Alma's
// RelayE2EClient (renderer chunk connected-D8mcBngn.js:1041+).
//
// Transport injection keeps it usable from Capacitor/WebView: pass any
// WebSocket constructor with the standard event API.

import {
  AckBatcher,
  BIN,
  BODY_SLICE,
  BODY_WINDOW,
  E2ESession,
  V1_BODY_INLINE_MAX,
  deriveRoutingToken,
  sanitizeCloseCode,
  sanitizeCloseReason,
} from "@hsinsekai-nanami/core";
import type { BinaryFrame } from "@hsinsekai-nanami/core";

export type TunnelState = "idle" | "connecting" | "ready" | "error" | "closed";

export type TunnelBodyInit = string | Uint8Array | ReadableStream<Uint8Array>;

export interface TunnelFetchInit {
  method?: string;
  headers?: Record<string, string>;
  body?: TunnelBodyInit;
  signal?: AbortSignal;
  onChunk?: (chunk: Uint8Array) => void;
  onHeaders?: (status: number, headers: Record<string, string>) => void;
}

export interface TunnelStreamResponse {
  readonly status: number;
  readonly headers: Record<string, string>;
  readonly body: ReadableStream<Uint8Array>;
}

/** Why a tunnel died — one short line of attribution (close codes per
 *  PROTOCOL.md §9). Browsers hide transport errors, so on the client the
 *  close code is usually all there is to go on. */
function closeHint(code: number | null, reason: string | null): string {
  switch (code) {
    case 1000:
      return "closed normally";
    case 1001:
      return "relay went away — server shutdown or redeploy";
    case 1006:
      return "socket died without a close frame — radio drop, network switch, or NAT idle timeout; reconnect";
    case 1011:
      return "agent disconnected — the desktop side went offline; retry once it is back";
    case 1015:
      return "TLS handshake failed — TLS-intercepting middlebox or wrong scheme";
    case 4002:
      return "E2E session ended on the agent (error or expired resume) — reconnect";
    case 4404:
      return "no agent registered for this pairing — is the desktop agent running, and is the code right?";
  }
  if (code !== null && code >= 4000 && code < 5000) return "relay policy rejection — see PROTOCOL.md §9";
  if (reason) return `relay said: ${reason}`;
  return "unexpected close — see PROTOCOL.md §9";
}

function failHint(error: string): string {
  if (/timed out/i.test(error)) return "relay unreachable or slow — check the server URL and network path";
  if (/Could not open a WebSocket/i.test(error)) return "relay unreachable — wrong server URL, DNS failure, or a blocked network path";
  if (/authentication failed|auth-failed/i.test(error)) return "handshake rejected — wrong pairing code";
  if (/did not complete the E2E handshake/i.test(error)) return "relay is fine but the desktop agent never answered — it is offline, or the code points elsewhere";
  if (/Failed to open/i.test(error)) return "could not open the WebSocket — bad server URL, blocked network, or TLS issue";
  if (/went silent/i.test(error)) return "no frame for idleTimeoutMs — radio sleep or half-dead socket; reconnect and retry";
  if (/disconnected during pairing/i.test(error)) return "close() or a newer connect() interrupted this attempt";
  if (/not connected/i.test(error)) return "tunnel was already down";
  return "see PROTOCOL.md §9 and the relay's own logs (wrangler tail)";
}

/** Connection diagnostics (the client-side counterpart of the agent's
 *  RelayDiagEvent, minimal): every event also lands on the console as a
 *  `[RelayClient]` line unless `quiet` is set. */
export type TunnelDiagEvent =
  | { type: "connect"; server: string }
  // the transport WebSocket opened — the relay is reachable; everything after
  // this (handshake, frames) is tunnel content. The two failure classes apps
  // care about — "can't reach the relay" vs "relay OK, desktop agent missing" —
  // split exactly here.
  | { type: "socket-open"; server: string }
  | { type: "ready"; ms: number }
  | {
      type: "disconnect"; // the WS closed (with a close frame or 1006)
      code: number | null;
      reason: string | null;
      error: string | null; // composed message, e.g. "Relay tunnel closed (1011 agent disconnected)"
      hint: string;
      lastedMs: number | null; // how long the tunnel had been ready (null = it never got there)
      byUser: boolean;
    }
  | {
      type: "failed"; // establishment/watchdog/handshake failure — no close code to read
      error: string;
      hint: string;
      byUser: boolean;
      // "socket" = the WebSocket never opened (relay unreachable / wrong URL /
      // blocked path); "handshake" = it opened but the E2E handshake never
      // completed (no desktop agent behind the code, or a dead one);
      // "ready" = the tunnel was up and died mid-flight (watchdog etc.).
      phase: "socket" | "handshake" | "ready";
    };

export interface RelayTunnelClientOpts {
  serverUrl: string; // https://relay.example.workers.dev
  code: string; // pairing code shared with the agent
  WebSocketImpl?: typeof WebSocket;
  connectTimeoutMs?: number;
  // Budget for the E2E handshake AFTER the WebSocket opens. Must exceed the
  // relay's no-agent window (60s, PROTOCOL §5): when the desktop agent is
  // offline the server closes with 4404 "No agent connected" — a reason the
  // app can act on. A single short connectTimeoutMs used to cut the socket
  // at 20s first, so agent-offline looked identical to relay-unreachable.
  handshakeTimeoutMs?: number;
  // A phone's radio can drop without a close frame ever arriving, leaving a
  // request pending forever. While anything is pending, a tunnel this quiet
  // for idleTimeoutMs is declared dead and everything on it fails — the app
  // is then expected to connect() again. Browsers can't send WS pings, so
  // "no frame arrived" is the only liveness signal there is.
  idleTimeoutMs?: number;
  onStateChange?: (state: TunnelState, detail?: string) => void;
  /** Connection diagnostics (connect/ready/disconnect/failed). Fires
   *  regardless of `quiet`. */
  onDiag?: (e: TunnelDiagEvent) => void;
  /** Silence the default `[RelayClient]` console lines. onDiag still fires. */
  quiet?: boolean;
}

const STREAM_QUEUE_MARK = 256 * 1024;

interface PendingHttp {
  resolve?: (r: TunnelResponse) => void;
  reject: (e: Error) => void;
  resolveHead?: (r: TunnelStreamResponse) => void;
  headResolved: boolean;
  status: number;
  headers: Record<string, string>;
  chunks: Uint8Array[];
  onChunk?: (chunk: Uint8Array) => void;
  onHeaders?: (status: number, headers: Record<string, string>) => void;
  // Upload streaming (tunnel v2)
  requestSent: boolean;
  credit: number;
  wakeUpload: (() => void) | null;
  uploadAborted: boolean;
  cancelUpload?: () => void;
  // Response streaming (fetchStream)
  readable?: ReadableStream<Uint8Array>;
  streamEnqueue?: (chunk: Uint8Array) => void;
  streamClose?: () => void;
  streamFail?: (err: Error) => void;
  streamWaitingOnPeer: boolean;
  waitingSince: number;
  enqueued: number;
  acked: number;
  cleanupAbort?: () => void;
}

export class TunnelResponse {
  readonly status: number;
  readonly headers: Record<string, string>;
  #body: Uint8Array[];
  constructor(status: number, headers: Record<string, string>, body: Uint8Array[]) {
    this.status = status;
    this.headers = headers;
    this.#body = body;
  }
  text(): string {
    return new TextDecoder().decode(this.concat());
  }
  json(): any {
    return JSON.parse(this.text());
  }
  bytes(): Uint8Array {
    return this.concat();
  }
  private concat(): Uint8Array {
    let n = 0;
    for (const c of this.#body) n += c.length;
    const out = new Uint8Array(n);
    let o = 0;
    for (const c of this.#body) {
      out.set(c, o);
      o += c.length;
    }
    return out;
  }
}

export class TunnelWebSocket {
  #send: (f: any) => void;
  #sendBinary?: (id: string, data: string | Uint8Array) => boolean;
  #listeners = {
    open: new Set<() => void>(),
    message: new Set<(data: string | Uint8Array) => void>(),
    close: new Set<() => void>(),
    error: new Set<(e: string) => void>(),
  };
  onopen: (() => void) | null = null;
  onmessage: ((data: string | Uint8Array) => void) | null = null;
  onclose: (() => void) | null = null;
  onerror: ((e: string) => void) | null = null;
  readyState = 0; // 0 connecting, 1 open, 2 closed

  constructor(send: (f: any) => void, sendBinary?: (id: string, data: string | Uint8Array) => boolean) {
    this.#send = send;
    this.#sendBinary = sendBinary;
  }
  #emit(ev: "open" | "close" | "error", arg?: string) {
    (this.#listeners[ev] as Set<any>).forEach((fn: any) => fn(arg));
    (this as any)["on" + ev]?.(arg);
  }
  addEventListener(ev: "open" | "message" | "close" | "error", fn: any) {
    this.#listeners[ev].add(fn);
  }
  removeEventListener(ev: "open" | "message" | "close" | "error", fn: any) {
    this.#listeners[ev].delete(fn);
  }
  send(data: string | Uint8Array) {
    if (this.readyState !== 1) throw new Error("tunnel ws not open");
    if (this.#sendBinary?.(this.#id, data)) return;
    if (typeof data === "string") this.#send({ t: "wmsg", id: this.#id, s: data });
    else this.#send({ t: "wmsg", id: this.#id, b: b64u(data) });
  }
  close(code = 1000, reason = "") {
    if (this.readyState === 2) return;
    this.readyState = 2;
    const cleanReason = sanitizeCloseReason(reason);
    this.#send({
      t: "wclose",
      id: this.#id,
      code: sanitizeCloseCode(code),
      ...(cleanReason ? { reason: cleanReason } : {}),
    });
    this.#emit("close");
  }
  // wired by RelayTunnelClient:
  #id!: string;
  _attach(id: string) {
    this.#id = id;
  }
  _opened() {
    if (this.readyState === 1) return;
    this.readyState = 1;
    this.#emit("open");
  }
  _message(data: string | Uint8Array) {
    for (const fn of this.#listeners.message) fn(data);
    this.onmessage?.(data);
  }
  _error(e: string) {
    this.readyState = 2;
    this.#emit("error", e);
  }
  _closed() {
    if (this.readyState === 2) return;
    this.readyState = 2;
    this.#emit("close");
  }
}

function b64u(bytes: Uint8Array): string {
  let s = "";
  for (let i = 0; i < bytes.length; i += 32768) s += String.fromCharCode(...bytes.subarray(i, i + 32768));
  return btoa(s);
}

function b64Decode(b64: string): Uint8Array {
  const bin = atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

async function readCancellableStream(
  stream: ReadableStream<Uint8Array>,
  onCancelRegister: (fn: (() => void) | undefined) => void,
  alive: () => boolean,
): Promise<Uint8Array | null> {
  const reader = stream.getReader();
  onCancelRegister(() => {
    void reader.cancel().catch(() => {});
  });
  const parts: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      if (!alive()) {
        await reader.cancel().catch(() => {});
        return null;
      }
      const { done, value } = await reader.read();
      if (done) break;
      if (!alive()) {
        await reader.cancel().catch(() => {});
        return null;
      }
      parts.push(value);
      total += value.byteLength;
    }
  } finally {
    onCancelRegister(undefined);
    reader.releaseLock();
  }
  if (!alive()) return null;
  const out = new Uint8Array(total);
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.byteLength;
  }
  return out;
}

function hostOf(url: string): string {
  try {
    return new URL(url).host;
  } catch {
    return url;
  }
}

function fmtDuration(ms: number): string {
  if (ms < 1_000) return `${ms} ms`;
  if (ms < 60_000) return `${(ms / 1_000).toFixed(1)} s`;
  return `${(ms / 60_000).toFixed(1)} min`;
}

export class RelayTunnelClient {
  #opts: RelayTunnelClientOpts;
  #ws: WebSocket | null = null;
  #session: E2ESession | null = null;
  #state: TunnelState = "idle";
  #http = new Map<string, PendingHttp>();
  #sockets = new Map<string, TunnelWebSocket>();
  #readyWaiters: { resolve: () => void; reject: (e: Error) => void }[] = [];
  #closedByUser = false;
  #connectTimer: any = null;
  #watchdogTimer: any = null;
  #lastFrameAt = 0;
  #epoch = 0;
  #connectStartedAt: number | null = null;
  #readyAt: number | null = null;
  #connectPhase: "socket" | "handshake" | "ready" = "socket";
  #enc = new TextEncoder();
  #dec = new TextDecoder("utf-8", { ignoreBOM: true });
  #ackBatcher = new AckBatcher((id, n) => this.#send({ t: "ack", id, n }));

  constructor(opts: RelayTunnelClientOpts) {
    this.#opts = opts;
  }

  get state(): TunnelState {
    return this.#state;
  }

  #setState(s: TunnelState, detail?: string) {
    this.#state = s;
    this.#opts.onStateChange?.(s, detail);
  }

  // every diag event goes to the console (one line, unless quiet) and to
  // onDiag (always; user callbacks must never break the client)
  #diag(e: TunnelDiagEvent) {
    if (!this.#opts.quiet) {
      if (e.type === "connect") {
        console.log(`[RelayClient] connecting to ${hostOf(e.server)}`);
      } else if (e.type === "socket-open") {
        console.log(`[RelayClient] relay reachable (${hostOf(e.server)}), waiting for the desktop agent`);
      } else if (e.type === "ready") {
        console.log(`[RelayClient] tunnel ready (${e.ms} ms)`);
      } else if (e.type === "disconnect") {
        if (!e.byUser) {
          const lasted = e.lastedMs != null ? ` after ${fmtDuration(e.lastedMs)}` : " before ready";
          const cause = e.error ?? `close ${e.code}`;
          console.warn(`[RelayClient] tunnel closed${lasted}: ${cause} — ${e.hint}`);
        }
      } else {
        if (!e.byUser) console.warn(`[RelayClient] tunnel failed: ${e.error} — ${e.hint}`);
      }
    }
    try {
      this.#opts.onDiag?.(e);
    } catch (e2) {
      console.warn("[RelayClient] onDiag threw:", e2);
    }
  }

  async connect(): Promise<void> {
    if (this.#state === "connecting" || this.#state === "ready") return this.ready();
    this.#closedByUser = false;
    this.#setState("connecting");
    this.#connectStartedAt = Date.now();
    this.#readyAt = null; // a fresh tunnel's lifetime starts from its own ready
    this.#diag({ type: "connect", server: this.#opts.serverUrl });
    const epoch = ++this.#epoch;
    this.#connectPhase = "socket";
    this.#detach(); // a leftover socket from an earlier failed run must not leak frames into this one
    const WS = this.#opts.WebSocketImpl ?? globalThis.WebSocket;
    const routingToken = await deriveRoutingToken(this.#opts.code);
    const ws: WebSocket = new WS(`${this.#opts.serverUrl.replace(/\/+$/, "").replace(/^http/, "ws")}/c/${routingToken}/__alma_e2e__`);
    // Binary frames must arrive as ArrayBuffer, not Blob (WHATWG default) —
    // the session expects raw bytes. Same line exists in Alma's client.
    (ws as any).binaryType = "arraybuffer";
    this.#ws = ws;
    this.#connectTimer = setTimeout(() => {
      // Phase decides the message: pre-open is a network-path failure; a
      // silent post-open stretch is the agent never answering the handshake.
      this.#fail(
        this.#connectPhase === "socket"
          ? "Could not open a WebSocket to the relay (timed out)"
          : "Desktop agent did not complete the E2E handshake (timed out)",
      );
      try {
        ws.close();
      } catch {}
    }, this.#opts.connectTimeoutMs ?? 20_000);
    const session = new E2ESession({
      role: "initiator",
      code: this.#opts.code,
      send: (data) => ws.send(data as any),
      onReady: () => {
        if (this.#ws !== ws) return;
        clearTimeout(this.#connectTimer);
        this.#connectPhase = "ready";
        this.#lastFrameAt = Date.now();
        this.#readyAt = Date.now();
        this.#startWatchdog();
        this.#setState("ready");
        this.#diag({ type: "ready", ms: this.#connectStartedAt ? Date.now() - this.#connectStartedAt : 0 });
        for (const w of this.#readyWaiters) w.resolve();
        this.#readyWaiters = [];
      },
      onFrame: (f: any) => this.#onFrame(f),
      onBinary: (f: BinaryFrame) => this.#onBinary(f),
      onError: (m) => this.#fail(m),
    });
    this.#session = session;
    ws.onopen = () => {
      // Socket open = relay reachable. Re-arm the timer onto the handshake
      // budget (default 70s > the relay's 60s no-agent window) so the
      // server's 4404 close — which names the real cause — beats this
      // local timeout instead of the other way around.
      this.#connectPhase = "handshake";
      this.#diag({ type: "socket-open", server: this.#opts.serverUrl });
      clearTimeout(this.#connectTimer);
      this.#connectTimer = setTimeout(() => {
        this.#fail("Desktop agent did not complete the E2E handshake (timed out)");
        try {
          ws.close();
        } catch {}
      }, this.#opts.handshakeTimeoutMs ?? 70_000);
      void session.start();
    };
    ws.onmessage = (ev: MessageEvent) => {
      if (this.#ws !== ws) return; // a replaced tunnel's late frames must not touch this one
      const data = ev.data;
      if (typeof data === "string") void session.onMessage(data);
      else if (data instanceof ArrayBuffer) void session.onMessage(new Uint8Array(data));
      else if (ArrayBuffer.isView(data)) void session.onMessage(new Uint8Array(data.buffer, data.byteOffset, data.byteLength));
    };
    ws.onclose = (ev: CloseEvent) => {
      if (this.#ws !== ws) return;
      clearTimeout(this.#connectTimer);
      // Carry the code/reason through: "4404 No agent connected" and
      // "1011 agent disconnected" tell the app what actually died, while a
      // bare 1006 means the socket vanished without a word.
      const why = `Relay tunnel closed (${ev.code}${ev.reason ? ` ${ev.reason}` : ""})`;
      this.#handleClose(why, ev.code, ev.reason || null);
    };
    ws.onerror = () => {
      if (this.#ws === ws && this.#state === "connecting") this.#fail("Failed to open relay tunnel");
    };
    if (epoch !== this.#epoch) this.#fail("Client disconnected during pairing");
    return this.ready();
  }

  ready(): Promise<void> {
    if (this.#state === "ready") return Promise.resolve();
    if (this.#state === "error" || this.#state === "closed") return Promise.reject(new Error("E2E tunnel not connected"));
    return new Promise((resolve, reject) => this.#readyWaiters.push({ resolve, reject }));
  }

  close() {
    this.#epoch++;
    this.#closedByUser = true;
    this.#ackBatcher.clear();
    try {
      this.#ws?.close();
    } catch {}
    this.#detach(); // kills onclose, so nothing else will settle these
    clearTimeout(this.#connectTimer);
    this.#stopWatchdog();
    // teardown settles everything in flight: a caller mid-swap relies on its
    // pending fetches rejecting, otherwise a load streaming over the old
    // client waits forever on promises nobody will ever touch again
    this.#rejectPending(new Error("Tunnel closed"));
    for (const w of this.#readyWaiters) w.reject(new Error("Tunnel closed"));
    this.#readyWaiters = [];
    this.#setState("closed");
  }

  // when the last frame arrived — 0 before the first. A tunnel that is
  // "ready" but has heard nothing for a long stretch (a phone slept with the
  // socket dying quietly) is stale; the app can check this on coming back to
  // the foreground and reconnect instead of waiting for the watchdog.
  get lastFrameAt(): number {
    return this.#lastFrameAt;
  }

  // untie the current socket: without this, a failed run's socket keeps its
  // handlers and keeps refreshing #lastFrameAt, masking the next tunnel's
  // silence (and leaking the connection).
  #detach() {
    const ws = this.#ws;
    if (ws) {
      ws.onmessage = null;
      ws.onclose = null;
      ws.onerror = null;
      ws.onopen = null;
    }
    this.#ws = null;
    this.#session = null;
  }

  #startWatchdog() {
    this.#stopWatchdog();
    this.#watchdogTimer = setInterval(() => {
      // Only requests actively awaiting peer progress (response head, buffered
      // fetch body, active fetchStream pull, or upload hack credit) count;
      // compare against max(lastFrameAt, waitingSince) so resuming a paused
      // stream gets a fresh idleTimeoutMs window.
      const now = Date.now();
      const idleMs = this.#opts.idleTimeoutMs ?? 45_000;
      let stalled = false;
      for (const p of this.#http.values()) {
        if (!p.headResolved || p.wakeUpload !== null || p.streamWaitingOnPeer) {
          if (now - Math.max(this.#lastFrameAt, p.waitingSince) > idleMs) {
            stalled = true;
            break;
          }
        }
      }
      if (!stalled) return;
      this.#fail("Tunnel went silent with a request pending");
      try {
        this.#ws?.close(); // a dead one never fires onclose: fail() already failed everything
      } catch {}
    }, 2_000);
  }

  #stopWatchdog() {
    if (this.#watchdogTimer) clearInterval(this.#watchdogTimer);
    this.#watchdogTimer = null;
  }

  #fail(message: string) {
    this.#stopWatchdog();
    this.#ackBatcher.clear();
    const ws = this.#ws;
    this.#detach();
    try {
      ws?.close();
    } catch {} // detached: no onclose double-report, and the reason above stands
    this.#rejectPending(new Error(message));
    for (const w of this.#readyWaiters) w.reject(new Error(message));
    this.#readyWaiters = [];
    this.#setState("error", message);
    this.#diag({ type: "failed", error: message, hint: failHint(message), byUser: this.#closedByUser, phase: this.#connectPhase });
  }

  #cancelEntryUpload(entry: PendingHttp) {
    entry.uploadAborted = true;
    entry.wakeUpload?.();
    entry.wakeUpload = null;
    const cancel = entry.cancelUpload;
    entry.cancelUpload = undefined;
    cancel?.();
  }

  #rejectPending(e: Error) {
    for (const [, p] of this.#http) {
      p.cleanupAbort?.();
      this.#cancelEntryUpload(p);
      if (p.headResolved) p.streamFail?.(e);
      p.reject(e);
    }
    this.#http.clear();
    for (const [, s] of this.#sockets) s._closed();
    this.#sockets.clear();
  }

  #handleClose(reason: string, code: number | null = null, closeReason: string | null = null) {
    this.#stopWatchdog();
    this.#ackBatcher.clear();
    this.#rejectPending(new Error(reason));
    for (const w of this.#readyWaiters) w.reject(new Error(reason));
    this.#readyWaiters = [];
    this.#setState(this.#closedByUser ? "closed" : "error", reason);
    this.#diag({
      type: "disconnect",
      code,
      reason: closeReason,
      error: reason,
      hint: closeHint(code, closeReason),
      lastedMs: this.#readyAt ? Date.now() - this.#readyAt : null,
      byUser: this.#closedByUser,
    });
  }

  #send(frame: any) {
    void this.#session?.sendFrame(frame).catch(() => {});
  }

  #trySendBinaryWs(id: string, data: string | Uint8Array): boolean {
    if (!this.#session || (this.#session.version ?? 1) < 2) return false;
    void this.#session.sendBinary(typeof data === "string" ? BIN.WTEXT : BIN.WBIN, id, data).catch(() => {});
    return true;
  }

  #onBinary(f: BinaryFrame) {
    this.#lastFrameAt = Date.now();
    if (f.kind === BIN.HCHUNK) {
      const p = this.#http.get(f.id);
      if (!p) return;
      const copy = new Uint8Array(f.data);
      if (p.streamEnqueue) {
        p.streamEnqueue(copy);
        p.enqueued += copy.byteLength;
      } else {
        p.chunks.push(copy);
        p.onChunk?.(copy);
        if ((this.#session?.version ?? 1) >= 2) this.#ackBatcher.add(f.id, copy.byteLength);
      }
      return;
    }
    if (f.kind === BIN.WBIN || f.kind === BIN.WTEXT) {
      const s = this.#sockets.get(f.id);
      if (!s) return;
      if (f.kind === BIN.WTEXT) s._message(this.#dec.decode(f.data));
      else s._message(new Uint8Array(f.data));
      if ((this.#session?.version ?? 1) >= 2) this.#ackBatcher.add(f.id, f.data.byteLength);
    }
  }

  #onFrame(f: any) {
    this.#lastFrameAt = Date.now();
    if (f.t === "hack") {
      const p = this.#http.get(String(f.id));
      const n = Number(f.n);
      if (p && n > 0) {
        p.credit = Math.min(BODY_WINDOW, p.credit + n);
        if (p.credit > 0) {
          p.wakeUpload?.();
          p.wakeUpload = null;
        }
      }
      return;
    }
    if (f.t === "hres" || f.t === "hchunk" || f.t === "hend" || f.t === "herr") {
      const id = String(f.id);
      const p = this.#http.get(id);
      if (!p) return;
      if (f.t === "hres") {
        p.status = f.status;
        p.headers = f.headers;
        p.onHeaders?.(f.status, f.headers);
        if (p.resolveHead && !p.headResolved) {
          p.headResolved = true;
          p.resolveHead({ status: p.status, headers: p.headers, body: p.readable! });
        }
      } else if (f.t === "hchunk") {
        const out = b64Decode(f.b);
        if (p.streamEnqueue) {
          p.streamEnqueue(out);
          p.enqueued += out.byteLength;
        } else {
          p.chunks.push(out);
          p.onChunk?.(out);
          if ((this.#session?.version ?? 1) >= 2) this.#ackBatcher.add(id, out.byteLength);
        }
      } else if (f.t === "hend") {
        this.#http.delete(id);
        p.cleanupAbort?.();
        this.#cancelEntryUpload(p);
        if (p.streamClose) p.streamClose();
        else p.resolve?.(new TunnelResponse(p.status ?? 0, p.headers ?? {}, p.chunks));
      } else {
        this.#http.delete(id);
        p.cleanupAbort?.();
        this.#cancelEntryUpload(p);
        const err = new Error(f.message);
        if (p.headResolved) p.streamFail?.(err);
        else p.reject(err);
      }
      return;
    }
    if (f.t === "wopened") {
      const s = this.#sockets.get(String(f.id));
      s?._opened();
      return;
    }
    if (f.t === "wmsg") {
      const s = this.#sockets.get(String(f.id));
      if (!s) return;
      if (typeof f.s === "string") s._message(f.s);
      else if (typeof f.b === "string") s._message(b64Decode(f.b));
      return;
    }
    if (f.t === "wclose") {
      const s = this.#sockets.get(String(f.id));
      if (s) {
        this.#sockets.delete(String(f.id));
        s._closed();
      }
      return;
    }
    if (f.t === "werr") {
      const s = this.#sockets.get(String(f.id));
      if (s) {
        this.#sockets.delete(String(f.id));
        s._error(f.message);
      }
    }
  }

  /** fetch()-alike over the tunnel. Returns status/headers/body (bodies are
   *  reassembled from hchunk frames). On v2 tunnels, large or ReadableStream
   *  request bodies stream automatically in HBODY frames with `hack` windowing. */
  async fetch(path: string, init: TunnelFetchInit = {}): Promise<TunnelResponse> {
    return (await this.#request(path, init, false)) as TunnelResponse;
  }

  /** Streaming fetch() over the tunnel. Resolves as soon as response headers
   *  arrive; `body` is a live `ReadableStream<Uint8Array>` with per-stream
   *  downstream `ack` flow control on v2 tunnels. */
  async fetchStream(path: string, init: TunnelFetchInit = {}): Promise<TunnelStreamResponse> {
    return (await this.#request(path, init, true)) as TunnelStreamResponse;
  }

  async #request(path: string, init: TunnelFetchInit, streamResponse: boolean): Promise<TunnelResponse | TunnelStreamResponse> {
    await this.ready();
    const reqEpoch = this.#epoch;
    // the await can resume after a close()/fail() already drained everything:
    // a request registered past that point would never be answered
    if (this.#state === "closed" || this.#state === "error") throw new Error("Tunnel closed");
    const signal = init.signal;
    if (signal?.aborted) {
      if (init.body instanceof ReadableStream) void init.body.cancel().catch(() => {});
      throw new Error("aborted");
    }

    const id = `h${Math.random().toString(36).slice(2)}`;
    const method = (init.method ?? "GET").toUpperCase();
    const hasBody = init.body != null && method !== "GET" && method !== "HEAD";
    let bodyBytes: Uint8Array | null = null;
    if (hasBody && !(init.body instanceof ReadableStream)) {
      bodyBytes = typeof init.body === "string" ? this.#enc.encode(init.body) : init.body!;
    }

    const self = this;
    let entry!: PendingHttp;
    const p = new Promise<TunnelResponse | TunnelStreamResponse>((resolve, reject) => {
      entry = {
        resolve: streamResponse ? undefined : (resolve as (r: TunnelResponse) => void),
        reject,
        resolveHead: streamResponse ? (resolve as (r: TunnelStreamResponse) => void) : undefined,
        headResolved: false,
        status: 0,
        headers: {},
        chunks: [],
        onChunk: init.onChunk,
        onHeaders: init.onHeaders,
        requestSent: false,
        credit: BODY_WINDOW,
        wakeUpload: null,
        uploadAborted: false,
        streamWaitingOnPeer: false,
        waitingSince: Date.now(),
        enqueued: 0,
        acked: 0,
      };

      if (streamResponse) {
        const setWaiting = (want: boolean) => {
          if (want && !entry.streamWaitingOnPeer) entry.waitingSince = Date.now();
          entry.streamWaitingOnPeer = want;
        };
        entry.readable = new ReadableStream<Uint8Array>(
          {
            start(controller) {
              entry.streamEnqueue = (chunk) => {
                try {
                  controller.enqueue(chunk);
                  setWaiting((controller.desiredSize ?? 0) > 0);
                } catch {}
              };
              entry.streamClose = () => {
                setWaiting(false);
                try {
                  controller.close();
                } catch {}
              };
              entry.streamFail = (err) => {
                setWaiting(false);
                try {
                  controller.error(err);
                } catch {}
              };
            },
            pull(controller) {
              setWaiting((controller.desiredSize ?? 0) > 0);
              if ((self.#session?.version ?? 1) < 2) return;
              const queued = Math.max(0, STREAM_QUEUE_MARK - (controller.desiredSize ?? STREAM_QUEUE_MARK));
              const delivered = entry.enqueued - queued;
              if (delivered > entry.acked && self.#http.get(id) === entry) {
                self.#ackBatcher.add(id, delivered - entry.acked);
                entry.acked = delivered;
              }
            },
            cancel() {
              setWaiting(false);
              if (!self.#http.delete(id)) return;
              entry.cleanupAbort?.();
              self.#cancelEntryUpload(entry);
              if (entry.requestSent) self.#send({ t: "hcancel", id });
            },
          },
          { highWaterMark: STREAM_QUEUE_MARK, size: (chunk) => chunk.byteLength },
        );
      }

      if (signal) {
        const onAbort = () => {
          if (!this.#http.delete(id)) return; // already settled by a frame
          this.#cancelEntryUpload(entry);
          if (entry.requestSent) this.#send({ t: "hcancel", id });
          const err = new Error("aborted");
          if (entry.headResolved) entry.streamFail?.(err);
          else entry.reject(err);
        };
        signal.addEventListener("abort", onAbort, { once: true });
        entry.cleanupAbort = () => signal.removeEventListener("abort", onAbort);
        const origResolve = entry.resolve;
        const origReject = entry.reject;
        if (origResolve) {
          entry.resolve = (v) => {
            entry.cleanupAbort?.();
            origResolve(v);
          };
        }
        entry.reject = (e) => {
          entry.cleanupAbort?.();
          origReject(e);
        };
      }
      this.#http.set(id, entry);
    });

    void this.#dispatchRequest(id, reqEpoch, method, path, init, hasBody, bodyBytes, entry).catch((e) => {
      if (this.#http.delete(id)) {
        entry.cleanupAbort?.();
        this.#cancelEntryUpload(entry);
        if (entry.requestSent) this.#send({ t: "hcancel", id });
        const err = e instanceof Error ? e : new Error(String(e));
        if (entry.headResolved) entry.streamFail?.(err);
        else entry.reject(err);
      }
    });
    return p;
  }

  async #dispatchRequest(
    id: string,
    reqEpoch: number,
    method: string,
    path: string,
    init: TunnelFetchInit,
    hasBody: boolean,
    bodyBytes: Uint8Array | null,
    entry: PendingHttp,
  ) {
    const alive = () =>
      this.#epoch === reqEpoch &&
      this.#state === "ready" &&
      this.#http.get(id) === entry &&
      !entry.uploadAborted;

    if (!alive()) {
      if (init.body instanceof ReadableStream) void init.body.cancel().catch(() => {});
      return;
    }

    if (
      hasBody &&
      this.#session!.version === null &&
      (init.body instanceof ReadableStream || (bodyBytes !== null && bodyBytes.byteLength > V1_BODY_INLINE_MAX))
    ) {
      await this.#session!.waitVersion(2_000);
      if (!alive()) {
        if (init.body instanceof ReadableStream) void init.body.cancel().catch(() => {});
        return;
      }
    }

    const useV2 = (this.#session!.version ?? 1) >= 2;
    const streamBody =
      hasBody &&
      (init.body instanceof ReadableStream || (bodyBytes !== null && bodyBytes.byteLength > V1_BODY_INLINE_MAX));
    if (hasBody && !(useV2 && streamBody)) {
      const bytes =
        bodyBytes ??
        (await readCancellableStream(
          init.body as ReadableStream<Uint8Array>,
          (fn) => {
            entry.cancelUpload = fn;
          },
          alive,
        ));
      if (!bytes || !alive()) return;
      entry.requestSent = true;
      this.#send({ t: "hreq", id, method, path, headers: init.headers ?? {}, b: b64u(bytes) });
      return;
    }

    if (hasBody && useV2 && streamBody) {
      entry.requestSent = true;
      this.#send({ t: "hreq", id, method, path, headers: init.headers ?? {}, stream: true });
      await this.#pumpUpload(id, reqEpoch, entry, bodyBytes ?? (init.body as ReadableStream<Uint8Array>));
      return;
    }

    entry.requestSent = true;
    this.#send({ t: "hreq", id, method, path, headers: init.headers ?? {} });
  }

  async #pumpUpload(id: string, reqEpoch: number, entry: PendingHttp, source: Uint8Array | ReadableStream<Uint8Array>) {
    const live = () =>
      this.#epoch === reqEpoch &&
      this.#state === "ready" &&
      this.#http.get(id) === entry &&
      !entry.uploadAborted;

    const sendBytes = async (buf: Uint8Array): Promise<boolean> => {
      let off = 0;
      while (off < buf.byteLength) {
        while (entry.credit <= 0 && live()) {
          entry.waitingSince = Date.now();
          await new Promise<void>((resolve) => {
            entry.wakeUpload = resolve;
          });
        }
        if (!live()) return false;
        const take = Math.min(buf.byteLength - off, BODY_SLICE, entry.credit);
        const slice = buf.subarray(off, off + take);
        off += take;
        entry.credit -= slice.byteLength;
        await this.#session?.sendBinary(BIN.HBODY, id, slice);
      }
      return true;
    };

    if (source instanceof Uint8Array) {
      if (!(await sendBytes(source))) return;
    } else {
      const reader = source.getReader();
      entry.cancelUpload = () => {
        void reader.cancel().catch(() => {});
      };
      try {
        for (;;) {
          if (!live()) {
            await reader.cancel().catch(() => {});
            return;
          }
          const { done, value } = await reader.read();
          if (done) break;
          if (!live()) {
            await reader.cancel().catch(() => {});
            return;
          }
          if (!(await sendBytes(value))) {
            await reader.cancel().catch(() => {});
            return;
          }
        }
      } finally {
        entry.cancelUpload = undefined;
        reader.releaseLock();
      }
    }
    if (live()) this.#send({ t: "hreqend", id });
  }

  /** Open a WebSocket-like stream over the tunnel to ws://127.0.0.1:<port><path>.
   *  Resolves once the agent confirms the local socket is open. */
  async openSocket(path: string): Promise<TunnelWebSocket> {
    await this.ready();
    // same resume-after-close race as fetch(): never register past a teardown
    if (this.#state === "closed" || this.#state === "error") throw new Error("Tunnel closed");
    const id = `w${Math.random().toString(36).slice(2)}`;
    const sock = new TunnelWebSocket(
      (f) => this.#send(f),
      (sockId, data) => this.#trySendBinaryWs(sockId, data),
    );
    this.#sockets.set(id, sock);
    sock._attach(id);
    const opened = new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        // take it out of the map: a timed-out open must not sit in #sockets
        // forever (the app would keep a zombie reference; and anything that
        // counts open sockets would count a dead one)
        this.#sockets.delete(id);
        sock._closed();
        reject(new Error("tunnel ws open timeout"));
      }, 15_000);
      sock.addEventListener("open", () => {
        clearTimeout(timer);
        resolve();
      });
      sock.addEventListener("error", (e: unknown) => {
        clearTimeout(timer);
        this.#sockets.delete(id);
        reject(new Error(String(e)));
      });
    });
    this.#send({ t: "wopen", id, path });
    await opened;
    return sock;
  }
}
