// E2ESession — the 3-step PAKE-style handshake + encrypted frame exchange.
// Ported from Alma's Ng class (bundled main.js:11777-11851).
// Transport-agnostic: `send` gets JSON strings (handshake) or raw ciphertext
// bytes (post-handshake); onMessage accepts either. Serialization is internal
// so out-of-order arrivals can't interleave crypto ops.

import { b64uDecode, b64uEncode, deriveSessionKeys, generateEphemeral, GcmStream, timingSafeEqual } from "./crypto.ts";
import { decodeBinaryFrame, encodeBinaryFrame, TUNNEL_VERSION } from "./frames.ts";
import type { BinaryFrame } from "./frames.ts";

export type E2ERole = "initiator" | "responder";

export interface E2ESessionOpts {
  role: E2ERole;
  code: string;
  send: (data: string | Uint8Array) => void;
  onReady: () => void;
  onFrame: (frame: unknown) => void;
  onBinary?: (frame: BinaryFrame) => void;
  onError: (message: string) => void;
  /** Tunnel version to announce (default TUNNEL_VERSION). Tests override it. */
  version?: number;
}

export class E2ESession {
  #role: E2ERole;
  #code: string;
  #send: (data: string | Uint8Array) => void;
  #onReady: () => void;
  #onFrame: (frame: unknown) => void;
  #onBinary?: (frame: BinaryFrame) => void;
  #onError: (message: string) => void;
  #version: number;
  #peerVersion: number | null = null;
  #versionWaiters: ((v: number) => void)[] = [];
  #eph: Awaited<ReturnType<typeof generateEphemeral>> | null = null;
  #myNonce = crypto.getRandomValues(new Uint8Array(16));
  #keys: Awaited<ReturnType<typeof deriveSessionKeys>> | null = null;
  #sendStream: GcmStream | null = null;
  #recvStream: GcmStream | null = null;
  #state: "init" | "await-hi" | "await-ok" | "ready" | "failed" = "init";
  #outbox: unknown[] = [];
  #outgoing: Promise<void> = Promise.resolve();
  #incoming: Promise<void> = Promise.resolve();
  #enc = new TextEncoder();
  #dec = new TextDecoder("utf-8", { ignoreBOM: true });

  constructor(opts: E2ESessionOpts) {
    this.#role = opts.role;
    this.#code = opts.code;
    this.#send = opts.send;
    this.#onReady = opts.onReady;
    this.#onFrame = opts.onFrame;
    this.#onBinary = opts.onBinary;
    this.#onError = opts.onError;
    // Callers that omit `onBinary` only speak JSON v1; advertising v2 without
    // a binary handler would cause the peer to emit binary frames that drop.
    this.#version = opts.version ?? (opts.onBinary ? TUNNEL_VERSION : 1);
  }

  async start() {
    if (this.#role !== "initiator") return;
    this.#eph = await generateEphemeral();
    this.#state = "await-hi";
    this.#send(JSON.stringify({ t: "hi", epk: b64uEncode(this.#eph.publicKeyRaw), n: b64uEncode(this.#myNonce) }));
  }

  isReady(): boolean {
    return this.#state === "ready";
  }

  /** The peer's announced tunnel version: null until its first encrypted
   *  frame arrives; 1 if that frame wasn't a `hello` (a v1 peer). */
  get peerVersion(): number | null {
    return this.#peerVersion;
  }

  /** The tunnel version both ends support, or null while it is still unknown.
   *  Until it is known, behave as v1 (PROTOCOL.md §4.1). */
  get version(): number | null {
    return this.#peerVersion === null ? null : Math.min(this.#version, this.#peerVersion);
  }

  /** Waits briefly for the peer's encrypted `hello` to resolve the tunnel
   *  version, falling back to 1 on timeout (for legacy peers that send no `hello`). */
  waitVersion(timeoutMs = 2_000): Promise<number> {
    const v = this.version;
    if (v !== null) return Promise.resolve(v);
    if (this.#state === "failed") return Promise.resolve(1);
    return new Promise((resolve) => {
      let done = false;
      const timer = setTimeout(() => {
        if (done) return;
        done = true;
        const idx = this.#versionWaiters.indexOf(onResolved);
        if (idx >= 0) this.#versionWaiters.splice(idx, 1);
        resolve(this.version ?? 1);
      }, timeoutMs);
      const onResolved = (resolved: number) => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        resolve(resolved);
      };
      this.#versionWaiters.push(onResolved);
    });
  }

  #setPeerVersion(v: number) {
    this.#peerVersion = v;
    const resolved = Math.min(this.#version, v);
    const waiters = this.#versionWaiters;
    this.#versionWaiters = [];
    for (const w of waiters) w(resolved);
  }

  /** Queue a JSON frame; flushes once the handshake completes. Order is preserved. */
  sendFrame(frame: unknown): Promise<void> {
    if (this.#state === "failed") return Promise.resolve();
    if (this.#state !== "ready" || !this.#sendStream) {
      this.#outbox.push(frame);
      return Promise.resolve();
    }
    return this.#enqueueSeal(() => this.#enc.encode(JSON.stringify(frame)));
  }

  /** Queue a binary frame (`[kind: u8][idLen: u8][id][payload]`) directly inside AES-GCM.
   *  Waits until peer capability is negotiated and rejects if the peer speaks v1. */
  sendBinary(kind: number, id: string, payload: Uint8Array | string): Promise<void> {
    const raw = encodeBinaryFrame(kind, id, payload);
    if (this.#state === "failed") return Promise.reject(new Error("E2E session failed"));
    const p = this.#outgoing.then(async () => {
      const v = this.version ?? (await this.waitVersion(2_000));
      if (this.#state === "failed" || !this.#sendStream) throw new Error("E2E session failed");
      if (v < 2) throw new RangeError("Peer negotiated tunnel v1; binary frames require v2");
      const wire = await this.#sendStream.seal(raw);
      this.#send(wire);
    });
    this.#outgoing = p.catch((e) => {
      if (!(e instanceof RangeError)) this.#fail(e instanceof Error ? e.message : String(e));
    });
    return p;
  }

  #enqueueSeal(buildPlaintext: () => Uint8Array): Promise<void> {
    const p = this.#outgoing.then(async () => {
      if (this.#state === "failed" || !this.#sendStream) throw new Error("E2E session failed");
      const wire = await this.#sendStream.seal(buildPlaintext());
      this.#send(wire);
    });
    this.#outgoing = p.catch((e) => this.#fail(e instanceof Error ? e.message : String(e)));
    return p;
  }

  /** Feed one transport message (string = handshake JSON, bytes = ciphertext). */
  onMessage(data: string | Uint8Array): Promise<void> {
    this.#incoming = this.#incoming.then(() => this.#consume(data)).catch(() => {});
    return this.#incoming;
  }

  async #consume(data: string | Uint8Array) {
    if (this.#state === "failed") return;
    try {
      if (typeof data === "string") {
        await this.#onHandshake(JSON.parse(data));
      } else {
        if (!this.#recvStream) return;
        const plain = await this.#recvStream.open(data);
        if (plain.length > 0 && plain[0] >= 1 && plain[0] <= 4) {
          if (this.#peerVersion === null) this.#setPeerVersion(2);
          const decoded = decodeBinaryFrame(plain);
          if (!decoded) throw new Error("Malformed E2E binary frame");
          if (!this.#onBinary) throw new Error("Received binary E2E frame without onBinary handler");
          this.#onBinary(decoded);
          return;
        }
        const frame = JSON.parse(this.#dec.decode(plain));
        // The peer's first encrypted frame tells us its version: a `hello`
        // (consumed here), or anything else from a v1 peer that sends none.
        // It is encrypted and counter-bound, so a relay can't strip or
        // forge it to downgrade the session.
        if (this.#peerVersion === null) {
          if (frame?.t === "hello") {
            const v = Number(frame.v);
            this.#setPeerVersion(Number.isInteger(v) && v >= 1 ? v : 1);
            return;
          }
          this.#setPeerVersion(1);
        }
        this.#onFrame(frame);
      }
    } catch (e) {
      this.#fail(e instanceof Error ? e.message : String(e));
    }
  }

  async #onHandshake(msg: any) {
    // Responder receives hi -> derive keys, reply with hi + confirmResponder.
    if (this.#role === "responder" && msg.t === "hi" && this.#state === "init") {
      const peerPub = b64uDecode(String(msg.epk));
      const peerNonce = b64uDecode(String(msg.n));
      this.#eph = await generateEphemeral();
      this.#keys = await deriveSessionKeys({
        privateKey: this.#eph.privateKey,
        peerPublicKeyRaw: peerPub,
        code: this.#code,
        initiatorPublicKeyRaw: peerPub,
        responderPublicKeyRaw: this.#eph.publicKeyRaw,
        initiatorNonce: peerNonce,
        responderNonce: this.#myNonce,
      });
      this.#state = "await-ok";
      this.#send(
        JSON.stringify({
          t: "hi",
          epk: b64uEncode(this.#eph.publicKeyRaw),
          n: b64uEncode(this.#myNonce),
          cr: b64uEncode(this.#keys.confirmResponder),
        }),
      );
      return;
    }
    // Initiator receives hi -> verify confirmResponder, send confirmInitiator.
    if (this.#role === "initiator" && msg.t === "hi" && this.#state === "await-hi") {
      const peerPub = b64uDecode(String(msg.epk));
      const peerNonce = b64uDecode(String(msg.n));
      this.#keys = await deriveSessionKeys({
        privateKey: this.#eph!.privateKey,
        peerPublicKeyRaw: peerPub,
        code: this.#code,
        initiatorPublicKeyRaw: this.#eph!.publicKeyRaw,
        responderPublicKeyRaw: peerPub,
        initiatorNonce: this.#myNonce,
        responderNonce: peerNonce,
      });
      if (!timingSafeEqual(b64uDecode(String(msg.cr)), this.#keys.confirmResponder)) {
        this.#send(JSON.stringify({ t: "err", message: "auth-failed" }));
        this.#fail("Handshake authentication failed (wrong code or man-in-the-middle)");
        return;
      }
      this.#send(JSON.stringify({ t: "ok", ci: b64uEncode(this.#keys.confirmInitiator) }));
      this.#sendStream = new GcmStream(this.#keys.c2s);
      this.#recvStream = new GcmStream(this.#keys.s2c);
      await this.#markReady();
      return;
    }
    // Responder receives ok -> verify confirmInitiator.
    if (this.#role === "responder" && msg.t === "ok" && this.#state === "await-ok") {
      if (!timingSafeEqual(b64uDecode(String(msg.ci)), this.#keys!.confirmInitiator)) {
        this.#send(JSON.stringify({ t: "err", message: "auth-failed" }));
        this.#fail("Handshake authentication failed (wrong code or man-in-the-middle)");
        return;
      }
      this.#sendStream = new GcmStream(this.#keys!.s2c);
      this.#recvStream = new GcmStream(this.#keys!.c2s);
      await this.#markReady();
      return;
    }
    if (msg.t === "err") this.#fail(`Peer rejected handshake: ${String(msg.message || "unknown")}`);
  }

  async #markReady() {
    this.#state = "ready";
    const pending = this.#outbox;
    this.#outbox = [];
    // Always the first encrypted frame of the session, followed by any queued
    // pre-ready frames, queued before onReady() runs so order is strict FIFO.
    void this.sendFrame({ t: "hello", v: this.#version });
    for (const item of pending) void this.sendFrame(item);
    this.#onReady();
  }

  #fail(message: string) {
    if (this.#state !== "failed") {
      this.#state = "failed";
      const waiters = this.#versionWaiters;
      this.#versionWaiters = [];
      for (const w of waiters) w(this.version ?? 1);
      this.#onError(message);
    }
  }
}
