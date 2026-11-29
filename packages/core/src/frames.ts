// Tunnel frame types (§4 of PROTOCOL.md). Tag values match Alma's wire format.

export type ClientFrame =
  | { t: "hreq"; id: string; method: string; path: string; headers: Record<string, string>; b?: string; stream?: boolean }
  | { t: "hreqend"; id: string }
  | { t: "hcancel"; id: string }
  | { t: "ack"; id: string; n: number }
  | { t: "wopen"; id: string; path: string }
  | { t: "wmsg"; id: string; s?: string; b?: string }
  | { t: "wclose"; id: string; code?: number; reason?: string };

export type AgentFrame =
  | { t: "hres"; id: string; status: number; headers: Record<string, string> }
  | { t: "hchunk"; id: string; b: string }
  | { t: "hack"; id: string; n: number }
  | { t: "hend"; id: string }
  | { t: "herr"; id: string; message: string }
  | { t: "wopened"; id: string }
  | { t: "wmsg"; id: string; s?: string; b?: string }
  | { t: "wclose"; id: string; code?: number; reason?: string }
  | { t: "werr"; id: string; message: string };

export const E2E_PATH = "/__alma_e2e__";

/** Highest agent ↔ relay protocol this kit speaks (PROTOCOL.md §3.1). Sent as
 *  `proto` in `register`; the relay answers the version both sides support. */
export const RELAY_PROTOCOL_VERSION = 2;

/** Highest phone ↔ agent tunnel version this kit speaks (PROTOCOL.md §4.1).
 *  Announced in the first encrypted frame (`{t:"hello", v}`) of a session. */
export const TUNNEL_VERSION = 2;

/** Binary frame kinds for both relay protocol 2 and tunnel v2.
 *  Wire layout: `[kind: u8][idLen: u8][id: UTF-8][payload]`. */
export const BIN = Object.freeze({
  HCHUNK: 1, // agent -> client: response body bytes
  HBODY: 2,  // client -> agent: request body bytes
  WBIN: 3,   // both: binary WebSocket message
  WTEXT: 4,  // both: UTF-8 text WebSocket message
});

export interface BinaryFrame {
  kind: number;
  id: string;
  data: Uint8Array;
}

/** Largest request body slice per HBODY frame (tunnel v2). */
export const BODY_SLICE = 64 * 1024;
/** Request body bytes the client may send ahead of the agent's `hack`s. */
export const BODY_WINDOW = 1024 * 1024;
/** Downstream response/WS bytes the agent may send ahead of the client's `ack`s. */
export const STREAM_WINDOW = 1024 * 1024;
/** Requests larger than this wait briefly for v2 tunnel version negotiation so they can stream. */
export const V1_BODY_INLINE_MAX = 512 * 1024;

const ACK_EAGER = 64 * 1024;
const ACK_DELAY_MS = 5;

const te = new TextEncoder();
const td = new TextDecoder("utf-8", { ignoreBOM: true });

export function encodeBinaryFrame(kind: number, id: string, payload: Uint8Array | string): Uint8Array {
  const idBytes = te.encode(String(id));
  if (idBytes.length > 255) throw new Error("frame id too long");
  const bytes = typeof payload === "string" ? te.encode(payload) : payload;
  const out = new Uint8Array(2 + idBytes.length + bytes.length);
  out[0] = kind;
  out[1] = idBytes.length;
  out.set(idBytes, 2);
  out.set(bytes, 2 + idBytes.length);
  return out;
}

export function decodeBinaryFrame(bytes: Uint8Array): BinaryFrame | null {
  if (bytes.length < 2) return null;
  const idLen = bytes[1];
  if (bytes.length < 2 + idLen) return null;
  return {
    kind: bytes[0],
    id: td.decode(bytes.subarray(2, 2 + idLen)),
    data: bytes.subarray(2 + idLen),
  };
}

/** Coalesces `ack` / `hack` credit updates per stream (eager at 64 KiB, else 5 ms). */
export class AckBatcher {
  #send: (id: string, n: number) => void;
  #owed = new Map<string, number>();
  #timer: ReturnType<typeof setTimeout> | null = null;

  constructor(send: (id: string, n: number) => void) {
    this.#send = send;
  }

  add(id: string, n: number) {
    if (!(n > 0)) return;
    const total = (this.#owed.get(id) ?? 0) + n;
    if (total >= ACK_EAGER) {
      this.#owed.delete(id);
      this.#send(id, total);
      return;
    }
    this.#owed.set(id, total);
    if (this.#timer === null) {
      this.#timer = setTimeout(() => this.flush(), ACK_DELAY_MS);
    }
  }

  flush() {
    if (this.#timer !== null) {
      clearTimeout(this.#timer);
      this.#timer = null;
    }
    const entries = [...this.#owed];
    this.#owed.clear();
    for (const [id, n] of entries) this.#send(id, n);
  }

  clear() {
    if (this.#timer !== null) {
      clearTimeout(this.#timer);
      this.#timer = null;
    }
    this.#owed.clear();
  }
}

/** WebSocket close codes a server/peer may legally pass to `ws.close(code, reason)`. */
export function sanitizeCloseCode(code: unknown): number {
  const n = Number(code);
  return Number.isInteger(n) && (n === 1000 || (n >= 3000 && n <= 4999)) ? n : 1000;
}

/** Truncates a close reason to at most 120 UTF-8 bytes without splitting codepoints. */
export function sanitizeCloseReason(reason: unknown): string {
  const s = String(reason ?? "");
  let out = "";
  let bytes = 0;
  for (const ch of s) {
    const n = te.encode(ch).length;
    if (bytes + n > 120) break;
    out += ch;
    bytes += n;
  }
  return out;
}

/** Generate a 256-bit pairing code, base64url (same width as Alma's wy()). */
export function generateCode(): string {
  const bytes = new Uint8Array(32);
  crypto.getRandomValues(bytes);
  let s = "";
  for (let i = 0; i < bytes.length; i++) s += String.fromCharCode(bytes[i]);
  return btoa(s).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
