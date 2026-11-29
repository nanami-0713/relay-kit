// relay-e2e/v1 relay server for Cloudflare Workers.
// Behavior spec: PROTOCOL.md §3-§5. The server is a blind byte pump:
// it routes by sha256(routingToken), assigns tunnel ids, wraps/unwraps
// tunnel frames, and never sees plaintext (E2E is enforced by path design).
//
// Sockets use the WebSocket Hibernation API: the isolate is evicted while
// connections stay open, so idle duration bills ~zero. (With plain
// ws.accept() the always-on agent sockets pinned their DOs in memory 24/7
// — 2 x 86,400s x 0.125GB = 21.6k GB-s/day against the 13k free tier.)
// Per-socket state therefore lives in the socket attachment (role, tunnel
// id, deadlines) and in storage (early/parked buffers), never in closures —
// those die with the isolate.

export interface Env {
  RELAY_ROOM: DurableObjectNamespace;
  /** Optional shared secret (`wrangler secret put RELAY_REGISTRATION_KEY`).
   *  When set, an agent's `register` must carry it as `key` (PROTOCOL.md §3);
   *  unset = open relay, as before. */
  RELAY_REGISTRATION_KEY?: string;
  /** Optional cap on the agent ↔ relay protocol offered (a kill switch for a
   *  newer protocol that misbehaves). Default: the newest this relay speaks. */
  RELAY_PROTOCOL?: string;
  /** Optional grace window (ms) to keep open phone sockets parked when a
   *  resumable agent disconnects unexpectedly. Default: 30000. */
  RESUME_GRACE_MS?: string;
  /** Optional Durable Object region hint (e.g. "apac", "enam", "weur") to pin
   *  new rooms near the phone when the desktop connects via a distant proxy. */
  LOCATION_HINT?: string;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { ignoreBOM: true });

// Reported by /healthz. Bump together with the package versions on release.
const RELAY_VERSION = "0.2.5";
// Newest agent ↔ relay protocol this relay speaks (PROTOCOL.md §3.1).
const RELAY_PROTOCOL = 2;

const BIN_WBIN = 3;
const BIN_WTEXT = 4;

function maxProtocol(env: Env): number {
  const cap = Number(env.RELAY_PROTOCOL);
  return Number.isInteger(cap) && cap >= 1 ? Math.min(cap, RELAY_PROTOCOL) : RELAY_PROTOCOL;
}

function resumeGraceMs(env: Env): number {
  const n = Number(env.RESUME_GRACE_MS);
  return env.RESUME_GRACE_MS !== undefined && env.RESUME_GRACE_MS !== "" && Number.isFinite(n) && n >= 0 ? n : 30_000;
}

function roomStub(env: Env, th: string): DurableObjectStub {
  const id = env.RELAY_ROOM.idFromName(th);
  const hint = env.LOCATION_HINT?.trim();
  return hint ? env.RELAY_ROOM.get(id, { locationHint: hint as DurableObjectLocationHint }) : env.RELAY_ROOM.get(id);
}

async function sha256Hex(s: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", encoder.encode(s));
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
}

// Constant-time key check. Hashing first makes both sides the same length,
// so neither the comparison nor an early length mismatch leaks anything.
async function keyMatches(given: unknown, expected: string): Promise<boolean> {
  if (typeof given !== "string") return false;
  const [a, b] = await Promise.all([
    crypto.subtle.digest("SHA-256", encoder.encode(given)),
    crypto.subtle.digest("SHA-256", encoder.encode(expected)),
  ]);
  const x = new Uint8Array(a);
  const y = new Uint8Array(b);
  let diff = 0;
  for (let i = 0; i < x.length; i++) diff |= x[i] ^ y[i];
  return diff === 0;
}

function b64ToArrayBuffer(b64: string): ArrayBuffer {
  const bin = atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out.buffer;
}

function abToB64(buf: ArrayBuffer): string {
  const bytes = new Uint8Array(buf);
  let s = "";
  for (let i = 0; i < bytes.length; i += 32768) s += String.fromCharCode(...bytes.subarray(i, i + 32768));
  return btoa(s);
}

function b64ByteLength(b64: string): number {
  const len = b64.length;
  if (len === 0) return 0;
  const pad = b64.endsWith("==") ? 2 : b64.endsWith("=") ? 1 : 0;
  return Math.floor((len * 3) / 4) - pad;
}

function storedFrameBytes(f: StoredFrame): number {
  return f.s !== undefined ? encoder.encode(f.s).byteLength : f.b !== undefined ? b64ByteLength(f.b) : 0;
}

function encodeBinaryFrame(kind: number, id: string, payload: Uint8Array): Uint8Array {
  const idBytes = encoder.encode(id);
  if (idBytes.length > 255) throw new Error("frame id too long");
  const out = new Uint8Array(2 + idBytes.length + payload.byteLength);
  out[0] = kind;
  out[1] = idBytes.length;
  out.set(idBytes, 2);
  out.set(payload, 2 + idBytes.length);
  return out;
}

function decodeBinaryFrame(bytes: Uint8Array): { kind: number; id: string; data: Uint8Array } | null {
  if (bytes.length < 2) return null;
  const idLen = bytes[1];
  if (bytes.length < 2 + idLen) return null;
  return {
    kind: bytes[0],
    id: decoder.decode(bytes.subarray(2, 2 + idLen)),
    data: bytes.subarray(2 + idLen),
  };
}

function sanitizeCloseCode(code: unknown): number {
  const n = Number(code);
  return Number.isInteger(n) && (n === 1000 || (n >= 3000 && n <= 4999)) ? n : 1000;
}

function sanitizeCloseReason(reason: unknown): string {
  const s = String(reason ?? "");
  let out = "";
  let bytes = 0;
  for (const ch of s) {
    const n = encoder.encode(ch).length;
    if (bytes + n > 120) break;
    out += ch;
    bytes += n;
  }
  return out;
}

const NO_AGENT_TIMEOUT_MS = 60_000;
// An agent socket must send `register` this soon after connecting (an
// honest agent sends it on open). Bounds sockets that never authenticate.
const REGISTER_TIMEOUT_MS = 10_000;
// Concurrent phone sockets per pairing. Every phone that gets a tunnel makes
// the agent spin up an E2E responder; a legit pairing uses a handful.
const MAX_PHONES_PER_ROOM = 256;
// A pending phone's buffered frames live at this storage key. Early frames
// are the E2E handshake (3 tiny JSON messages, <1 KB total), so these caps
// are ~64x headroom for a legit client — and a hard ceiling for a hostile
// one: without the byte cap, 256 x 1 MiB frames could pin ~256 MB of DO
// storage per room on a public relay.
const EARLY = (pid: string) => `early:${pid}`;
const EARLY_MAX_FRAMES = 256;
const EARLY_MAX_BYTES = 64 * 1024;
// Parked phone messages buffered while a resumable agent is temporarily away.
const PARK = (id: string) => `park:${id}`;
const PARK_MAX_FRAMES = 256;
const PARK_MAX_BYTES = 256 * 1024;

type StoredFrame = { s?: string; b?: string };

// Attachments (<= ~150B, well under the 2KiB cap).
interface AgentAtt {
  role: "agent";
  reg: boolean;
  proto?: number;
  resumable?: boolean;
  deadline?: number | null;
}
interface PhoneAtt {
  role: "phone";
  id: string | null;
  pid: string;
  deadline: number | null;
  parkDeadline?: number | null;
  closing?: boolean;
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === "/healthz") {
      return Response.json({ ok: true, edition: "workers", version: RELAY_VERSION, protocol: maxProtocol(env) });
    }

    // Desktop agent registration. The original request is forwarded verbatim:
    // stub.fetch() must carry the Upgrade header for the WS handshake to
    // survive the hop into the Durable Object.
    if (url.pathname === "/agent") {
      const th = url.searchParams.get("th") ?? "";
      if (!/^[0-9a-f]{64}$/.test(th)) return new Response("bad token hash", { status: 400 });
      return roomStub(env, th).fetch(request);
    }

    // Phone E2E connection. Same verbatim-forward rule; the DO identifies
    // the role from the pathname.
    const m = url.pathname.match(/^\/c\/([A-Za-z0-9_-]{16,64})\/__alma_e2e__\/?$/);
    if (m) {
      const th = await sha256Hex(m[1]);
      return roomStub(env, th).fetch(request);
    }

    return new Response("not found", { status: 404 });
  },
};

export class RelayRoom implements DurableObject {
  #state: DurableObjectState;
  #env: Env;
  // tunnel id -> phone ws. Pure cache of the phone attachments (which are
  // the source of truth); rebuilt by scanning on a miss.
  #phones = new Map<string, WebSocket>();

  constructor(state: DurableObjectState, env: Env) {
    this.#state = state;
    this.#env = env;
  }

  async fetch(request: Request): Promise<Response> {
    if (request.headers.get("Upgrade") !== "websocket") return new Response("expected websocket", { status: 426 });
    const url = new URL(request.url);
    if (url.pathname.startsWith("/c/")) {
      const activePhones = this.#state.getWebSockets("phone").filter((w) => {
        const pa = w.deserializeAttachment() as PhoneAtt | undefined;
        return !pa?.closing;
      }).length;
      if (activePhones >= MAX_PHONES_PER_ROOM) {
        return new Response("too many connections for this pairing", { status: 503 });
      }
    }
    const [client, server] = Object.values(new WebSocketPair());
    if (url.pathname === "/agent") {
      // Registered only on the "register" frame, not on connect.
      server.serializeAttachment({ role: "agent", reg: false, deadline: Date.now() + REGISTER_TIMEOUT_MS } as AgentAtt);
      this.#state.acceptWebSocket(server, ["agent"]);
      await this.#armAlarm();
    } else if (url.pathname.startsWith("/c/")) {
      // Decide the phone's fate synchronously — no awaits before the
      // attachment is in place, so the first frame can never race it.
      const agent = this.#agentSocket();
      const att: PhoneAtt = agent
        ? { role: "phone", id: crypto.randomUUID(), pid: crypto.randomUUID(), deadline: null, parkDeadline: null }
        : { role: "phone", id: null, pid: crypto.randomUUID(), deadline: Date.now() + NO_AGENT_TIMEOUT_MS, parkDeadline: null };
      server.serializeAttachment(att);
      this.#state.acceptWebSocket(server, ["phone"]);
      if (att.id && agent) {
        // wopen must precede any wmsg: the agent drops frames for tunnels
        // it hasn't opened. A failed send kills the tunnel at birth.
        if (!this.#send(agent, JSON.stringify({ t: "wopen", id: att.id, path: "/__alma_e2e__" }))) {
          att.id = null;
          att.closing = true;
          server.serializeAttachment(att);
          try {
            server.close(1011, "agent disconnected");
          } catch {}
        } else {
          this.#phones.set(att.id, server);
        }
      } else {
        await this.#armAlarm();
      }
    } else {
      return new Response("not found", { status: 404 });
    }
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    const att = ws.deserializeAttachment() as AgentAtt | PhoneAtt | undefined;
    if (!att) return;
    if (att.role === "agent") await this.#onAgentMessage(ws, att, message);
    else await this.#onPhoneMessage(ws, att, message);
  }

  async webSocketClose(ws: WebSocket, code: number, reason: string, _wasClean: boolean): Promise<void> {
    // Finish the close handshake: CF Hibernation does not echo the peer's
    // close frame automatically; without this the peer waits ~10s in CLOSING
    // until the edge drops TCP with 1006.
    try {
      ws.close(sanitizeCloseCode(code), sanitizeCloseReason(reason));
    } catch {}
    const att = ws.deserializeAttachment() as AgentAtt | PhoneAtt | undefined;
    if (!att) return;
    if (att.role === "agent") {
      // An unregistered or already-demoted socket leaving changes nothing.
      if (!att.reg) return;
      att.reg = false;
      ws.serializeAttachment(att);
      const grace = resumeGraceMs(this.#env);
      if (att.resumable && code !== 1000 && grace > 0) {
        // Unexpected drop from a resuming agent: keep open phone tunnels
        // parked during the grace window so the agent can reclaim them.
        const deadline = Date.now() + grace;
        let anyParked = false;
        for (const w of this.#state.getWebSockets("phone")) {
          const pa = w.deserializeAttachment() as PhoneAtt | undefined;
          if (pa && !pa.closing && pa.id) {
            pa.parkDeadline = deadline;
            w.serializeAttachment(pa);
            anyParked = true;
          }
        }
        if (anyParked) await this.#armAlarm();
        return;
      }
      // Non-resumable agent, or intentional 1000 close: tear down open tunnels.
      await this.#dropOpenPhones("agent disconnected");
      return;
    }
    // Phone: drop any buffered early/parked frames and tell the agent, if this
    // tunnel was open and not already closing.
    const storageDeletes = [EARLY(att.pid)];
    if (att.id) storageDeletes.push(PARK(att.id));
    await this.#state.storage.delete(storageDeletes);
    if (att.id && !att.closing) {
      const id = att.id;
      att.id = null;
      att.parkDeadline = null;
      att.closing = true;
      ws.serializeAttachment(att);
      this.#phones.delete(id);
      const agent = this.#agentSocket();
      if (agent) this.#send(agent, JSON.stringify({ t: "wclose", id, code: 1000 }));
    }
  }

  async webSocketError(ws: WebSocket): Promise<void> {
    await this.webSocketClose(ws, 1011, "WebSocket error", false);
  }

  async #dropOpenPhones(reason: string): Promise<void> {
    const parkKeys: string[] = [];
    for (const w of this.#state.getWebSockets("phone")) {
      const pa = w.deserializeAttachment() as PhoneAtt | undefined;
      if (pa && !pa.closing && pa.id) {
        parkKeys.push(PARK(pa.id));
        pa.id = null;
        pa.parkDeadline = null;
        pa.closing = true;
        w.serializeAttachment(pa);
        try {
          w.close(1011, reason);
        } catch {}
      }
    }
    this.#phones.clear();
    if (parkKeys.length) await this.#state.storage.delete(parkKeys);
  }

  async #onAgentMessage(ws: WebSocket, att: AgentAtt, message: string | ArrayBuffer): Promise<void> {
    const reg = att.reg === true;
    if (typeof message !== "string") {
      if (!reg || (att.proto ?? 1) < 2) return;
      const frame = decodeBinaryFrame(new Uint8Array(message));
      if (!frame || (frame.kind !== BIN_WBIN && frame.kind !== BIN_WTEXT)) return;
      const phone = this.#phoneById(frame.id);
      if (!phone) return;
      try {
        phone.send(frame.kind === BIN_WTEXT ? decoder.decode(frame.data) : frame.data.slice());
      } catch {}
      return;
    }

    let msg: any;
    try {
      msg = JSON.parse(message);
    } catch {
      return;
    }
    // Only the registered agent may drive tunnels. Without this, any socket
    // on /agent?th=… — unregistered, or a demoted one still closing — could
    // inject wmsg/wclose into the pairing's phone sockets.
    if (msg.t !== "register" && !reg) return;

    switch (msg.t) {
      case "register": {
        // Check the key before touching the current agent: an unauthorized
        // register must not be able to preempt (4000) the real one.
        const expected = this.#env.RELAY_REGISTRATION_KEY;
        if (expected && !(await keyMatches(msg.key, expected))) {
          this.#send(ws, JSON.stringify({ t: "error", message: "Invalid registration key" }));
          try {
            ws.close(4003, "Invalid registration key");
          } catch {}
          return;
        }
        // Same pairing, second agent: the newcomer wins, the old one gets
        // 4000. Demote first so the loser's own close handler is a no-op.
        for (const other of this.#state.getWebSockets("agent")) {
          if (other === ws) continue;
          other.serializeAttachment({ role: "agent", reg: false } as AgentAtt);
          try {
            other.close(4000, "Another agent took over this pairing");
          } catch {}
        }

        const offered = Number(msg.proto);
        const proto = Math.min(Number.isInteger(offered) && offered >= 1 ? offered : 1, maxProtocol(this.#env));
        const resumable = Array.isArray(msg.resume);
        const wantResume = resumable ? new Set(msg.resume.map(String)) : null;

        // Reconcile existing open/parked phone tunnels before confirming registration:
        // kept ones clear their parkDeadline (if not already expired); all others
        // are closed immediately so a preempted/non-resumed/expired tunnel never
        // stays open talking into a dead tunnel id.
        const now = Date.now();
        const resumed: string[] = [];
        const dropParkKeys: string[] = [];
        const pendingPhones: { ws: WebSocket; att: PhoneAtt }[] = [];
        for (const p of this.#state.getWebSockets("phone")) {
          const pa = p.deserializeAttachment() as PhoneAtt | undefined;
          if (!pa || pa.closing) continue;
          if (pa.id) {
            const expired = pa.parkDeadline != null && now >= pa.parkDeadline;
            if (!expired && wantResume?.has(pa.id)) {
              pa.parkDeadline = null;
              p.serializeAttachment(pa);
              this.#phones.set(pa.id, p);
              resumed.push(pa.id);
            } else {
              dropParkKeys.push(PARK(pa.id));
              this.#phones.delete(pa.id);
              pa.id = null;
              pa.parkDeadline = null;
              pa.closing = true;
              p.serializeAttachment(pa);
              try {
                p.close(1011, expired ? "agent disconnected" : "agent reconnected");
              } catch {}
            }
          } else {
            pendingPhones.push({ ws: p, att: pa });
          }
        }
        if (dropParkKeys.length) await this.#state.storage.delete(dropParkKeys);

        ws.serializeAttachment({ role: "agent", reg: true, proto, resumable, deadline: null } as AgentAtt);
        this.#send(ws, JSON.stringify({ t: "registered", proto, ...(resumable ? { resumed } : {}) }));

        // Replay parked phone frames only after `registered` so the agent knows
        // which tunnel ids survived before their queued messages arrive.
        for (const id of resumed) {
          const key = PARK(id);
          const park = await this.#state.storage.get<StoredFrame[]>(key);
          if (park) {
            for (const f of park) {
              this.#sendToAgentTunnel(ws, proto, id, f.s !== undefined ? f.s : b64ToArrayBuffer(f.b!));
            }
            await this.#state.storage.delete(key);
          }
        }

        for (const { ws: p, att: pa } of pendingPhones) {
          await this.#openTunnel(p, pa, ws, proto);
        }
        await this.#armAlarm();
        break;
      }
      case "wmsg": {
        const phone = this.#phoneById(String(msg.id));
        if (!phone) return;
        try {
          if (typeof msg.s === "string") phone.send(msg.s);
          else if (typeof msg.b === "string") phone.send(b64ToArrayBuffer(msg.b));
        } catch {}
        break;
      }
      case "wclose": {
        const id = String(msg.id);
        const phone = this.#phoneById(id);
        if (!phone) return;
        const pa = phone.deserializeAttachment() as PhoneAtt | undefined;
        if (pa) {
          pa.id = null;
          pa.parkDeadline = null;
          pa.closing = true;
          phone.serializeAttachment(pa);
        }
        this.#phones.delete(id);
        await this.#state.storage.delete(PARK(id));
        try {
          phone.close(sanitizeCloseCode(msg.code), sanitizeCloseReason(msg.reason));
        } catch {}
        break;
      }
      // wopened / werr need no server action; the phone learns outcomes
      // from the handshake and tunnel traffic itself.
    }
  }

  async #onPhoneMessage(ws: WebSocket, att: PhoneAtt, message: string | ArrayBuffer): Promise<void> {
    if (att.closing) return;
    if (att.id) {
      const agent = this.#agentSocket();
      if (agent) {
        const proto = (agent.deserializeAttachment() as AgentAtt | undefined)?.proto ?? 1;
        this.#sendToAgentTunnel(agent, proto, att.id, message);
        return;
      }
      // Agent is temporarily gone: if this tunnel is parked for resume, buffer
      // messages up to the cap; otherwise drop or close.
      if (att.parkDeadline != null) {
        const key = PARK(att.id);
        const buf = (await this.#state.storage.get<StoredFrame[]>(key)) ?? [];
        const buffered = buf.reduce((n, f) => n + storedFrameBytes(f), 0);
        const incoming = typeof message === "string" ? encoder.encode(message).byteLength : message.byteLength;
        if (buf.length >= PARK_MAX_FRAMES || buffered + incoming > PARK_MAX_BYTES) {
          await this.#state.storage.delete(key);
          this.#phones.delete(att.id);
          att.id = null;
          att.parkDeadline = null;
          att.closing = true;
          ws.serializeAttachment(att);
          try {
            ws.close(1011, "agent disconnected");
          } catch {}
          return;
        }
        buf.push(typeof message === "string" ? { s: message } : { b: abToB64(message) });
        await this.#state.storage.put(key, buf);
      }
      return;
    }

    const agent = this.#agentSocket();
    if (agent) {
      // An agent registered between this phone's connect and its first
      // frame (or while buffered frames were still arriving): open now,
      // replay what was buffered, then forward this frame.
      const proto = (agent.deserializeAttachment() as AgentAtt | undefined)?.proto ?? 1;
      const id = await this.#openTunnel(ws, att, agent, proto);
      if (!id) return;
      this.#sendToAgentTunnel(agent, proto, id, message);
      return;
    }

    // Buffer, don't drop: the E2E initiator sends its hello the moment its
    // socket opens. Storage, not memory — the isolate may be evicted before
    // an agent ever shows up, and a lost hello is a handshake deadlock.
    const key = EARLY(att.pid);
    const buf = (await this.#state.storage.get<StoredFrame[]>(key)) ?? [];
    const buffered = buf.reduce((n, f) => n + storedFrameBytes(f), 0);
    const incoming = typeof message === "string" ? encoder.encode(message).byteLength : message.byteLength;
    if (buf.length < EARLY_MAX_FRAMES && buffered + incoming <= EARLY_MAX_BYTES) {
      buf.push(typeof message === "string" ? { s: message } : { b: abToB64(message) });
      await this.#state.storage.put(key, buf);
    }
    if (att.deadline === null) {
      att.deadline = Date.now() + NO_AGENT_TIMEOUT_MS;
      ws.serializeAttachment(att);
    }
    await this.#armAlarm();
  }

  // Give up on pending phones whose agent never came, parked phones whose
  // resume grace expired, and agent sockets that never registered.
  async alarm(): Promise<void> {
    const now = Date.now();
    for (const ws of this.#state.getWebSockets("agent")) {
      const att = ws.deserializeAttachment() as AgentAtt | undefined;
      if (!att || att.reg || att.deadline == null || now < att.deadline) continue;
      att.deadline = null;
      ws.serializeAttachment(att);
      try {
        ws.close(1008, "register timeout");
      } catch {}
    }
    const expiredParkKeys: string[] = [];
    for (const ws of this.#state.getWebSockets("phone")) {
      const att = ws.deserializeAttachment() as PhoneAtt | undefined;
      if (!att || att.closing) continue;
      if (!att.id && att.deadline !== null && now >= att.deadline) {
        att.deadline = null;
        att.closing = true;
        ws.serializeAttachment(att);
        try {
          ws.close(4404, "No agent connected for this pairing");
        } catch {}
        continue;
      }
      if (att.id && att.parkDeadline != null && now >= att.parkDeadline) {
        expiredParkKeys.push(PARK(att.id));
        this.#phones.delete(att.id);
        att.id = null;
        att.parkDeadline = null;
        att.closing = true;
        ws.serializeAttachment(att);
        try {
          ws.close(1011, "agent disconnected");
        } catch {}
      }
    }
    if (expiredParkKeys.length) await this.#state.storage.delete(expiredParkKeys);
    await this.#armAlarm();
  }

  // Assign a tunnel id to a pending phone, tell the agent (wopen), then
  // replay whatever the phone sent while it waited. Returns the id, or
  // null if the agent vanished.
  async #openTunnel(ws: WebSocket, att: PhoneAtt, agent?: WebSocket | null, proto?: number): Promise<string | null> {
    agent ??= this.#agentSocket();
    if (!agent) return null;
    proto ??= (agent.deserializeAttachment() as AgentAtt | undefined)?.proto ?? 1;
    const id = crypto.randomUUID();
    att.id = id;
    att.deadline = null;
    att.parkDeadline = null;
    ws.serializeAttachment(att);
    if (!this.#send(agent, JSON.stringify({ t: "wopen", id, path: "/__alma_e2e__" }))) {
      att.id = null;
      att.closing = true;
      ws.serializeAttachment(att);
      try {
        ws.close(1011, "agent disconnected");
      } catch {}
      return null;
    }
    this.#phones.set(id, ws);
    const key = EARLY(att.pid);
    const early = await this.#state.storage.get<StoredFrame[]>(key);
    if (early) {
      // Replay only after the wopen above: the agent drops wmsgs for
      // tunnels it hasn't opened yet.
      for (const f of early) {
        this.#sendToAgentTunnel(agent, proto, id, f.s !== undefined ? f.s : b64ToArrayBuffer(f.b!));
      }
      await this.#state.storage.delete(key);
    }
    return id;
  }

  // Earliest deadline among pending phones, parked phones, and unregistered agents.
  async #armAlarm(): Promise<void> {
    let next: number | null = null;
    for (const ws of this.#state.getWebSockets("agent")) {
      const att = ws.deserializeAttachment() as AgentAtt | undefined;
      if (att && !att.reg && att.deadline != null) next = next === null ? att.deadline : Math.min(next, att.deadline);
    }
    for (const ws of this.#state.getWebSockets("phone")) {
      const att = ws.deserializeAttachment() as PhoneAtt | undefined;
      if (!att || att.closing) continue;
      if (!att.id && att.deadline !== null) next = next === null ? att.deadline : Math.min(next, att.deadline);
      if (att.id && att.parkDeadline != null) next = next === null ? att.parkDeadline : Math.min(next, att.parkDeadline);
    }
    if (next !== null) await this.#state.storage.setAlarm(next);
    else await this.#state.storage.deleteAlarm();
  }

  #sendToAgentTunnel(agent: WebSocket, proto: number, id: string, message: string | ArrayBuffer): boolean {
    if (proto >= 2) {
      const isText = typeof message === "string";
      const payload = isText ? encoder.encode(message) : new Uint8Array(message);
      return this.#send(agent, encodeBinaryFrame(isText ? BIN_WTEXT : BIN_WBIN, id, payload));
    }
    return this.#send(agent, JSON.stringify(this.#wrap(id, message)));
  }

  #wrap(id: string, message: string | ArrayBuffer): { t: "wmsg"; id: string; s: string } | { t: "wmsg"; id: string; b: string } {
    return typeof message === "string" ? { t: "wmsg", id, s: message } : { t: "wmsg", id, b: abToB64(message) };
  }

  #agentSocket(): WebSocket | null {
    for (const ws of this.#state.getWebSockets("agent")) {
      const att = ws.deserializeAttachment() as AgentAtt | undefined;
      if (att?.reg) return ws;
    }
    return null;
  }

  #phoneById(id: string): WebSocket | null {
    const hit = this.#phones.get(id);
    if (hit) return hit;
    for (const ws of this.#state.getWebSockets("phone")) {
      const att = ws.deserializeAttachment() as PhoneAtt | undefined;
      if (att?.id && !att.closing) this.#phones.set(att.id, ws);
    }
    return this.#phones.get(id) ?? null;
  }

  #send(ws: WebSocket, data: string | Uint8Array): boolean {
    try {
      ws.send(data);
      return true;
    } catch {
      return false;
    }
  }
}
