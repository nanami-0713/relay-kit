// Node fixture relay server — protocol-identical reference implementation of
// the Cloudflare Worker (workers/relay/src/index.ts), used by the test suite.
// Also usable as a self-hosted relay if you ever want one process + ws.

import http from "node:http";
import crypto from "node:crypto";
import { WebSocketServer, WebSocket } from "ws";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { ignoreBOM: true });
const BIN_WBIN = 3;
const BIN_WTEXT = 4;

function encodeBinaryFrame(kind, id, payload) {
  const idBytes = encoder.encode(String(id));
  if (idBytes.length > 255) throw new Error("frame id too long");
  const bytes = typeof payload === "string" ? encoder.encode(payload) : payload;
  const out = new Uint8Array(2 + idBytes.length + bytes.byteLength);
  out[0] = kind;
  out[1] = idBytes.length;
  out.set(idBytes, 2);
  out.set(bytes, 2 + idBytes.length);
  return out;
}

function decodeBinaryFrame(bytes) {
  if (bytes.length < 2) return null;
  const idLen = bytes[1];
  if (bytes.length < 2 + idLen) return null;
  return {
    kind: bytes[0],
    id: decoder.decode(bytes.subarray(2, 2 + idLen)),
    data: bytes.subarray(2 + idLen),
  };
}

function sanitizeCloseCode(code) {
  const n = Number(code);
  return Number.isInteger(n) && (n === 1000 || (n >= 3000 && n <= 4999)) ? n : 1000;
}

function sanitizeCloseReason(reason) {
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

export function startRelayServer(port = 0, opts = {}) {
  // How long a phone with no registered agent waits before the server closes
  // it with 4404 (PROTOCOL §5 says 60s; tests shrink it to stay fast).
  const NO_AGENT_TIMEOUT_MS = opts.noAgentTimeoutMs ?? 60_000;
  // How long open phone sockets stay parked when a resumable agent drops
  // unexpectedly (PROTOCOL §3.2). 0 disables resume.
  const RESUME_GRACE_MS = opts.resumeGraceMs ?? 30_000;
  // Optional shared secret an agent's `register` must carry as `key`
  // (PROTOCOL §3). Unset = open relay. Env var for self-hosting use.
  const REGISTRATION_KEY = opts.registrationKey ?? process.env.RELAY_REGISTRATION_KEY ?? "";
  // Parity with the Worker: agents must register within this window, and a
  // pairing holds at most this many phone sockets.
  const REGISTER_TIMEOUT_MS = opts.registerTimeoutMs ?? 10_000;
  const MAX_PHONES_PER_ROOM = opts.maxPhonesPerRoom ?? 256;
  // Newest agent ↔ relay protocol (PROTOCOL §3.1); opts.protocol / env
  // RELAY_PROTOCOL cap it, like the Worker's RELAY_PROTOCOL var.
  const RELAY_PROTOCOL = 2;
  const cap = Number(opts.protocol ?? process.env.RELAY_PROTOCOL);
  const MAX_PROTOCOL = Number.isInteger(cap) && cap >= 1 ? Math.min(cap, RELAY_PROTOCOL) : RELAY_PROTOCOL;
  const server = http.createServer((req, res) => {
    if (req.url === "/healthz") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ ok: true, edition: "node", version: "0.2.5", protocol: MAX_PROTOCOL }));
      return;
    }
    res.writeHead(404).end("not found");
  });
  const wss = new WebSocketServer({ noServer: true });

  // tokenHash -> { agent, agentProto, agentResumable, phones, pending, parked, parkDeadlines }
  const rooms = new Map();
  const pendingDeadlines = new Map();
  let nextId = 0;

  const sha256Hex = (s) => crypto.createHash("sha256").update(s).digest("hex");
  // constant-time: hash both sides to equal length, then timingSafeEqual
  const keyMatches = (given) =>
    typeof given === "string" &&
    crypto.timingSafeEqual(
      crypto.createHash("sha256").update(given).digest(),
      crypto.createHash("sha256").update(REGISTRATION_KEY).digest(),
    );
  // parity with the Worker: caps that a legit handshake (<1 KB) never touches
  const EARLY_MAX_FRAMES = 256;
  const EARLY_MAX_BYTES = 64 * 1024;
  const PARK_MAX_FRAMES = 256;
  const PARK_MAX_BYTES = 256 * 1024;

  function roomFor(th) {
    let r = rooms.get(th);
    if (!r) {
      r = {
        agent: null,
        agentProto: 1,
        agentResumable: false,
        phones: new Map(),
        pending: [],
        parked: new Map(),
        parkDeadlines: new Map(),
      };
      rooms.set(th, r);
    }
    return r;
  }

  function sendToAgentTunnel(room, id, data, isBinary) {
    if (!room.agent || room.agent.readyState !== WebSocket.OPEN) return false;
    if ((room.agentProto ?? 1) >= 2) {
      const payload = isBinary
        ? Buffer.isBuffer(data)
          ? data
          : new Uint8Array(data instanceof ArrayBuffer ? data : Buffer.concat(data))
        : typeof data === "string"
          ? data
          : data.toString();
      room.agent.send(encodeBinaryFrame(isBinary ? BIN_WBIN : BIN_WTEXT, id, payload));
      return true;
    }
    if (isBinary) {
      const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
      room.agent.send(JSON.stringify({ t: "wmsg", id, b: buf.toString("base64") }));
    } else {
      room.agent.send(JSON.stringify({ t: "wmsg", id, s: typeof data === "string" ? data : data.toString() }));
    }
    return true;
  }

  function wirePhone(room, id, ws) {
    room.phones.set(id, ws);
    pendingDeadlines.delete(ws);
    const onMessage = (data, isBinary) => {
      if (room.phones.get(id) !== ws) return;
      if (room.agent && room.agent.readyState === WebSocket.OPEN) {
        sendToAgentTunnel(room, id, data, isBinary);
        return;
      }
      if (room.parkDeadlines.has(id)) {
        let items = room.parked.get(id);
        if (!items) room.parked.set(id, (items = []));
        const buffered = items.reduce((n, [d]) => n + (typeof d === "string" ? Buffer.byteLength(d) : d.byteLength ?? d.length ?? 0), 0);
        const incoming = typeof data === "string" ? Buffer.byteLength(data) : data.byteLength ?? data.length ?? 0;
        if (items.length >= PARK_MAX_FRAMES || buffered + incoming > PARK_MAX_BYTES) {
          room.parked.delete(id);
          room.parkDeadlines.delete(id);
          room.phones.delete(id);
          try {
            ws.close(1011, "agent disconnected");
          } catch {}
          return;
        }
        items.push([data, isBinary]);
      }
    };
    ws.on("message", onMessage);
    const onClose = () => {
      room.parked.delete(id);
      room.parkDeadlines.delete(id);
      if (room.phones.get(id) === ws) {
        room.phones.delete(id);
        if (room.agent && room.agent.readyState === WebSocket.OPEN) {
          room.agent.send(JSON.stringify({ t: "wclose", id, code: 1000 }));
        }
      }
    };
    ws.on("close", onClose);
    ws.on("error", onClose);
  }

  function openTunnel(room, ws) {
    const id = `t${++nextId}`;
    wirePhone(room, id, ws);
    room.agent.send(JSON.stringify({ t: "wopen", id, path: "/__alma_e2e__" }));
    // A phone that arrived while no agent was up started its E2E hello into
    // the void — those early frames were buffered (ws.__early). Replay them
    // only AFTER wopen: the agent drops wmsgs for tunnels it hasn't opened.
    if (ws.__earlyFn) {
      ws.removeListener("message", ws.__earlyFn);
      for (const [data, isBinary] of ws.__early.splice(0)) sendToAgentTunnel(room, id, data, isBinary);
      ws.__earlyFn = null;
      ws.__early = null;
    }
  }

  const sweepInterval = Math.min(1_000, Math.max(50, Math.floor(Math.min(NO_AGENT_TIMEOUT_MS, RESUME_GRACE_MS || 30_000) / 4)));
  const sweepPending = setInterval(() => {
    const now = Date.now();
    for (const r of rooms.values()) {
      r.pending = r.pending.filter((ws) => {
        const deadline = pendingDeadlines.get(ws) ?? 0;
        if (now < deadline) return true;
        pendingDeadlines.delete(ws);
        try {
          ws.close(4404, "No agent connected for this pairing");
        } catch {}
        return false;
      });
      for (const [id, deadline] of r.parkDeadlines) {
        if (now < deadline) continue;
        r.parkDeadlines.delete(id);
        r.parked.delete(id);
        const phone = r.phones.get(id);
        r.phones.delete(id);
        if (phone) {
          try {
            phone.close(1011, "agent disconnected");
          } catch {}
        }
      }
    }
  }, sweepInterval);
  sweepPending.unref();

  server.on("upgrade", (req, socket, head) => {
    const url = new URL(req.url, "http://x");
    let th = null;
    let role = null;
    if (url.pathname === "/agent") {
      const q = url.searchParams.get("th") ?? "";
      if (!/^[0-9a-f]{64}$/.test(q)) {
        socket.destroy();
        return;
      }
      th = q;
      role = "agent";
    } else {
      const m = url.pathname.match(/^\/c\/([A-Za-z0-9_-]{16,64})\/__alma_e2e__\/?$/);
      if (!m) {
        socket.destroy();
        return;
      }
      th = sha256Hex(m[1]);
      role = "phone";
      const r = rooms.get(th);
      if (r && r.phones.size + r.pending.length >= MAX_PHONES_PER_ROOM) {
        socket.end("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        return;
      }
    }
    wss.handleUpgrade(req, socket, head, (ws) => {
      const room = roomFor(th);
      if (role === "agent") {
        const registerTimer = setTimeout(() => {
          if (room.agent !== ws) ws.close(1008, "register timeout");
        }, REGISTER_TIMEOUT_MS);
        registerTimer.unref();
        ws.on("message", (data, isBinary) => {
          if (isBinary) {
            if (room.agent !== ws || (room.agentProto ?? 1) < 2) return;
            const view = Buffer.isBuffer(data) ? data : new Uint8Array(data instanceof ArrayBuffer ? data : Buffer.concat(data));
            const frame = decodeBinaryFrame(view);
            if (!frame || (frame.kind !== BIN_WBIN && frame.kind !== BIN_WTEXT)) return;
            const phone = room.phones.get(frame.id);
            if (!phone || phone.readyState !== WebSocket.OPEN) return;
            if (frame.kind === BIN_WTEXT) phone.send(decoder.decode(frame.data));
            else phone.send(Buffer.from(frame.data));
            return;
          }
          let msg;
          try {
            msg = JSON.parse(data.toString());
          } catch {
            return;
          }
          // Only the registered agent may drive tunnels (an unregistered or
          // replaced socket must not inject wmsg/wclose into phone sockets).
          if (msg.t !== "register" && room.agent !== ws) return;
          switch (msg.t) {
            case "register": {
              // Key first: an unauthorized register must not preempt (4000)
              // the real agent.
              if (REGISTRATION_KEY && !keyMatches(msg.key)) {
                ws.send(JSON.stringify({ t: "error", message: "Invalid registration key" }));
                ws.close(4003, "Invalid registration key");
                return;
              }
              clearTimeout(registerTimer);
              if (room.agent && room.agent !== ws) {
                try {
                  room.agent.close(4000, "Another agent took over this pairing");
                } catch {}
              }
              const offered = Number(msg.proto);
              const proto = Math.min(Number.isInteger(offered) && offered >= 1 ? offered : 1, MAX_PROTOCOL);
              const resumable = Array.isArray(msg.resume);
              const wantResume = resumable ? new Set(msg.resume.map(String)) : null;

              const now = Date.now();
              const resumed = [];
              for (const [id, phone] of [...room.phones]) {
                const dl = room.parkDeadlines.get(id);
                const expired = dl !== undefined && now >= dl;
                if (!expired && wantResume?.has(id) && phone.readyState === WebSocket.OPEN) {
                  room.parkDeadlines.delete(id);
                  resumed.push(id);
                } else {
                  room.phones.delete(id);
                  room.parkDeadlines.delete(id);
                  room.parked.delete(id);
                  try {
                    phone.close(1011, expired ? "agent disconnected" : "agent reconnected");
                  } catch {}
                }
              }

              room.agent = ws;
              room.agentProto = proto;
              room.agentResumable = resumable;
              ws.send(JSON.stringify({ t: "registered", proto, ...(resumable ? { resumed } : {}) }));

              for (const id of resumed) {
                const items = room.parked.get(id);
                room.parked.delete(id);
                if (items) {
                  for (const [itemData, itemBinary] of items) sendToAgentTunnel(room, id, itemData, itemBinary);
                }
              }

              for (const p of room.pending) openTunnel(room, p);
              room.pending = [];
              break;
            }
            case "wmsg": {
              const phone = room.phones.get(String(msg.id));
              if (!phone || phone.readyState !== WebSocket.OPEN) return;
              if (typeof msg.s === "string") phone.send(msg.s);
              else if (typeof msg.b === "string") {
                const buf = Buffer.from(msg.b, "base64");
                phone.send(buf);
              }
              break;
            }
            case "wclose": {
              const id = String(msg.id);
              const phone = room.phones.get(id);
              if (phone) {
                room.phones.delete(id);
                room.parkDeadlines.delete(id);
                room.parked.delete(id);
                try {
                  phone.close(sanitizeCloseCode(msg.code), sanitizeCloseReason(msg.reason));
                } catch {}
              }
              break;
            }
          }
        });
        const onAgentClose = (code) => {
          clearTimeout(registerTimer);
          if (room.agent !== ws) return;
          room.agent = null;
          if (room.agentResumable && code !== 1000 && RESUME_GRACE_MS > 0) {
            const deadline = Date.now() + RESUME_GRACE_MS;
            for (const id of room.phones.keys()) room.parkDeadlines.set(id, deadline);
            return;
          }
          room.parkDeadlines.clear();
          room.parked.clear();
          const openPhones = [...room.phones.values()];
          room.phones.clear();
          for (const phone of openPhones) {
            try {
              phone.close(1011, "agent disconnected");
            } catch {}
          }
        };
        ws.on("close", (code) => onAgentClose(code));
        ws.on("error", () => onAgentClose(1011));
      } else {
        if (!room.agent || room.agent.readyState !== WebSocket.OPEN) {
          room.pending.push(ws);
          pendingDeadlines.set(ws, Date.now() + NO_AGENT_TIMEOUT_MS);
          // buffer, don't drop: the E2E initiator sends its hello the moment
          // its socket opens — without this the frame is lost, and the agent
          // that arrives later waits for a hello that already vanished
          ws.__early = [];
          ws.__earlyFn = (data, isBinary) => {
            const buffered = ws.__early.reduce((n, [d]) => n + (d?.length ?? 0), 0);
            if (ws.__early.length >= EARLY_MAX_FRAMES || buffered + (data?.length ?? 0) > EARLY_MAX_BYTES) return;
            ws.__early.push([data, isBinary]);
          };
          ws.on("message", ws.__earlyFn);
          ws.on("close", () => {
            room.pending = room.pending.filter((p) => p !== ws);
            pendingDeadlines.delete(ws);
          });
          return;
        }
        openTunnel(room, ws);
      }
    });
  });

  return new Promise((resolve) => {
    server.listen(port, "127.0.0.1", () => {
      resolve({
        port: server.address().port,
        close: () => {
          clearInterval(sweepPending);
          for (const r of rooms.values()) {
            try {
              r.agent?.close(1001);
            } catch {}
            for (const [, p] of r.phones) try { p.close(1001); } catch {}
          }
          wss.close();
          server.close();
        },
      });
    });
  });
}
