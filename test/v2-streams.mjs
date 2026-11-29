// Tunnel v2 streaming & per-stream flow control tests:
//  1. 3 MiB Uint8Array POST upload (HBODY + hack credit windowing)
//  2. 2 MiB ReadableStream POST upload
//  3. fetchStream() immediate headers + per-stream ack isolation (stalled 4 MiB
//     download does not block concurrent GET /hello or trigger idle watchdog)
//  4. fetchStream().body.cancel() propagates hcancel to local upstream
//  5. TunnelWebSocket binary + text frames (incl. leading U+FEFF BOM) + 1-arg ctor
//  6. ReadableStream upload abort / client.close() releases lock & blocks cross-session leaks (v2 & v1)
//  7. Strict 1 MiB credit bounds on HBODY uploads and HCHUNK downloads
//  8. Relay protocol 1 fallback (RELAY_PROTOCOL=1)
import assert from "node:assert";
import crypto from "node:crypto";
import http from "node:http";
import { WebSocket, WebSocketServer } from "ws";
import { startRelayServer } from "./fixtures/relay-server.mjs";
import { E2EResponder, RelayAgent } from "../packages/agent/src/index.ts";
import { RelayTunnelClient, TunnelWebSocket } from "../packages/client/src/index.ts";
import {
  BIN,
  BODY_WINDOW,
  E2ESession,
  STREAM_WINDOW,
  deriveRoutingToken,
  generateCode,
  sha256Hex,
} from "../packages/core/src/index.ts";

const unhandled = [];
process.on("unhandledRejection", (e) => unhandled.push(e));

const sha256 = (buf) => crypto.createHash("sha256").update(buf).digest("hex");
const until = (cond, ms = 5_000) =>
  new Promise((resolve, reject) => {
    const t0 = Date.now();
    const tick = () => (cond() ? resolve() : Date.now() - t0 > ms ? reject(new Error("timeout")) : setTimeout(tick, 20));
    tick();
  });

let infiniteClosed = false;
const seenPaths = [];
const localSvc = http.createServer((req, res) => {
  seenPaths.push(req.url);
  if (req.url === "/hello") {
    res.writeHead(200, { "content-type": "text/plain" }).end("ok");
    return;
  }
  if (req.url === "/upload-hash" && req.method === "POST") {
    const hash = crypto.createHash("sha256");
    let bytes = 0;
    req.on("data", (c) => {
      hash.update(c);
      bytes += c.length;
    });
    req.on("end", () => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ bytes, sha256: hash.digest("hex") }));
    });
    return;
  }
  if (req.url === "/big") {
    res.writeHead(200, { "content-type": "application/octet-stream" });
    const chunk = Buffer.alloc(64 * 1024, 0x5a);
    let sent = 0;
    const total = 4 * 1024 * 1024;
    const push = () => {
      while (sent < total) {
        const ok = res.write(chunk);
        sent += chunk.length;
        if (!ok) {
          res.once("drain", push);
          return;
        }
      }
      res.end();
    };
    push();
    return;
  }
  if (req.url === "/echo-headers" && req.method === "POST") {
    req.resume();
    req.on("end", () => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ contentLength: req.headers["content-length"] ?? null }));
    });
    return;
  }
  if (req.url === "/silent-stream") {
    res.writeHead(200, { "content-type": "application/octet-stream" });
    res.write(Buffer.alloc(16 * 1024, 0x42));
    res.on("close", () => {});
    return;
  }
  if (req.url === "/slow-resume") {
    res.writeHead(200, { "content-type": "application/octet-stream" });
    const chunk = Buffer.alloc(64 * 1024, 0x6b);
    for (let i = 0; i < 17; i++) res.write(chunk); // 1088 KiB: fills client 256 KiB ReadableStream HWM
    const tEnd = setTimeout(() => {
      if (!res.destroyed) res.end(chunk);
    }, 2_150);
    res.on("close", () => clearTimeout(tEnd));
    return;
  }
  if (req.url === "/infinite") {
    infiniteClosed = false;
    res.writeHead(200, { "content-type": "application/octet-stream" });
    res.write(Buffer.alloc(16 * 1024, 0x41));
    const timer = setInterval(() => {
      if (!res.destroyed) res.write(Buffer.alloc(16 * 1024, 0x41));
    }, 50);
    res.on("close", () => {
      infiniteClosed = true;
      clearInterval(timer);
    });
    return;
  }
  res.writeHead(404).end();
});

const wss = new WebSocketServer({ noServer: true });
localSvc.on("upgrade", (req, socket, head) => {
  wss.handleUpgrade(req, socket, head, (ws) => {
    const raw = req.url === "/raw-ws";
    ws.on("message", (data, isBinary) => {
      if (isBinary) ws.send(data);
      else ws.send(raw ? data.toString() : `echo:${data.toString()}`);
    });
  });
});
await new Promise((r) => localSvc.listen(0, "127.0.0.1", r));
const localPort = localSvc.address().port;

const relay = await startRelayServer(0);
const serverUrl = `http://127.0.0.1:${relay.port}`;
const code = generateCode();

const agent = new RelayAgent({ serverUrl, code, localPort, quiet: true });
agent.start();
await until(() => agent.getStatus().state === "connected");
assert.equal(agent.getStatus().relayProtocol, 2);

const client = new RelayTunnelClient({ serverUrl, code, idleTimeoutMs: 400, quiet: true });
await client.connect();

// 1. 3 MiB Uint8Array POST upload
{
  const payload = crypto.randomBytes(3 * 1024 * 1024);
  const res = await client.fetch("/upload-hash", { method: "POST", body: payload });
  assert.equal(res.status, 200);
  assert.deepEqual(res.json(), { bytes: payload.byteLength, sha256: sha256(payload) });
  const small = await client.fetch("/echo-headers", { method: "POST", body: '{"a":1}' });
  assert.equal(small.status, 200);
  assert.deepEqual(small.json(), { contentLength: "7" });
  console.log("ok: 3 MiB Uint8Array upload via streamed HBODY + hack (small POST kept Content-Length)");
}

// 2. 2 MiB ReadableStream POST upload
{
  const payload = crypto.randomBytes(2 * 1024 * 1024);
  const stream = new ReadableStream({
    start(controller) {
      for (let off = 0; off < payload.byteLength; off += 48 * 1024) {
        controller.enqueue(payload.subarray(off, off + 48 * 1024));
      }
      controller.close();
    },
  });
  const res = await client.fetch("/upload-hash", { method: "POST", body: stream });
  assert.equal(res.status, 200);
  assert.deepEqual(res.json(), { bytes: payload.byteLength, sha256: sha256(payload) });
  console.log("ok: 2 MiB ReadableStream upload");
}

// 3. fetchStream() immediate headers + stalled stream does not block /hello OR trip watchdog
{
  const big = await client.fetchStream("/big");
  assert.equal(big.status, 200);
  // Stall > idleTimeoutMs (400 ms) and past watchdog tick (2000 ms) without reading.
  await new Promise((r) => setTimeout(r, 2_200));
  assert.equal(client.state, "ready", "slow fetchStream consumer must not trip tunnel watchdog");

  const t0 = Date.now();
  const quick = await client.fetch("/hello");
  const dt = Date.now() - t0;
  assert.equal(quick.status, 200);
  assert.equal(quick.text(), "ok");
  assert.ok(dt < 500, `concurrent /hello took ${dt}ms while /big was stalled`);

  // Drain /big and verify all 4 MiB arrive intact.
  const reader = big.body.getReader();
  const hash = crypto.createHash("sha256");
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    hash.update(value);
    total += value.byteLength;
  }
  assert.equal(total, 4 * 1024 * 1024);
  assert.equal(hash.digest("hex"), sha256(Buffer.alloc(4 * 1024 * 1024, 0x5a)));
  console.log(`ok: fetchStream 4 MiB stalled past watchdog with zero HoL blocking (concurrent /hello ${dt}ms)`);
}

// 3b. Resuming a paused fetchStream() after > idleTimeoutMs gets a fresh watchdog window
{
  const cSlow = new RelayTunnelClient({ serverUrl, code, idleTimeoutMs: 400, quiet: true });
  await cSlow.connect(); // watchdog interval fires at ~2000ms from here
  const tStart = Date.now();
  const sr = await cSlow.fetchStream("/slow-resume");
  const reader = sr.body.getReader();
  const waitLeft = Math.max(0, 1_850 - (Date.now() - tStart));
  await new Promise((r) => setTimeout(r, waitLeft));
  let got = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    got += value.byteLength;
  }
  assert.equal(got, 18 * 64 * 1024);
  assert.equal(cSlow.state, "ready");
  cSlow.close();
  console.log("ok: resuming fetchStream after > idleTimeoutMs pause survives watchdog tick");
}

// 4. fetchStream().body.cancel() sends hcancel and aborts local request
{
  const inf = await client.fetchStream("/infinite");
  assert.equal(inf.status, 200);
  const reader = inf.body.getReader();
  const first = await reader.read();
  assert.equal(first.done, false);
  await reader.cancel();
  await until(() => infiniteClosed, 2_000);
  assert.equal((await client.fetch("/hello")).text(), "ok");
  console.log("ok: fetchStream body.cancel() sends hcancel and leaves tunnel healthy");
}

// 4b. fetchStream() with active consumer DOES trip idle watchdog when peer goes silent
{
  const s = await client.fetchStream("/silent-stream");
  assert.equal(s.status, 200);
  const reader = s.body.getReader();
  const first = await reader.read();
  assert.equal(first.done, false);
  await assert.rejects(reader.read(), /Tunnel went silent with a request pending/);
  assert.equal(client.state, "error");
  await client.connect();
  console.log("ok: fetchStream with active reader trips idle watchdog on silent tunnel");
}

// 5. TunnelWebSocket large binary + text + U+FEFF BOM round-trip + legacy 1-arg ctor
{
  const sock = await client.openSocket("/raw-ws");
  const gotBom = new Promise((r) => {
    sock.onmessage = (d) => {
      if (typeof d === "string") r(d);
    };
  });
  sock.send("\ufeffmessage");
  assert.equal(await gotBom, "\ufeffmessage");

  const bin = crypto.randomBytes(128 * 1024);
  const gotBin = new Promise((r) => {
    sock.onmessage = (d) => {
      if (d instanceof Uint8Array) r(d);
    };
  });
  sock.send(bin);
  const echoed = await gotBin;
  assert.equal(sha256(echoed), sha256(bin));
  sock.close();

  const sent = [];
  const legacySock = new TunnelWebSocket((f) => sent.push(f));
  legacySock._attach("wlegacy");
  legacySock._opened();
  legacySock.send("hello");
  legacySock.close();
  assert.deepEqual(sent, [
    { t: "wmsg", id: "wlegacy", s: "hello" },
    { t: "wclose", id: "wlegacy", code: 1000 },
  ]);
  console.log("ok: TunnelWebSocket 128 KiB binary, U+FEFF text, and 1-arg ctor work");
}

// 6. ReadableStream upload abort & close() release lock and block cross-session leaks (v2 & v1)
{
  // v2 abort + close
  let cancelledA = false;
  const sA = new ReadableStream({
    cancel() {
      cancelledA = true;
    },
  });
  const ac = new AbortController();
  const pA = client.fetch("/upload-hash", { method: "POST", body: sA, signal: ac.signal });
  await new Promise((r) => setTimeout(r, 30));
  ac.abort();
  await assert.rejects(pA, /aborted/);
  await until(() => !sA.locked && cancelledA, 1_000);

  let cancelledB = false;
  const sB = new ReadableStream({
    cancel() {
      cancelledB = true;
    },
  });
  const pB = client.fetch("/upload-hash", { method: "POST", body: sB });
  await new Promise((r) => setTimeout(r, 30));
  client.close();
  await assert.rejects(pB, /Tunnel closed/);
  await until(() => !sB.locked && cancelledB, 1_000);
  console.log("ok: v2 pending ReadableStream upload unlocked & cancelled on abort and close()");
}
agent.stop();

// v1 ReadableStream upload close + reconnect must never leak /old-request into new session
{
  const v1Code = generateCode();
  const v1Rt = await deriveRoutingToken(v1Code);
  const v1Th = await sha256Hex(v1Rt);
  const v1AgentWs = new WebSocket(`ws://127.0.0.1:${relay.port}/agent?th=${v1Th}`);
  await new Promise((r) => v1AgentWs.on("open", r));
  v1AgentWs.send(JSON.stringify({ t: "register", tokenHash: v1Th, proto: 1 }));
  await new Promise((r) => v1AgentWs.once("message", r));

  const responders = new Map();
  v1AgentWs.on("message", (d) => {
    const f = JSON.parse(d.toString());
    if (f.t === "wopen") {
      const s = new E2ESession({
        role: "responder",
        code: v1Code,
        version: 1,
        send: (out) =>
          v1AgentWs.send(
            typeof out === "string"
              ? JSON.stringify({ t: "wmsg", id: f.id, s: out })
              : JSON.stringify({ t: "wmsg", id: f.id, b: Buffer.from(out).toString("base64") }),
          ),
        onReady: () => {},
        onFrame: (inner) => {
          seenPaths.push(`v1:${inner.path}`);
          if (inner.t === "hreq") {
            void s.sendFrame({ t: "hres", id: inner.id, status: 200, headers: {} }).then(() =>
              s.sendFrame({ t: "hend", id: inner.id }),
            );
          }
        },
        onError: () => {},
      });
      responders.set(f.id, s);
      v1AgentWs.send(JSON.stringify({ t: "wopened", id: f.id }));
    } else if (f.t === "wmsg") {
      const r = responders.get(f.id);
      if (r) void r.onMessage(typeof f.s === "string" ? f.s : new Uint8Array(Buffer.from(f.b, "base64")));
    }
  });

  const c1 = new RelayTunnelClient({ serverUrl, code: v1Code, quiet: true });
  await c1.connect();

  let ctrl = null;
  let cancelled = false;
  const oldStream = new ReadableStream({
    start(c) {
      ctrl = c;
    },
    cancel() {
      cancelled = true;
    },
  });
  const pending = c1.fetch("/old-request", { method: "POST", body: oldStream });
  await new Promise((r) => setTimeout(r, 30));
  c1.close();
  await assert.rejects(pending, /Tunnel closed/);
  await until(() => !oldStream.locked && cancelled, 1_000);

  await c1.connect();
  try {
    ctrl.enqueue(new Uint8Array([1, 2, 3]));
    ctrl.close();
  } catch {}
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(seenPaths.includes("v1:/old-request"), false, "aborted v1 upload must not hit new session");
  c1.close();
  v1AgentWs.close();
  console.log("ok: v1 pending ReadableStream unlocked, cancelled, and isolated across reconnect");
}

// 7. Strict 1 MiB credit bounds on HTTP HBODY uploads and HCHUNK downloads
{
  const codeCap = generateCode();
  let ini, res;
  let uploadBytesBeforeHack = 0;
  let downloadBytesBeforeAck = 0;
  let ready = 0;
  ini = new E2ESession({
    role: "initiator",
    code: codeCap,
    send: (d) => queueMicrotask(() => void res.onMessage(d)),
    onReady: () => ready++,
    onFrame: () => {},
    onBinary: (b) => {
      if (b.kind === BIN.HCHUNK) downloadBytesBeforeAck += b.data.byteLength;
    },
    onError: (m) => assert.fail(m),
  });
  res = new E2EResponder({
    code: codeCap,
    localPort,
    send: (d) => queueMicrotask(() => void ini.onMessage(d)),
    onError: (m) => assert.fail(m),
  });
  await ini.start();
  await until(() => ready === 1);
  // Request /big (4 MiB) WITHOUT sending any `ack` frames -> responder must stop <= STREAM_WINDOW (1 MiB)
  await ini.sendFrame({ t: "hreq", id: "bound-dl", method: "GET", path: "/big", headers: {} });
  await new Promise((r) => setTimeout(r, 200));
  assert.ok(
    downloadBytesBeforeAck > 0 && downloadBytesBeforeAck <= STREAM_WINDOW,
    `expected 0 < download <= ${STREAM_WINDOW}, got ${downloadBytesBeforeAck}`,
  );
  await ini.sendFrame({ t: "hcancel", id: "bound-dl" });

  // Also verify upload client respects BODY_WINDOW exactly before any `hack` arrives:
  // connect RelayTunnelClient against an in-memory responder that never emits `hack`.
  const rCap = await startRelayServer(0);
  const rtCap = await deriveRoutingToken(codeCap);
  const thCap = await sha256Hex(rtCap);
  const aWs = new WebSocket(`ws://127.0.0.1:${rCap.port}/agent?th=${thCap}`);
  await new Promise((r) => aWs.on("open", r));
  aWs.send(JSON.stringify({ t: "register", tokenHash: thCap, proto: 2 }));
  await new Promise((r) => aWs.once("message", r));

  let aSession;
  let aTunnelId = null;
  aWs.on("message", (d, isBin) => {
    if (!isBin) {
      const m = JSON.parse(d.toString());
      if (m.t === "wopen") {
        aTunnelId = m.id;
        aSession = new E2ESession({
          role: "responder",
          code: codeCap,
          send: (out) =>
            aWs.send(
              typeof out === "string"
                ? JSON.stringify({ t: "wmsg", id: aTunnelId, s: out })
                : Buffer.concat([Buffer.from([BIN.WBIN, Buffer.byteLength(aTunnelId)]), Buffer.from(aTunnelId), out]),
            ),
          onReady: () => {},
          onFrame: () => {},
          onBinary: (b) => {
            if (b.kind === BIN.HBODY) uploadBytesBeforeHack += b.data.byteLength;
          },
          onError: () => {},
        });
        aWs.send(JSON.stringify({ t: "wopened", id: m.id }));
      }
      return;
    }
    const len = d[1];
    const kind = d[0];
    const payload = d.subarray(2 + len);
    if (aSession) void aSession.onMessage(kind === BIN.WTEXT ? payload.toString("utf8") : new Uint8Array(payload));
  });

  const cCap = new RelayTunnelClient({ serverUrl: `http://127.0.0.1:${rCap.port}`, code: codeCap, quiet: true });
  await cCap.connect();
  const upPromise = cCap.fetch("/upload-hash", { method: "POST", body: new Uint8Array(2 * 1024 * 1024) });
  await new Promise((r) => setTimeout(r, 200));
  assert.ok(
    uploadBytesBeforeHack > 0 && uploadBytesBeforeHack <= BODY_WINDOW,
    `expected 0 < upload <= ${BODY_WINDOW}, got ${uploadBytesBeforeHack}`,
  );
  cCap.close();
  await assert.rejects(upPromise, /Tunnel closed/);
  aWs.close();
  rCap.close();
  res.destroy();
  console.log(`ok: strict 1 MiB credit bounds enforced (upload=${uploadBytesBeforeHack}, download=${downloadBytesBeforeAck})`);
}

// 7b. Local WS flood into failing/destroyed E2EResponder never leaks unhandled rejections
{
  let pushTimer = null;
  const floodSrv = http.createServer();
  const floodWss = new WebSocketServer({ noServer: true });
  floodSrv.on("upgrade", (req, socket, head) => {
    floodWss.handleUpgrade(req, socket, head, (ws) => {
      pushTimer = setInterval(() => {
        if (ws.readyState === WebSocket.OPEN) ws.send(Buffer.alloc(8 * 1024, 0x2a));
      }, 1);
      ws.on("close", () => {
        if (pushTimer) clearInterval(pushTimer), (pushTimer = null);
      });
    });
  });
  await new Promise((r) => floodSrv.listen(0, "127.0.0.1", r));

  const codeFail = generateCode();
  let ini, res;
  let ready = 0;
  let opened = false;
  let gotBin = 0;
  let errCount = 0;
  ini = new E2ESession({
    role: "initiator",
    code: codeFail,
    send: (d) => queueMicrotask(() => void res.onMessage(d)),
    onReady: () => ready++,
    onFrame: (f) => {
      if (f?.t === "wopened") opened = true;
    },
    onBinary: () => gotBin++,
    onError: () => errCount++,
  });
  res = new E2EResponder({
    code: codeFail,
    localPort: floodSrv.address().port,
    send: (d) => queueMicrotask(() => void ini.onMessage(d)),
    onError: () => {},
  });
  await ini.start();
  await until(() => ready === 1);
  await ini.sendFrame({ t: "wopen", id: "wf", path: "/" });
  await until(() => opened && gotBin >= 2);
  // Corrupt one ciphertext frame so E2EResponder fails & calls destroy() while local WS floods.
  await res.onMessage(crypto.randomBytes(32));
  await new Promise((r) => setTimeout(r, 80));
  if (pushTimer) clearInterval(pushTimer);
  floodWss.close();
  floodSrv.close();
  assert.equal(unhandled.length, 0);
  console.log("ok: local WS flood during E2E session failure produced zero unhandled rejections");
}

relay.close();

// 8. Full end-to-end fallback when relay caps protocol at 1
{
  const r1 = await startRelayServer(0, { protocol: 1 });
  const c1 = generateCode();
  const a1 = new RelayAgent({ serverUrl: `http://127.0.0.1:${r1.port}`, code: c1, localPort, quiet: true });
  a1.start();
  await until(() => a1.getStatus().state === "connected");
  assert.equal(a1.getStatus().relayProtocol, 1);
  const p1 = new RelayTunnelClient({ serverUrl: `http://127.0.0.1:${r1.port}`, code: c1, quiet: true });
  await p1.connect();
  assert.equal((await p1.fetch("/hello")).text(), "ok");
  const s1 = await p1.openSocket("/");
  const got = new Promise((r) => {
    s1.onmessage = (d) => r(d);
  });
  s1.send("v1-fallback");
  assert.equal(await got, "echo:v1-fallback");
  s1.close();
  p1.close();
  a1.stop();
  r1.close();
  console.log("ok: protocol=1 relay fallback works end-to-end");
}

wss.close();
localSvc.close();
assert.equal(unhandled.length, 0);
console.log("All v2 stream tests passed ✓");
process.exit(0);
