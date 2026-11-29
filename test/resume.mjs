// Agent resume, preemption teardown, and WebSocket close sanitization tests:
//  1. Unexpected agent socket drop (1006) keeps open phones ready; parked
//     phone traffic + 4 x 60 KiB frames resume seamlessly, and frames produced
//     during the pre-`registered` reconnect window never overtake `parkedOutbox`.
//  2. Preemption (second agent replaces first) closes non-resumed phones with 1011.
//  3. Intentional agent.stop() (close 1000) closes open phones immediately with 1011.
//  4. Resume grace expiry closes parked phones both via sweep AND at `register`,
//     and expired local responders send `wclose` instead of leaking orphaned phones.
//  5. Invalid close codes (1006) & >123B UTF-8 reasons sanitize cleanly, plus
//     E2EResponder.destroy() before queued message dispatch prevents upstream hit.
import assert from "node:assert";
import crypto from "node:crypto";
import http from "node:http";
import net from "node:net";
import { WebSocket, WebSocketServer } from "ws";
import { startRelayServer } from "./fixtures/relay-server.mjs";
import { E2EResponder, RelayAgent } from "../packages/agent/src/index.ts";
import { RelayTunnelClient } from "../packages/client/src/index.ts";
import {
  E2ESession,
  deriveRoutingToken,
  generateCode,
  sanitizeCloseCode,
  sanitizeCloseReason,
  sha256Hex,
} from "../packages/core/src/index.ts";

const until = (cond, ms = 5_000) =>
  new Promise((resolve, reject) => {
    const t0 = Date.now();
    const tick = () => (cond() ? resolve() : Date.now() - t0 > ms ? reject(new Error("timeout")) : setTimeout(tick, 20));
    tick();
  });

/** Minimal TCP forwarder so tests can drop the agent's underlying TCP socket
 *  (causing an authentic 1006 disconnect on both ends) without test hooks. */
function startTcpCutout(targetPort) {
  const conns = new Set();
  let blocked = false;
  const server = net.createServer((client) => {
    if (blocked) {
      client.destroy();
      return;
    }
    const upstream = net.connect(targetPort, "127.0.0.1");
    conns.add(client);
    conns.add(upstream);
    client.pipe(upstream);
    upstream.pipe(client);
    const cleanup = () => {
      conns.delete(client);
      conns.delete(upstream);
      client.destroy();
      upstream.destroy();
    };
    client.on("error", cleanup);
    upstream.on("error", cleanup);
    client.on("close", cleanup);
    upstream.on("close", cleanup);
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      resolve({
        port: server.address().port,
        dropAll: () => {
          for (const s of [...conns]) s.destroy();
          conns.clear();
        },
        setBlocked: (v) => {
          blocked = v;
        },
        close: () => {
          for (const s of [...conns]) s.destroy();
          conns.clear();
          server.close();
        },
      });
    });
  });
}

let requestCount = 0;
let releaseBigDl = null;
let pushServerWs = null;
const localSvc = http.createServer((req, res) => {
  if (req.url === "/big-dl") {
    res.writeHead(200, { "content-type": "application/octet-stream" });
    const chunk = Buffer.alloc(64 * 1024, 0x3c);
    const firstHalf = 512 * 1024;
    const total = 3 * 1024 * 1024;
    let sent = 0;
    const pushRest = () => {
      while (sent < total) {
        const ok = res.write(chunk);
        sent += chunk.length;
        if (!ok) {
          res.once("drain", pushRest);
          return;
        }
      }
      res.end();
    };
    while (sent < firstHalf) {
      res.write(chunk);
      sent += chunk.length;
    }
    releaseBigDl = pushRest;
    return;
  }
  requestCount++;
  res.writeHead(200, { "content-type": "text/plain" }).end("pong");
});
const wss = new WebSocketServer({ noServer: true });
localSvc.on("upgrade", (req, socket, head) => {
  wss.handleUpgrade(req, socket, head, (ws) => {
    if (req.url === "/push") pushServerWs = ws;
    ws.on("message", (data, isBinary) => {
      if (isBinary) {
        ws.send(data);
        return;
      }
      const s = data.toString();
      if (s === "drop-1006") {
        ws.terminate();
        return;
      }
      ws.send(`echo:${s}`);
    });
  });
});
await new Promise((r) => localSvc.listen(0, "127.0.0.1", r));
const localPort = localSvc.address().port;

// ---- 1. Unexpected drop + seamless resume + FIFO ordering + 240 KiB ----------
{
  const relay = await startRelayServer(0, { resumeGraceMs: 10_000 });
  const cutout = await startTcpCutout(relay.port);
  const code = generateCode();

  let sendOut2OnReconnect = false;
  const agent = new RelayAgent({
    serverUrl: `http://127.0.0.1:${cutout.port}`,
    code,
    localPort,
    quiet: true,
    resumeGraceMs: 10_000,
    onDiag: (e) => {
      if (sendOut2OnReconnect && e.type === "connect") {
        sendOut2OnReconnect = false;
        pushServerWs.send("out-2");
      }
    },
  });
  agent.start();
  await until(() => agent.getStatus().state === "connected");

  const phone = new RelayTunnelClient({ serverUrl: `http://127.0.0.1:${relay.port}`, code, quiet: true });
  await phone.connect();
  const sock = await phone.openSocket("/push");
  const received = [];
  sock.onmessage = (d) => received.push(d);
  assert.equal((await phone.fetch("/ping")).text(), "pong");

  // Drop agent TCP socket (1006 on both sides).
  cutout.dropAll();
  await until(() => agent.getStatus().state !== "connected");
  assert.equal(phone.state, "ready", "phone must stay ready during resume grace");

  // Local WS emits outbound frame #1 while agent is offline (goes to parkedOutbox),
  // AND phone sends 4 x 60 KiB = 240 KiB binary frames + an HTTP request.
  // Arm out-2 for the next `connect` attempt (deterministically after out-1, before `registered`).
  pushServerWs.send("out-1");
  sendOut2OnReconnect = true;
  const bins = Array.from({ length: 4 }, (_, i) => crypto.randomBytes(60 * 1024).fill(i + 1));
  for (const b of bins) sock.send(b);
  const inflight = phone.fetch("/ping");

  await until(() => agent.getStatus().state === "connected", 6_000);
  assert.equal(sendOut2OnReconnect, false, "reconnect connect diagnostic must have emitted out-2");
  assert.equal((await inflight).text(), "pong");
  await until(() => received.length >= 6, 3_000);
  assert.equal(received[0], "out-1");
  assert.equal(received[1], "out-2");
  for (let i = 0; i < 4; i++) {
    assert.equal(Buffer.compare(Buffer.from(received[2 + i]), bins[i]), 0, `parked binary frame ${i} mismatch`);
  }
  console.log("ok: 1006 drop resumed 240 KiB parked frames + preserved strict out-1,out-2 FIFO");

  // Streaming download fills >256 KiB of parkedOutbox while offline without
  // tripping the old 256 KiB limit (STREAM_WINDOW = 1 MiB <= 4 MiB parkedOutbox).
  {
    const dl = await phone.fetchStream("/big-dl");
    const reader = dl.body.getReader();
    const expectedHash = crypto.createHash("sha256").update(Buffer.alloc(3 * 1024 * 1024, 0x3c)).digest("hex");
    const gotHash = crypto.createHash("sha256");
    let gotBytes = 0;
    while (gotBytes < 512 * 1024) {
      const { done, value } = await reader.read();
      assert.equal(done, false);
      gotHash.update(value);
      gotBytes += value.byteLength;
    }
    assert.equal(gotBytes, 512 * 1024);
    // Let the client's 5 ms ack batcher settle so no c2s ack is mid-flight
    // when the agent TCP socket drops (PROTOCOL.md §3.2).
    await new Promise((r) => setTimeout(r, 150));
    cutout.dropAll();
    await until(() => agent.getStatus().state !== "connected");
    releaseBigDl();
    await until(() => agent.getStatus().state === "connected", 6_000);
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      gotHash.update(value);
      gotBytes += value.byteLength;
    }
    assert.equal(gotBytes, 3 * 1024 * 1024);
    assert.equal(gotHash.digest("hex"), expectedHash);
    console.log("ok: active 3 MiB fetchStream resumed intact across 1006 agent drop");
  }

  // ---- 5. Sanitize weird/long close codes & reasons --------------------------
  assert.equal(sanitizeCloseCode(1006), 1000);
  assert.equal(sanitizeCloseCode(1005), 1000);
  assert.equal(sanitizeCloseCode(4500), 4500);
  const longReason = "中".repeat(100);
  const cleanReason = sanitizeCloseReason(longReason);
  assert.ok(Buffer.byteLength(cleanReason) <= 120);
  assert.equal(cleanReason, "中".repeat(40));
  const sock2 = await phone.openSocket("/");
  const closed1006 = new Promise((r) => {
    sock2.onclose = () => r(true);
  });
  sock2.send("drop-1006");
  assert.equal(await closed1006, true);
  console.log("ok: 1006 and >123B UTF-8 close reasons sanitized cleanly");

  phone.close();
  agent.stop();
  cutout.close();
  relay.close();
}

// ---- 1b. Explicit pre-`registered` frame ordering check ----------------------
{
  // Wrap relay with an HTTP/WS proxy that delays the server's `registered` frame
  // on the 2nd agent connection, guaranteeing `out-2` is sent while WS is OPEN
  // but before `registered` arrives.
  const relay = await startRelayServer(0, { resumeGraceMs: 10_000 });
  let connIndex = 0;
  let agentRawSockets = new Set();
  const wssProxy = new WebSocketServer({ noServer: true });
  const proxySrv = http.createServer();
  proxySrv.on("upgrade", (req, sock, head) => {
    connIndex++;
    const idx = connIndex;
    wssProxy.handleUpgrade(req, sock, head, (clientWs) => {
      const up = new WebSocket(`ws://127.0.0.1:${relay.port}${req.url}`);
      agentRawSockets.add(clientWs);
      agentRawSockets.add(up);
      const q = [];
      let upOpen = false;
      up.on("open", () => {
        upOpen = true;
        for (const [d, b] of q.splice(0)) up.send(d, { binary: b });
      });
      clientWs.on("message", (d, b) => {
        if (upOpen) up.send(d, { binary: b });
        else q.push([d, b]);
      });
      up.on("message", (d, b) => {
        if (idx >= 2 && !b && d.toString().includes('"registered"')) {
          // Emit outbound WS message while WS is open and waiting on `registered`!
          pushServerWs.send("during-handshake");
          setTimeout(() => {
            if (clientWs.readyState === WebSocket.OPEN) clientWs.send(d, { binary: b });
          }, 80);
          return;
        }
        if (clientWs.readyState === WebSocket.OPEN) clientWs.send(d, { binary: b });
      });
      const kill = () => {
        agentRawSockets.delete(clientWs);
        agentRawSockets.delete(up);
        clientWs.terminate();
        up.terminate();
      };
      clientWs.on("close", kill);
      up.on("close", kill);
      clientWs.on("error", kill);
      up.on("error", kill);
    });
  });
  await new Promise((r) => proxySrv.listen(0, "127.0.0.1", r));

  const code = generateCode();
  const agent = new RelayAgent({
    serverUrl: `http://127.0.0.1:${proxySrv.address().port}`,
    code,
    localPort,
    quiet: true,
    resumeGraceMs: 10_000,
  });
  agent.start();
  await until(() => agent.getStatus().state === "connected");

  const phone = new RelayTunnelClient({ serverUrl: `http://127.0.0.1:${relay.port}`, code, quiet: true });
  await phone.connect();
  const sock = await phone.openSocket("/push");
  const msgs = [];
  sock.onmessage = (d) => msgs.push(d);

  // Drop agent #1, emit `offline-first`, wait for reconnect where proxy triggers `during-handshake`
  // before releasing `registered`.
  for (const s of [...agentRawSockets]) s.terminate();
  agentRawSockets.clear();
  await until(() => agent.getStatus().state !== "connected");
  pushServerWs.send("offline-first");

  await until(() => agent.getStatus().state === "connected", 6_000);
  await until(() => msgs.length === 2, 3_000);
  assert.deepEqual(msgs, ["offline-first", "during-handshake"]);
  assert.equal(phone.state, "ready", "no GcmStream dropped-frame error on reconnect");
  console.log("ok: pre-registered frame never overtakes parkedOutbox (strict counter integrity)");

  phone.close();
  agent.stop();
  wssProxy.close();
  proxySrv.close();
  relay.close();
}

// ---- 2. Preemption closes unresumed phones immediately (1011) ----------------
{
  const relay = await startRelayServer(0);
  const code = generateCode();
  const agent1 = new RelayAgent({ serverUrl: `http://127.0.0.1:${relay.port}`, code, localPort, quiet: true });
  agent1.start();
  await until(() => agent1.getStatus().state === "connected");

  const diags = [];
  const phone = new RelayTunnelClient({
    serverUrl: `http://127.0.0.1:${relay.port}`,
    code,
    quiet: true,
    onDiag: (e) => diags.push(e),
  });
  await phone.connect();

  const agent2 = new RelayAgent({ serverUrl: `http://127.0.0.1:${relay.port}`, code, localPort, quiet: true });
  agent2.start();
  await until(() => agent2.getStatus().state === "connected");
  await until(() => phone.state === "error", 2_000);
  assert.equal(diags.find((e) => e.type === "disconnect")?.code, 1011);
  console.log("ok: preemption closes non-resumed phones immediately with 1011");

  phone.close();
  agent1.stop();
  agent2.stop();
  relay.close();
}

// ---- 3. Intentional agent.stop() (1000) closes phones immediately ------------
{
  const relay = await startRelayServer(0, { resumeGraceMs: 30_000 });
  const code = generateCode();
  const agent = new RelayAgent({ serverUrl: `http://127.0.0.1:${relay.port}`, code, localPort, quiet: true, resumeGraceMs: 30_000 });
  agent.start();
  await until(() => agent.getStatus().state === "connected");

  const diags = [];
  const phone = new RelayTunnelClient({
    serverUrl: `http://127.0.0.1:${relay.port}`,
    code,
    quiet: true,
    onDiag: (e) => diags.push(e),
  });
  await phone.connect();

  agent.stop();
  await until(() => phone.state === "error", 2_000);
  assert.equal(diags.find((e) => e.type === "disconnect")?.code, 1011);
  console.log("ok: intentional stop() (1000) closes phones immediately with 1011");

  phone.close();
  relay.close();
}

// ---- 4. Resume grace expiry (sweep + register deadline check) ----------------
{
  const relay = await startRelayServer(0, { resumeGraceMs: 400 });
  const cutout = await startTcpCutout(relay.port);
  const code = generateCode();
  const agent = new RelayAgent({
    serverUrl: `http://127.0.0.1:${cutout.port}`,
    code,
    localPort,
    quiet: true,
    resumeGraceMs: 400,
  });
  agent.start();
  await until(() => agent.getStatus().state === "connected");

  const diags = [];
  const phone = new RelayTunnelClient({
    serverUrl: `http://127.0.0.1:${relay.port}`,
    code,
    quiet: true,
    onDiag: (e) => diags.push(e),
  });
  await phone.connect();

  cutout.setBlocked(true);
  cutout.dropAll();
  await until(() => phone.state === "error", 2_500);
  assert.equal(diags.find((e) => e.type === "disconnect")?.code, 1011);
  console.log("ok: expired resume grace closes parked phone with 1011");

  phone.close();
  agent.stop();
  cutout.close();
  relay.close();
}

// ---- 4b. Agent local responder expired before `registered` + server deadline ----
{
  // Part A: Relay-side register deadline enforcement even before sweep runs.
  const rShort = await startRelayServer(0, { resumeGraceMs: 150 });
  const cShort = generateCode();
  const rtShort = await deriveRoutingToken(cShort);
  const thShort = await sha256Hex(rtShort);
  const aShort = new WebSocket(`ws://127.0.0.1:${rShort.port}/agent?th=${thShort}`);
  await new Promise((r) => aShort.on("open", r));
  aShort.send(JSON.stringify({ t: "register", tokenHash: thShort, proto: 2, resume: [] }));
  await new Promise((r) => aShort.once("message", r));

  const wopenId = new Promise((r) =>
    aShort.on("message", (d, isBin) => {
      if (!isBin) {
        const m = JSON.parse(d.toString());
        if (m.t === "wopen") r(m.id);
      }
    }),
  );
  const pShort = new WebSocket(`ws://127.0.0.1:${rShort.port}/c/${rtShort}/__alma_e2e__`);
  const pShortClose = new Promise((r) => pShort.once("close", (c) => r(c)));
  const tid = await wopenId;

  aShort.terminate();
  await new Promise((r) => setTimeout(r, 200)); // past 150ms deadline even before/around sweep
  const aShort2 = new WebSocket(`ws://127.0.0.1:${rShort.port}/agent?th=${thShort}`);
  await new Promise((r) => aShort2.on("open", r));
  const regReply = new Promise((r) => aShort2.once("message", (d) => r(JSON.parse(d.toString()))));
  aShort2.send(JSON.stringify({ t: "register", tokenHash: thShort, proto: 2, resume: [tid] }));
  assert.deepEqual((await regReply).resumed, [], "expired parked tunnel must not be resumed on register");
  assert.equal(await pShortClose, 1011);
  aShort2.close();
  rShort.close();
  console.log("ok: register rejects expired parkDeadlines even if sweep has not run yet");

  // Part B: Agent's local resume timer expires while `registered` is in flight ->
  // agent sends wclose(4002) for `resumed` IDs whose responders were destroyed.
  const relay = await startRelayServer(0, { resumeGraceMs: 5_000 });
  let connIdx = 0;
  let sockets = new Set();
  const wssProxy = new WebSocketServer({ noServer: true });
  const proxySrv = http.createServer();
  proxySrv.on("upgrade", (req, sock, head) => {
    const idx = ++connIdx;
    wssProxy.handleUpgrade(req, sock, head, (clientWs) => {
      const up = new WebSocket(`ws://127.0.0.1:${relay.port}${req.url}`);
      sockets.add(clientWs);
      sockets.add(up);
      const q = [];
      let upOpen = false;
      up.on("open", () => {
        upOpen = true;
        for (const [d, b] of q.splice(0)) up.send(d, { binary: b });
      });
      clientWs.on("message", (d, b) => {
        if (upOpen) up.send(d, { binary: b });
        else q.push([d, b]);
      });
      up.on("message", (d, b) => {
        if (idx >= 2 && !b && d.toString().includes('"registered"')) {
          setTimeout(() => {
            if (clientWs.readyState === WebSocket.OPEN) clientWs.send(d, { binary: b });
          }, 350); // arrives after agent's 1200ms resume grace (reconnect at ~1000ms)
          return;
        }
        if (clientWs.readyState === WebSocket.OPEN) clientWs.send(d, { binary: b });
      });
      const kill = () => {
        sockets.delete(clientWs);
        sockets.delete(up);
        clientWs.terminate();
        up.terminate();
      };
      clientWs.on("close", kill);
      up.on("close", kill);
      clientWs.on("error", kill);
      up.on("error", kill);
    });
  });
  await new Promise((r) => proxySrv.listen(0, "127.0.0.1", r));

  const code = generateCode();
  const agent = new RelayAgent({
    serverUrl: `http://127.0.0.1:${proxySrv.address().port}`,
    code,
    localPort,
    quiet: true,
    resumeGraceMs: 1_200,
  });
  agent.start();
  await until(() => agent.getStatus().state === "connected");

  const diags = [];
  const phone = new RelayTunnelClient({
    serverUrl: `http://127.0.0.1:${relay.port}`,
    code,
    quiet: true,
    onDiag: (e) => diags.push(e),
  });
  await phone.connect();

  for (const s of [...sockets]) s.terminate();
  sockets.clear();

  await until(() => agent.getStatus().state === "connected", 6_000);
  await until(() => phone.state === "error", 2_000);
  assert.equal(diags.find((e) => e.type === "disconnect")?.code, 4002);
  console.log("ok: agent closes orphaned kept tunnel with 4002 when local responder expired pre-registered");

  phone.close();
  agent.stop();
  wssProxy.close();
  proxySrv.close();
  relay.close();
}

// ---- 5b. Relay server sanitizes raw wclose(1006, >123B reason) ---------------
{
  const relay = await startRelayServer(0);
  const code = generateCode();
  const rt = await deriveRoutingToken(code);
  const th = await sha256Hex(rt);
  const a = new WebSocket(`ws://127.0.0.1:${relay.port}/agent?th=${th}`);
  await new Promise((r) => a.on("open", r));
  a.send(JSON.stringify({ t: "register", tokenHash: th, proto: 2 }));
  await new Promise((r) => a.once("message", r));

  const wopenPromise = new Promise((r) =>
    a.on("message", (d, isBin) => {
      if (!isBin) {
        const m = JSON.parse(d.toString());
        if (m.t === "wopen") r(m.id);
      }
    }),
  );
  const p = new WebSocket(`ws://127.0.0.1:${relay.port}/c/${rt}/__alma_e2e__`);
  const pClosed = new Promise((r) => p.on("close", (c, reason) => r({ code: c, reason: reason.toString() })));
  const tid = await wopenPromise;
  a.send(JSON.stringify({ t: "wclose", id: tid, code: 1006, reason: "中".repeat(100) }));
  const got = await pClosed;
  assert.equal(got.code, 1000);
  assert.ok(Buffer.byteLength(got.reason) <= 120);
  console.log("ok: relay server sanitized raw wclose(1006, 300B UTF-8 reason) → 1000");

  a.close();
  relay.close();
}

// ---- 5c. E2EResponder.destroy() before queued message dispatch stops fetch ---
{
  const before = requestCount;
  const code = generateCode();
  let ini, res;
  let ready = 0;
  ini = new E2ESession({
    role: "initiator",
    code,
    send: (d) =>
      queueMicrotask(() => {
        void res.onMessage(d);
      }),
    onReady: () => ready++,
    onFrame: () => {},
    onError: () => {},
  });
  res = new E2EResponder({
    code,
    localPort,
    send: (d) => queueMicrotask(() => void ini.onMessage(d)),
  });
  await ini.start();
  await until(() => ready === 1);
  // Queue encrypted request and immediately destroy responder before decrypt finishes.
  void ini.sendFrame({ t: "hreq", id: "r0", method: "GET", path: "/ping", headers: {} });
  res.destroy();
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(requestCount, before, "destroyed responder must not dispatch queued requests to upstream");
  console.log("ok: E2EResponder.destroy() prevents queued requests from reaching upstream");
}

wss.close();
localSvc.close();
console.log("All resume & close-sanitization tests passed ✓");
process.exit(0);
