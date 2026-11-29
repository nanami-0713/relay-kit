// Version negotiation (PROTOCOL.md §3.1, §4.1) and /healthz.
//  - relay: `register` offers `proto`, `registered` answers min(agent, relay);
//    the agent records it; /healthz reports the relay's protocol.
//  - tunnel: each E2E side announces its version in its first encrypted
//    frame (`hello`); both settle on the minimum, and `hello` never reaches
//    the application.
import assert from "node:assert";
import http from "node:http";
import { WebSocket } from "ws";
import { startRelayServer } from "./fixtures/relay-server.mjs";
import { RelayAgent } from "../packages/agent/src/index.ts";
import { BIN, E2ESession, RELAY_PROTOCOL_VERSION, TUNNEL_VERSION, deriveRoutingToken, generateCode, sha256Hex } from "../packages/core/src/index.ts";

const until = (cond, ms = 5_000) =>
  new Promise((resolve, reject) => {
    const t0 = Date.now();
    const tick = () => (cond() ? resolve() : Date.now() - t0 > ms ? reject(new Error("timeout")) : setTimeout(tick, 20));
    tick();
  });

// ---- relay level -------------------------------------------------------------
const localSvc = http.createServer((req, res) => res.writeHead(200).end("ok"));
await new Promise((r) => localSvc.listen(0, "127.0.0.1", r));
const relay = await startRelayServer(0);
const serverUrl = `http://127.0.0.1:${relay.port}`;

{
  const h = await (await fetch(`${serverUrl}/healthz`)).json();
  assert.deepEqual({ ok: h.ok, edition: h.edition, protocol: h.protocol }, { ok: true, edition: "node", protocol: RELAY_PROTOCOL_VERSION });
  assert.equal(typeof h.version, "string");
  console.log(`ok: /healthz → ${JSON.stringify(h)}`);
}

{
  const code = generateCode();
  const agent = new RelayAgent({ serverUrl, code, localPort: localSvc.address().port, quiet: true });
  assert.equal(agent.getStatus().relayProtocol, null);
  agent.start();
  await until(() => agent.getStatus().state === "connected");
  assert.equal(agent.getStatus().relayProtocol, RELAY_PROTOCOL_VERSION);
  agent.stop();
  assert.equal(agent.getStatus().relayProtocol, null);
  console.log("ok: agent records the negotiated relay protocol");
}

// An agent offering a newer protocol gets the relay's newest; one offering
// none (pre-negotiation) gets 1.
for (const [offer, want] of [[99, RELAY_PROTOCOL_VERSION], [undefined, 1]]) {
  const th = await sha256Hex(await deriveRoutingToken(generateCode()));
  const ws = new WebSocket(`ws://127.0.0.1:${relay.port}/agent?th=${th}`);
  await new Promise((r) => ws.on("open", r));
  const reply = new Promise((r) => ws.once("message", (d) => r(JSON.parse(d.toString()))));
  ws.send(JSON.stringify({ t: "register", tokenHash: th, ...(offer !== undefined ? { proto: offer } : {}) }));
  assert.deepEqual(await reply, { t: "registered", proto: want });
  ws.close();
}
console.log("ok: relay answers min(offered, newest); no offer → 1");

// RELAY_PROTOCOL=1 kill switch caps negotiated relay protocol to 1.
{
  const capped = await startRelayServer(0, { protocol: 1 });
  const h = await (await fetch(`http://127.0.0.1:${capped.port}/healthz`)).json();
  assert.equal(h.protocol, 1);
  const agent = new RelayAgent({
    serverUrl: `http://127.0.0.1:${capped.port}`,
    code: generateCode(),
    localPort: localSvc.address().port,
    quiet: true,
  });
  agent.start();
  await until(() => agent.getStatus().state === "connected");
  assert.equal(agent.getStatus().relayProtocol, 1);
  agent.stop();
  capped.close();
  console.log("ok: RELAY_PROTOCOL=1 caps relay protocol to 1");
}

// A relay that predates negotiation answers {t:"registered"} with no proto.
{
  const legacy = http.createServer();
  const { WebSocketServer } = await import("ws");
  const wss = new WebSocketServer({ server: legacy });
  wss.on("connection", (ws) => ws.on("message", () => ws.send(JSON.stringify({ t: "registered" }))));
  await new Promise((r) => legacy.listen(0, "127.0.0.1", r));
  const agent = new RelayAgent({ serverUrl: `http://127.0.0.1:${legacy.address().port}`, code: generateCode(), localPort: 1, quiet: true });
  agent.start();
  await until(() => agent.getStatus().state === "connected");
  assert.equal(agent.getStatus().relayProtocol, 1);
  agent.stop();
  wss.close();
  legacy.close();
  console.log("ok: relay without proto in `registered` counts as protocol 1");
}

relay.close();
localSvc.close();

// ---- tunnel level --------------------------------------------------------------
// Two E2ESessions wired back to back in memory (what the relay does, minus
// the relay).
async function tunnel(vI, vR, { iniBinary = true, resBinary = true } = {}) {
  const code = generateCode();
  const got = { initiator: [], responder: [] };
  const bins = { initiator: [], responder: [] };
  let ready = 0;
  const mk = (role, version, peer, withBinary) =>
    new E2ESession({
      role,
      code,
      version,
      send: (d) => queueMicrotask(() => void peer().onMessage(d)),
      onReady: () => ready++,
      onFrame: (f) => got[role].push(f),
      ...(withBinary ? { onBinary: (b) => bins[role].push(b) } : {}),
      onError: (m) => assert.fail(`${role}: ${m}`),
    });
  let ini, res;
  ini = mk("initiator", vI, () => res, iniBinary);
  res = mk("responder", vR, () => ini, resBinary);
  await ini.start();
  await until(() => ready === 2);
  // app frames go out right after ready; hello must precede them
  void ini.sendFrame({ t: "hreq", id: "1" });
  void res.sendFrame({ t: "hres", id: "1" });
  await until(() => got.initiator.length === 1 && got.responder.length === 1);
  return { ini, res, got, bins };
}

{
  const { ini, res, got } = await tunnel(2, 1);
  assert.equal(ini.peerVersion, 1);
  assert.equal(res.peerVersion, 2);
  assert.equal(ini.version, 1);
  assert.equal(res.version, 1);
  assert.equal(await ini.waitVersion(), 1);
  await assert.rejects(ini.sendBinary(BIN.HBODY, "req1", new Uint8Array([1])), /binary frames require v2/);
  // RangeError on v1 sendBinary must not kill the session or break counters
  void ini.sendFrame({ t: "ping", id: "after-range-err" });
  await until(() => got.responder.length === 2);
  assert.deepEqual(got.responder, [{ t: "hreq", id: "1" }, { t: "ping", id: "after-range-err" }], "hello must not reach the app");
  assert.deepEqual(got.initiator, [{ t: "hres", id: "1" }]);
  console.log("ok: v2 ↔ v1 tunnel settles on 1; hello is consumed; sendBinary rejects cleanly without breaking session");
}

{
  // Strict FIFO: sendBinary called while version is still null followed immediately
  // by sendFrame must preserve call order (HBODY before hreqend).
  const code = generateCode();
  const order = [];
  let ini, res;
  let queuedInOnReady = false;
  ini = new E2ESession({
    role: "initiator",
    code,
    version: 2,
    send: (d) => queueMicrotask(() => void res.onMessage(d)),
    onReady: () => {
      if (!queuedInOnReady) {
        queuedInOnReady = true;
        assert.equal(ini.version, null);
        void ini.sendBinary(BIN.HBODY, "fifo-1", new Uint8Array([9]));
        void ini.sendFrame({ t: "hreqend", id: "fifo-1" });
      }
    },
    onFrame: () => {},
    onBinary: () => {},
    onError: (m) => assert.fail(`ini: ${m}`),
  });
  res = new E2ESession({
    role: "responder",
    code,
    version: 2,
    send: (d) => setTimeout(() => void ini.onMessage(d), 25),
    onReady: () => {},
    onFrame: (f) => order.push(`frame:${f.t}`),
    onBinary: (b) => order.push(`binary:${b.id}`),
    onError: (m) => assert.fail(`res: ${m}`),
  });
  await ini.start();
  await until(() => order.length === 2);
  assert.deepEqual(order, ["binary:fifo-1", "frame:hreqend"]);
  console.log("ok: pre-negotiation sendBinary preserves strict FIFO before subsequent sendFrame");
}

{
  const { ini, res } = await tunnel(undefined, undefined, { iniBinary: false, resBinary: true });
  assert.equal(ini.version, 1);
  assert.equal(res.version, 1);
  console.log("ok: E2ESession without onBinary defaults to version 1 so v2 responder stays JSON");
}

{
  const { ini, res, bins } = await tunnel(2, 2);
  assert.equal(ini.version, 2);
  assert.equal(res.version, 2);
  assert.equal(await ini.waitVersion(), 2);
  await ini.sendBinary(BIN.HBODY, "req1", new Uint8Array([1, 2, 3, 4]));
  await until(() => bins.responder.length === 1);
  assert.equal(bins.responder[0].kind, BIN.HBODY);
  assert.equal(bins.responder[0].id, "req1");
  assert.deepEqual([...bins.responder[0].data], [1, 2, 3, 4]);
  console.log("ok: v2 ↔ v2 tunnel settles on 2 and passes encrypted binary frames");
}

{
  const { ini, res } = await tunnel(undefined, undefined);
  assert.equal(ini.version, TUNNEL_VERSION);
  assert.equal(res.version, TUNNEL_VERSION);
  console.log(`ok: default sessions with onBinary settle on TUNNEL_VERSION (${TUNNEL_VERSION})`);
}

console.log("All negotiation tests passed ✓");
process.exit(0);