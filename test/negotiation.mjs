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
import { E2ESession, RELAY_PROTOCOL_VERSION, TUNNEL_VERSION, deriveRoutingToken, generateCode, sha256Hex } from "../packages/core/src/index.ts";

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
async function tunnel(vI, vR) {
  const code = generateCode();
  const got = { initiator: [], responder: [] };
  let ready = 0;
  const mk = (role, version, peer) =>
    new E2ESession({
      role,
      code,
      version,
      send: (d) => queueMicrotask(() => void peer().onMessage(d)),
      onReady: () => ready++,
      onFrame: (f) => got[role].push(f),
      onError: (m) => assert.fail(`${role}: ${m}`),
    });
  let ini, res;
  ini = mk("initiator", vI, () => res);
  res = mk("responder", vR, () => ini);
  await ini.start();
  await until(() => ready === 2);
  // app frames go out right after ready; hello must precede them
  void ini.sendFrame({ t: "hreq", id: "1" });
  void res.sendFrame({ t: "hres", id: "1" });
  await until(() => got.initiator.length === 1 && got.responder.length === 1);
  return { ini, res, got };
}

{
  const { ini, res, got } = await tunnel(2, 1);
  assert.equal(ini.peerVersion, 1);
  assert.equal(res.peerVersion, 2);
  assert.equal(ini.version, 1);
  assert.equal(res.version, 1);
  assert.deepEqual(got.responder, [{ t: "hreq", id: "1" }], "hello must not reach the app");
  assert.deepEqual(got.initiator, [{ t: "hres", id: "1" }]);
  console.log("ok: v2 ↔ v1 tunnel settles on 1; hello is consumed");
}

{
  const { ini, res } = await tunnel(2, 2);
  assert.equal(ini.version, 2);
  assert.equal(res.version, 2);
  console.log("ok: v2 ↔ v2 tunnel settles on 2");
}

{
  const { ini, res } = await tunnel(undefined, undefined);
  assert.equal(ini.version, TUNNEL_VERSION);
  assert.equal(res.version, TUNNEL_VERSION);
  console.log(`ok: default sessions settle on TUNNEL_VERSION (${TUNNEL_VERSION})`);
}

console.log("All negotiation tests passed ✓");
process.exit(0);