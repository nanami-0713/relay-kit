// Registration gate (PROTOCOL.md §3): with a registration key configured,
// only agents presenting it may register; a rejected register must not
// preempt the real agent; unregistered sockets cannot drive tunnels; agents
// that never register are closed; a pairing's phone sockets are capped.
import assert from "node:assert";
import http from "node:http";
import { WebSocket } from "ws";
import { startRelayServer } from "./fixtures/relay-server.mjs";
import { RelayAgent } from "../packages/agent/src/index.ts";
import { RelayTunnelClient } from "../packages/client/src/index.ts";
import { deriveRoutingToken, generateCode, sha256Hex } from "../packages/core/src/index.ts";

const KEY = "s3cret-registration-key";
const localSvc = http.createServer((req, res) => res.writeHead(200).end("ok"));
await new Promise((r) => localSvc.listen(0, "127.0.0.1", r));
const relay = await startRelayServer(0, { registrationKey: KEY, registerTimeoutMs: 300, maxPhonesPerRoom: 3 });
const serverUrl = `http://127.0.0.1:${relay.port}`;
const code = generateCode();
const th = await sha256Hex(await deriveRoutingToken(code));
const localPort = localSvc.address().port;

const until = (cond, ms = 5_000) =>
  new Promise((resolve, reject) => {
    const t0 = Date.now();
    const tick = () => (cond() ? resolve() : Date.now() - t0 > ms ? reject(new Error("timeout")) : setTimeout(tick, 20));
    tick();
  });
const rawAgent = () => new WebSocket(`ws://127.0.0.1:${relay.port}/agent?th=${th}`);
const closed = (ws) => new Promise((r) => ws.on("close", (code) => r(code)));

// 1. Missing key → 4003, agent parks in "error" and does not retry.
{
  const diags = [];
  const a = new RelayAgent({ serverUrl, code, localPort, quiet: true, onDiag: (e) => diags.push(e) });
  a.start();
  await until(() => diags.some((e) => e.type === "disconnect"));
  await new Promise((r) => setTimeout(r, 1_500)); // a retry would have fired after 1 s
  assert.equal(a.getStatus().state, "error");
  assert.match(a.getStatus().lastError, /registration key/);
  assert.equal(diags.filter((e) => e.type === "connect").length, 1, "must not retry after 4003");
  const d = diags.find((e) => e.type === "disconnect");
  assert.equal(d.code, 4003);
  assert.equal(d.nextRetryMs, null);
  a.stop();
  console.log("ok: agent without key rejected with 4003, no retry loop");
}

// The real agent, with the key.
const agent = new RelayAgent({ serverUrl, code, localPort, quiet: true, registrationKey: KEY });
agent.start();
await until(() => agent.getStatus().state === "connected");
console.log("ok: agent with key registers");

const phone = new RelayTunnelClient({ serverUrl, code, quiet: true });
await phone.connect();
assert.equal((await phone.fetch("/")).status, 200);

// 2. A rogue register with a wrong key must not preempt the real agent.
{
  const ws = rawAgent();
  await new Promise((r) => ws.on("open", r));
  ws.send(JSON.stringify({ t: "register", tokenHash: th, key: "wrong" }));
  assert.equal(await closed(ws), 4003);
  assert.equal(agent.getStatus().state, "connected");
  assert.equal((await phone.fetch("/")).status, 200);
  console.log("ok: wrong-key register rejected without preempting the real agent");
}

// 3. An unregistered socket cannot inject frames into the pairing's tunnels.
{
  const ws = rawAgent();
  await new Promise((r) => ws.on("open", r));
  for (let i = 1; i <= 20; i++) {
    ws.send(JSON.stringify({ t: "wmsg", id: `t${i}`, b: Buffer.from("garbage").toString("base64") }));
    ws.send(JSON.stringify({ t: "wclose", id: `t${i}`, code: 1000 }));
  }
  await new Promise((r) => setTimeout(r, 100));
  assert.equal((await phone.fetch("/")).status, 200, "tunnel must survive injection attempts");
  console.log("ok: unregistered socket cannot inject wmsg/wclose");

  // 4. …and is closed once the registration window passes.
  assert.equal(await closed(ws), 1008);
  console.log("ok: socket that never registers is closed (1008)");
}

// 5. Phone sockets per pairing are capped (3 here; one is the client above).
{
  const rt = await deriveRoutingToken(code);
  const open = [];
  for (let i = 0; i < 2; i++) {
    const p = new WebSocket(`ws://127.0.0.1:${relay.port}/c/${rt}/__alma_e2e__`);
    await new Promise((r, j) => (p.on("open", r), p.on("error", j)));
    open.push(p);
  }
  const extra = new WebSocket(`ws://127.0.0.1:${relay.port}/c/${rt}/__alma_e2e__`);
  const status = await new Promise((r) => {
    extra.on("unexpected-response", (_req, res) => r(res.statusCode));
    extra.on("open", () => r("opened"));
    extra.on("error", () => {});
  });
  assert.equal(status, 503);
  for (const p of open) p.close();
  console.log("ok: phone sockets beyond the per-pairing cap get 503");
}

phone.close();
agent.stop();
relay.close();
localSvc.close();
console.log("All registration tests passed ✓");
process.exit(0);