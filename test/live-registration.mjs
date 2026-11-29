// Registration gate against a relay that was started WITH a registration key
// (PROTOCOL.md §3): agents without / with a wrong key get 4003 and do not
// retry, a rejected register does not preempt the real agent, and a socket
// that never registers is closed (1008) after the registration window.
//
//   node test/live-registration.mjs --server <url> --key <registration key>
//
// test/workers.mjs runs it against `wrangler dev --var RELAY_REGISTRATION_KEY:…`.
import assert from "node:assert";
import http from "node:http";
import { WebSocket } from "ws";
import { RelayAgent } from "../packages/agent/src/index.ts";
import { RelayTunnelClient } from "../packages/client/src/index.ts";
import { deriveRoutingToken, generateCode, sha256Hex } from "../packages/core/src/index.ts";

function arg(name) {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 ? process.argv[i + 1] : undefined;
}
const serverUrl = arg("server");
const KEY = arg("key");
if (!serverUrl || !KEY) {
  console.error("usage: node test/live-registration.mjs --server <url> --key <registration key>");
  process.exit(1);
}
const wsBase = serverUrl.replace(/\/+$/, "").replace(/^http/, "ws");

const localSvc = http.createServer((req, res) => res.writeHead(200).end("ok"));
await new Promise((r) => localSvc.listen(0, "127.0.0.1", r));
const localPort = localSvc.address().port;
const code = generateCode();
const th = await sha256Hex(await deriveRoutingToken(code));

const until = (cond, ms = 15_000) =>
  new Promise((resolve, reject) => {
    const t0 = Date.now();
    const tick = () => (cond() ? resolve() : Date.now() - t0 > ms ? reject(new Error("timeout")) : setTimeout(tick, 20));
    tick();
  });
const closed = (ws) => new Promise((r) => ws.on("close", (c) => r(c)));

// 1. No key → 4003, parked in "error", no retry.
{
  const diags = [];
  const a = new RelayAgent({ serverUrl, code, localPort, proxy: "", quiet: true, onDiag: (e) => diags.push(e) });
  a.start();
  await until(() => diags.some((e) => e.type === "disconnect"));
  await new Promise((r) => setTimeout(r, 1_500));
  assert.equal(diags.find((e) => e.type === "disconnect").code, 4003);
  assert.equal(diags.filter((e) => e.type === "connect").length, 1, "must not retry after 4003");
  assert.equal(a.getStatus().state, "error");
  a.stop();
  console.log("ok: agent without key rejected with 4003, no retry loop");
}

// The real agent, with the key.
const agent = new RelayAgent({ serverUrl, code, localPort, proxy: "", quiet: true, registrationKey: KEY });
agent.start();
await until(() => agent.getStatus().state === "connected");
const phone = new RelayTunnelClient({ serverUrl, code, quiet: true });
await phone.connect();
assert.equal((await phone.fetch("/")).status, 200);
console.log("ok: agent with key registers, tunnel works");

// 2. Wrong key does not preempt.
{
  const ws = new WebSocket(`${wsBase}/agent?th=${th}`);
  await new Promise((r) => ws.on("open", r));
  ws.send(JSON.stringify({ t: "register", tokenHash: th, key: "wrong" }));
  assert.equal(await closed(ws), 4003);
  assert.equal(agent.getStatus().state, "connected");
  assert.equal((await phone.fetch("/")).status, 200);
  console.log("ok: wrong-key register rejected without preempting the real agent");
}

// 3. A socket that never registers is closed after the window (10 s server-side;
//    miniflare may deliver an alarm-initiated close a few seconds later).
{
  const ws = new WebSocket(`${wsBase}/agent?th=${th}`);
  await new Promise((r) => ws.on("open", r));
  const t0 = Date.now();
  assert.equal(await closed(ws), 1008);
  console.log(`ok: socket that never registers closed with 1008 after ${((Date.now() - t0) / 1000).toFixed(1)} s`);
  assert.equal((await phone.fetch("/")).status, 200);
}

phone.close();
agent.stop();
localSvc.close();
console.log("All live registration tests passed ✓");
process.exit(0);