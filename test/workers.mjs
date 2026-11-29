// E2E against the REAL Workers implementation (not the Node fixture): boots
// `wrangler dev` (local miniflare: real Durable Object + Hibernation API +
// storage) and runs the live tests against it. This is the coverage CI gets
// for the deployed shape — the fixture in test/fixtures/relay-server.mjs is a
// hand-kept protocol twin and can silently drift from workers/relay/src.
//
//   node test/workers.mjs        (or: npm run test:dev)

import assert from "node:assert";
import crypto from "node:crypto";
import http from "node:http";
import net from "node:net";
import { spawn } from "node:child_process";
import { WebSocket, WebSocketServer } from "ws";
import { RelayAgent } from "../packages/agent/src/index.ts";
import { RelayTunnelClient } from "../packages/client/src/index.ts";
import { RELAY_PROTOCOL_VERSION, deriveRoutingToken, generateCode, sha256Hex } from "../packages/core/src/index.ts";

const PORT = Number(process.env.RELAY_DEV_PORT ?? 8787);

function run(cmd, args) {
  return new Promise((resolve, reject) => {
    const p = spawn(cmd, args, { stdio: "inherit" });
    p.on("exit", (code) => (code === 0 ? resolve() : reject(new Error(`${cmd} ${args.join(" ")} exited ${code}`))));
    p.on("error", reject);
  });
}

// Boot `wrangler dev` and wait until it answers HTTP. Process group, so
// workerd (child of wrangler) dies with it.
async function startDev(port, extra = []) {
  const server = `http://127.0.0.1:${port}`;
  const wrangler = spawn("npx", ["wrangler", "dev", "--port", String(port), ...extra], {
    cwd: "workers/relay",
    stdio: ["ignore", "pipe", "pipe"],
    detached: true,
    env: { ...process.env, WRANGLER_SEND_METRICS: "false", CI: "true" },
  });
  let boot = "";
  wrangler.stdout.on("data", (d) => (boot += d));
  wrangler.stderr.on("data", (d) => (boot += d));
  const kill = () => {
    try {
      process.kill(-wrangler.pid, "SIGTERM");
    } catch {}
  };
  process.on("exit", kill);
  // any HTTP answer (404 included) means the worker is accepting connections
  for (let i = 0; i < 120; i++) {
    await new Promise((r) => setTimeout(r, 500));
    try {
      await fetch(`${server}/`);
      console.log(`wrangler dev up on ${server}${extra.length ? ` (${extra.join(" ")})` : ""}`);
      return { server, kill };
    } catch {}
  }
  console.error(`wrangler dev never came up on ${server}:\n${boot}`);
  kill();
  process.exit(1);
}

{
  const { server, kill } = await startDev(PORT);
  try {
    const h = await (await fetch(`${server}/healthz`)).json();
    if (!(h.ok === true && h.edition === "workers" && h.protocol === RELAY_PROTOCOL_VERSION && typeof h.version === "string")) {
      throw new Error(`unexpected /healthz: ${JSON.stringify(h)}`);
    }
    console.log(`ok: /healthz → ${JSON.stringify(h)}`);
    // --proxy "" forces a DIRECT connection (the default in live.mjs is a
    // developer-machine proxy that CI and most machines don't have)
    await run("node", ["test/live.mjs", "--server", server, "--proxy", ""]);
    await run("node", ["test/live-pending.mjs", "--server", server]);

    // Real Worker DO resume + webSocketClose handshake + 240 KiB parked-frame check:
    // drop the agent TCP link (1006) via a local forwarder while the phone is
    // connected, queue 4 x 60 KiB frames + an HTTP request while parked, and
    // verify the real Worker DO stores and replays all 240 KiB on resume.
    const svc = http.createServer((_req, res) => res.writeHead(200).end("worker-resumed"));
    const svcWss = new WebSocketServer({ noServer: true });
    svc.on("upgrade", (req, sock, head) => {
      svcWss.handleUpgrade(req, sock, head, (ws) => {
        ws.on("message", (d, b) => ws.send(d, { binary: b }));
      });
    });
    await new Promise((r) => svc.listen(0, "127.0.0.1", r));
    const conns = new Set();
    const proxy = net.createServer((c) => {
      const u = net.connect(PORT, "127.0.0.1");
      conns.add(c);
      conns.add(u);
      c.pipe(u);
      u.pipe(c);
      const drop = () => {
        conns.delete(c);
        conns.delete(u);
        c.destroy();
        u.destroy();
      };
      c.on("error", drop);
      u.on("error", drop);
      c.on("close", drop);
      u.on("close", drop);
    });
    await new Promise((r) => proxy.listen(0, "127.0.0.1", r));
    const code = generateCode();
    const agent = new RelayAgent({
      serverUrl: `http://127.0.0.1:${proxy.address().port}`,
      code,
      localPort: svc.address().port,
      proxy: "",
      quiet: true,
    });
    agent.start();
    const until = (cond, ms = 10_000) =>
      new Promise((resolve, reject) => {
        const t0 = Date.now();
        const tick = () => (cond() ? resolve() : Date.now() - t0 > ms ? reject(new Error("timeout")) : setTimeout(tick, 20));
        tick();
      });
    await until(() => agent.getStatus().state === "connected");
    const phone = new RelayTunnelClient({ serverUrl: server, code, quiet: true });
    await phone.connect();
    const sock = await phone.openSocket("/");
    const echoed = [];
    sock.onmessage = (d) => echoed.push(d);
    assert.equal((await phone.fetch("/")).text(), "worker-resumed");

    for (const s of [...conns]) s.destroy();
    conns.clear();
    await until(() => agent.getStatus().state !== "connected");
    assert.equal(phone.state, "ready", "Worker DO must keep phone open during resume grace");
    const bins = Array.from({ length: 4 }, (_, i) => crypto.randomBytes(60 * 1024).fill(i + 1));
    for (const b of bins) sock.send(b);
    const inflight = phone.fetch("/");
    await until(() => agent.getStatus().state === "connected", 10_000);
    assert.equal((await inflight).text(), "worker-resumed");
    await until(() => echoed.length === 4, 5_000);
    for (let i = 0; i < 4; i++) {
      assert.equal(Buffer.compare(Buffer.from(echoed[i]), bins[i]), 0, `Worker parked binary frame ${i} mismatch`);
    }
    console.log("ok: real Worker DO resumed parked phone + 240 KiB frames across 1006 agent drop");

    // Verify real Worker DO close handshake (no 10s CLOSING stall) + wclose sanitization:
    {
      const c2 = generateCode();
      const rt2 = await deriveRoutingToken(c2);
      const th2 = await sha256Hex(rt2);
      const wsBase = server.replace(/^http/, "ws");
      const aRaw = new WebSocket(`${wsBase}/agent?th=${th2}`);
      await new Promise((r) => aRaw.once("open", r));
      aRaw.send(JSON.stringify({ t: "register", tokenHash: th2, proto: 2 }));
      await new Promise((r) => aRaw.once("message", r));

      const wopenId = new Promise((r) =>
        aRaw.on("message", (d, isBin) => {
          if (!isBin) {
            const m = JSON.parse(d.toString());
            if (m.t === "wopen") r(m.id);
          }
        }),
      );
      const gotPhoneMsg = new Promise((r) =>
        aRaw.on("message", (_d, isBin) => {
          if (isBin) r();
        }),
      );
      const pRaw = new WebSocket(`${wsBase}/c/${rt2}/__alma_e2e__`);
      const pClosed = new Promise((r) => pRaw.once("close", (c, reason) => r({ code: c, reason: reason.toString() })));
      const [tid] = await Promise.all([wopenId, new Promise((r) => pRaw.once("open", r))]);
      pRaw.send("probe");
      await gotPhoneMsg;
      aRaw.send(JSON.stringify({ t: "wclose", id: tid, code: 1006, reason: "中".repeat(100) }));
      const got = await Promise.race([
        pClosed,
        new Promise((_, rej) => setTimeout(() => rej(new Error("Worker wclose timed out")), 2_000)),
      ]);
      if (got.code !== 1000 || Buffer.byteLength(got.reason) > 120) {
        throw new Error(`unexpected Worker wclose sanitization: ${JSON.stringify(got)}`);
      }

      // Client-initiated close against Worker DO must echo close quickly instead of stalling in CLOSING:
      const tClose0 = Date.now();
      const aClosed = new Promise((r) => aRaw.once("close", () => r(Date.now() - tClose0)));
      aRaw.close(1000, "bye");
      const elapsed = await Promise.race([
        aClosed,
        new Promise((_, rej) => setTimeout(() => rej(new Error("Worker webSocketClose handshake stalled")), 2_000)),
      ]);
      console.log(`ok: real Worker DO wclose sanitization + webSocketClose handshake (${elapsed}ms)`);
    }

    phone.close();
    agent.stop();
    proxy.close();
    svcWss.close();
    svc.close();
  } finally {
    kill();
  }
}

// Same Worker, now with a registration key + short resume grace configured (PROTOCOL.md §3).
{
  const key = `dev-key-${Date.now()}`;
  const { server, kill } = await startDev(PORT + 1, [
    "--var",
    `RELAY_REGISTRATION_KEY:${key}`,
    "--var",
    "RESUME_GRACE_MS:600",
    "--persist-to",
    ".wrangler/state-keyed",
  ]);
  try {
    await run("node", ["test/live-registration.mjs", "--server", server, "--key", key]);

    // Real Worker DO teardown & resume-limit paths (1000 close, preemption, >256 KiB park cap, 600ms alarm):
    const wsBase = server.replace(/^http/, "ws");
    const openPairedRaw = async () => {
      const c = generateCode();
      const rt = await deriveRoutingToken(c);
      const th = await sha256Hex(rt);
      const a = new WebSocket(`${wsBase}/agent?th=${th}`);
      await new Promise((r) => a.once("open", r));
      a.send(JSON.stringify({ t: "register", tokenHash: th, key, proto: 2, resume: [] }));
      await new Promise((r) => a.once("message", r));
      const wopenId = new Promise((r) =>
        a.on("message", (d, isBin) => {
          if (!isBin) {
            const m = JSON.parse(d.toString());
            if (m.t === "wopen") r(m.id);
          }
        }),
      );
      const gotPhoneMsg = new Promise((r) =>
        a.on("message", (_d, isBin) => {
          if (isBin) r();
        }),
      );
      const p = new WebSocket(`${wsBase}/c/${rt}/__alma_e2e__`);
      const closed = new Promise((r) => p.once("close", (code, reason) => r({ code, reason: reason.toString() })));
      await Promise.all([wopenId, new Promise((r) => p.once("open", r))]);
      p.send("probe");
      await gotPhoneMsg;
      return { th, a, p, closed };
    };

    // 1. Intentional agent close(1000) tears down phone immediately with 1011
    {
      const { a, closed } = await openPairedRaw();
      a.close(1000, "bye");
      const got = await Promise.race([
        closed,
        new Promise((_, rej) => setTimeout(() => rej(new Error("Worker 1000 teardown timed out")), 2_000)),
      ]);
      assert.equal(got.code, 1011);
      console.log("ok: real Worker DO intentional 1000 close closes phone with 1011");
    }

    // 2. Preemption with resume:[] closes non-resumed phone with 1011
    {
      const { th, a, closed } = await openPairedRaw();
      const aPreempted = new Promise((r) => a.once("close", (code) => r(code)));
      const a2 = new WebSocket(`${wsBase}/agent?th=${th}`);
      await new Promise((r) => a2.once("open", r));
      a2.send(JSON.stringify({ t: "register", tokenHash: th, key, proto: 2, resume: [] }));
      await new Promise((r) => a2.once("message", r));
      assert.equal(await aPreempted, 4000);
      const got = await Promise.race([
        closed,
        new Promise((_, rej) => setTimeout(() => rej(new Error("Worker preemption phone close timed out")), 2_000)),
      ]);
      assert.equal(got.code, 1011);
      a2.close(1000, "done");
      console.log("ok: real Worker DO preemption closes non-resumed phone with 1011");
    }

    // 3. Exceeding 256 KiB parked buffer while agent is offline closes phone with 1011
    {
      const { a, p, closed } = await openPairedRaw();
      const aGone = new Promise((r) => a.once("close", r));
      a.terminate();
      await aGone;
      const big = crypto.randomBytes(60 * 1024);
      for (let i = 0; i < 5; i++) {
        if (p.readyState === WebSocket.OPEN) p.send(big);
      }
      const got = await Promise.race([
        closed,
        new Promise((_, rej) => setTimeout(() => rej(new Error("Worker parked-cap overflow timed out")), 2_000)),
      ]);
      assert.equal(got.code, 1011);
      console.log("ok: real Worker DO >256 KiB parked overflow closes phone with 1011");
    }

    // 4. Expired RESUME_GRACE_MS (600ms) closes parked phone via DO alarm with 1011
    {
      const { a, closed } = await openPairedRaw();
      a.terminate();
      const got = await Promise.race([
        closed,
        new Promise((_, rej) => setTimeout(() => rej(new Error("Worker alarm grace expiry timed out")), 3_000)),
      ]);
      assert.equal(got.code, 1011);
      console.log("ok: real Worker DO alarm closes expired parked phone with 1011");
    }
  } finally {
    kill();
  }
}

console.log("\nWorkers e2e passed ✓  (real DO + hibernation + storage)");
