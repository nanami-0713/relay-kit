// E2E against the REAL Workers implementation (not the Node fixture): boots
// `wrangler dev` (local miniflare: real Durable Object + Hibernation API +
// storage) and runs the live tests against it. This is the coverage CI gets
// for the deployed shape — the fixture in test/fixtures/relay-server.mjs is a
// hand-kept protocol twin and can silently drift from workers/relay/src.
//
//   node test/workers.mjs        (or: npm run test:dev)

import { spawn } from "node:child_process";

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
    if (!(h.ok === true && h.edition === "workers" && Number.isInteger(h.protocol) && typeof h.version === "string")) {
      throw new Error(`unexpected /healthz: ${JSON.stringify(h)}`);
    }
    console.log(`ok: /healthz → ${JSON.stringify(h)}`);
    // --proxy "" forces a DIRECT connection (the default in live.mjs is a
    // developer-machine proxy that CI and most machines don't have)
    await run("node", ["test/live.mjs", "--server", server, "--proxy", ""]);
    await run("node", ["test/live-pending.mjs", "--server", server]);
  } finally {
    kill();
  }
}

// Same Worker, now with a registration key configured (PROTOCOL.md §3).
{
  const key = `dev-key-${Date.now()}`;
  const { server, kill } = await startDev(PORT + 1, ["--var", `RELAY_REGISTRATION_KEY:${key}`, "--persist-to", ".wrangler/state-keyed"]);
  try {
    await run("node", ["test/live-registration.mjs", "--server", server, "--key", key]);
  } finally {
    kill();
  }
}

console.log("\nWorkers e2e passed ✓  (real DO + hibernation + storage)");
