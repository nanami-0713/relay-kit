# Changelog

## 0.3.0 — 2026-11-30

- **Protocol v2 across both hops (`RELAY_PROTOCOL_VERSION = 2`, `TUNNEL_VERSION = 2`):**
  - **Binary framing (`BIN.{HCHUNK,HBODY,WBIN,WTEXT}`):** eliminates the double
    base64+JSON encoding tax on both the `agent ↔ relay` hop and inside the
    E2E ciphertext stream (`[kind:u8][idLen:u8][id][payload]`), while retaining
    full backward compatibility when either peer negotiates v1.
  - **Streamed request bodies (`hreq.stream`, `HBODY`, `hreqend`, `hack`):**
    `client.fetch()` and `client.fetchStream()` keep known-length bodies
    `<= 512 KiB` inline (`Content-Length` preserved) and automatically stream
    large (`> 512 KiB`) and `ReadableStream` uploads in `64 KiB` slices under a
    `1 MiB` per-request `hack` credit window, lifting the ~700 KB CF Workers
    single-frame upload ceiling to multi-MB uploads.
  - **Streaming responses & per-stream flow control (`fetchStream()`, `ack`):**
    `RelayTunnelClient.fetchStream()` resolves as soon as `hres` arrives with a
    live `ReadableStream<Uint8Array>`; `E2EResponder` bounds each HTTP/WS stream
    by `STREAM_WINDOW = 1 MiB` via `AckBatcher` (`ack`), so a slow/stalled
    stream never head-of-line blocks other concurrent requests on the tunnel.
  - **Seamless agent `resume` (`30s` grace) + preemption cleanup:** unexpected
    agent disconnects (`code !== 1000`) park open phone tunnels (`park:<id>` in
    DO storage, capped at 256 frames / 256 KiB) and replay them when the agent
    reconnects with `resume`; intentional `1000` closes and unresumed
    preemptions close old phones immediately with `1011` instead of leaving
    black-hole sockets.
  - **CF Hibernation close handshake & close sanitization + `LOCATION_HINT`:**
    `RelayRoom.webSocketClose` completes the WebSocket close handshake (fixing
    the ~10 s `CLOSING → 1006` stall), `wclose` sanitizes close codes
    (`1000` / `3000–4999`) and truncates UTF-8 close reasons (`≤ 120` bytes),
    and `workers/relay` accepts optional `LOCATION_HINT` and `RESUME_GRACE_MS`.
  - New tests: `test/v2-streams.mjs`, `test/resume.mjs`, plus multi-MB live
    Worker upload/stream and DO resume coverage in `test/live.mjs` and
    `test/workers.mjs`.

- **Version negotiation, on both hops — reserved now so later frame-format
  changes don't need a flag day.** Foundation for the Protocol v2 framing and
  streaming changes above.
  - agent ↔ relay: `register` offers `proto`, `registered` answers
    `min(agent, relay)`; missing = 1 either way. `RelayAgent.getStatus()`
    gains `relayProtocol`; relays accept `RELAY_PROTOCOL` to cap the offer
    (kill switch). PROTOCOL.md §3.1.
  - phone ↔ agent: each E2E side's first encrypted frame is
    `{t:"hello", v}`; both use the minimum, assuming v1 until the peer's
    first frame arrives. Encrypted and counter-bound, so a relay can't
    downgrade it; the handshake transcript is unchanged. New
    `E2ESession.peerVersion` / `.version`, exports `RELAY_PROTOCOL_VERSION`
    / `TUNNEL_VERSION`. PROTOCOL.md §4.1.
  - Interop checked against the published 0.2.4 packages in both
    directions (old agent ↔ new client, new agent ↔ old client): v1 peers
    ignore `hello` and the extra fields.
- **`GET /healthz`** on both relays: `{ok, edition, version, protocol}`.
  AGENTS.md now verifies deployments with it.
- New test: `test/negotiation.mjs` (`npm run test:negotiation`).

- **Optional registration key.** Set `RELAY_REGISTRATION_KEY` on the relay
  (`wrangler secret put`, or env / `startRelayServer(port, { registrationKey })`
  for the Node relay) and `register` must carry it as `key`; otherwise
  `{t:"error"}` + close `4003`. The check runs *before* preemption, so a
  rejected register can't kick the real agent. `RelayAgent({ registrationKey })`
  / `relay-agent --key` (or `RELAY_REGISTRATION_KEY`) sends it; on `4003` the
  agent parks in `error` instead of retrying. Unset = open relay, as before.
- **Relay hardening (both servers):** frames from an agent socket that isn't
  the registered one (unregistered, or replaced and still closing) are
  dropped — previously any socket on `/agent?th=…` could inject
  `wmsg`/`wclose` into the pairing's phone tunnels. Agents must register
  within 10 s (else close `1008`), and a pairing holds at most 256 phone
  sockets (beyond that the upgrade gets HTTP 503).
- PROTOCOL.md §3/§9, README, SECURITY.md, AGENTS.md updated. New tests:
  `test/registration.mjs` (`npm run test:registration`) and
  `test/live-registration.mjs`, which `test:dev` runs against a second
  `wrangler dev` started with a key.

- **E2E: dropped frames are now detected (security fix).** `GcmStream.open`
  used to reject only `counter <= highest seen`, which stops replays but
  lets a relay silently delete any frame in between — e.g. one `hchunk`,
  leaving the phone a truncated/spliced body that still ends in a valid
  `hend`. The receiver now accepts only the exact next counter (replay,
  reorder and drop all kill the session), and advances it only after the
  frame authenticates. Honest peers are unaffected: they already send
  consecutive counters from 0. PROTOCOL.md §2.3 updated; new test
  `test/gcm-stream.mjs` (`npm run test:gcm`).

## 0.2.5 — 2026-11-01

The two field failures every magpie-relay phone user hits, made legible —
and one of them made self-healing.

- **Client: "relay unreachable" and "relay OK, agent offline" are now
  different failures.** `RelayTunnelClient` tracks the connect phase:
  `connectTimeoutMs` (20s, unchanged) covers opening the WebSocket; once it
  opens, a new `handshakeTimeoutMs` (default 70s) covers the E2E handshake.
  The 70s budget outlives the relay's 60s no-agent window, so an offline
  desktop side now surfaces as the server's `4404 No agent connected` close
  (with its actionable hint) instead of a local "timed out" that was
  indistinguishable from a blocked network path. New `socket-open` diag
  event and a `phase: "socket" | "handshake" | "ready"` field on `failed`
  events; phase-specific timeout messages.
- **Agent: opt-in pairing reclaim (`reclaimMs`).** Spec default unchanged —
  a 4000 takeover parks the agent in `replaced` until an explicit
  `reconnect()`. Appliances (magpie-relay's `start.mjs`) can now opt in:
  after the delay the agent re-registers and takes the pairing back, ×2
  backoff per contested reclaim (stable = held ≥ 60s), capped at
  `reclaimMaxMs` (default 10 min). Fixes the "preempted once by a zombie
  laptop, offline until someone restarts me" failure mode.
- Fixture relay: `startRelayServer(port, { noAgentTimeoutMs })` so tests can
  shrink the 60s window. No wire-protocol changes; both new options are
  optional. PROTOCOL.md §3/§5/§9 updated. New test: `test/agent-offline.mjs`
  (`npm run test:offline`).

## 0.2.4 — 2026-10-31

Connection diagnostics on both ends — the "why won't it connect" pass. Born
from a real session of exactly that: a relay that wouldn't stay up and an
agent side with zero log output.

- **`RelayAgent` now says why it can't connect / why it dropped.** New
  optional `onDiag(e: RelayDiagEvent)` callback plus a default one-line
  `[RelayAgent]` console log per event (opt out with `quiet: true`; `onDiag`
  still fires). Events: `connect{server,proxy,attempt}` (every attempt prints
  the target host and whether a proxy is actually in play — env vars make
  this non-obvious), `connected{attempt,ms}`, `disconnect{code,reason,error,hint,lastedMs,nextRetryMs,attempt}`,
  `replaced{hint,lastedMs}`, `heartbeat-missed{lastedMs}`.
- **Disconnect classifier**: close codes per PROTOCOL.md §9 (4000 preemption,
  other 4xxx policy, 1001 going-away, 1006 silent death, 1015 TLS) plus Node
  errno behind them (ECONNREFUSED / ENOTFOUND / ETIMEDOUT / ECONNRESET /
  certificate errors) — each with a one-line hint. A bare `close 1006` log
  line no longer hides `connect ECONNREFUSED`.
- **`RelayTunnelClient` gets the minimal counterpart**: `onDiag` +
  `[RelayClient]` console lines for tunnel establishment failures and
  abnormal closes (1011 agent-offline, 4404 no-agent, 1006 radio-drop, wrong
  code, …), each with a hint.
- No protocol changes, no new dependencies; every new option is optional.
  `@hsinsekai-nanami/agent` and `@hsinsekai-nanami/client` jump 0.2.2 →
  0.2.4 (0.2.3 was server-side only and never cut as packages); core is
  unchanged at 0.2.2.

## 0.2.3 — 2026-10-31

Server hardening ahead of going public:

- **Early-frame buffer byte cap (64 KiB) on both servers** (Worker + Node
  fixture, parity). The frame-count cap alone allowed 256 × 1 MiB ≈ 256 MB of
  DO storage abuse per room from an unauthenticated client on a public relay;
  a legit handshake totals <1 KB, so the cap is invisible to honest clients.
  PROTOCOL.md §5 now documents the limit.

## 0.2.2 — 2026-10-31

Published to npm as `@hsinsekai-nanami/{core,agent,client}` (the bare name
`relay-kit` on npm belongs to an unrelated project).

- **Tarballs now ship compiled ESM (`dist/` + `.d.ts`) alongside the TS
  source.** 0.2.1 shipped source-only, which cannot be imported directly from
  `node_modules` — Node refuses to type-strip inside `node_modules`
  (`ERR_UNSUPPORTED_NODE_MODULES_TYPE_STRIPPING`), so only bundler users could
  consume it. With `dist/`, plain `node` (≥18) works; `relay-agent` CLI bin
  now points at `dist/cli.js`. 0.2.1 on npm is deprecated in favor of 0.2.2.
- Engine floors relaxed to Node ≥ 18 now that published artifacts are plain
  ESM (the repo itself still needs Node ≥ 23 to run tests directly on TS
  sources).

## 0.2.1 — 2026-10-31

Open-source readiness pass (full review → fixes):

- **Replay protection (behavior fix):** `GcmStream.open` now rejects any frame
  whose counter is ≤ the highest seen; a duplicated frame kills the session
  with a clear error instead of silently corrupting streams. Both ends check.
  PROTOCOL.md §2.3 updated to match (the old "monotonic counter ⇒ replay-proof"
  claim was about the sender only).
- **`hcancel`/`herr` semantics aligned:** agents now answer a cancelled
  request with best-effort `herr("cancelled")` (PROTOCOL.md §4), and the
  reference client's `fetch()` accepts an `AbortSignal` — aborting settles
  locally, sends `hcancel`, and leaves the tunnel healthy. New smoke test T6.
- **The real Worker is now tested in CI:** `test/workers.mjs` boots
  `wrangler dev` (miniflare) and runs the live e2e pair against the actual
  Durable Object code, closing the "fixture-only coverage" gap.
- **Type checking:** `tsc --noEmit` (`npm run typecheck`) over packages and
  the worker; two latent annotation bugs fixed (`hkdfWithLabel` param type,
  worker `#openTunnel` agent type).
- **Docs:** PROTOCOL.md gains a close-code quick reference (§9), size limits
  incl. the Cloudflare 1 MiB message cap (§6), and register-field semantics
  (§3). READMEs reposition the repo (relay server first, agent/client as
  reference implementations) and add a security & threat-model section.
- **Hygiene:** neutral test fixture names, `engines` field on
  `@relay-kit/agent` (Node ≥ 23), SECURITY.md / CONTRIBUTING.md added.

## 0.2.0 — 2026-10-30

Initial release: `relay-e2e/v1` protocol (distilled from Alma v0.4.213 with
permission) — hibernating Cloudflare Workers relay, Node agent,
browser/Capacitor client, Node fixture relay, local e2e suite, live tests.
