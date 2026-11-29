// GcmStream receive-side ordering: the receiver must accept exactly the next
// counter. Replays, reordering and — the case a `counter <= last` check
// misses — silently dropped frames must all fail, as must a forged frame;
// a failed (forged) frame must not advance the window.
import assert from "node:assert";
import { GcmStream } from "../packages/core/src/index.ts";

const enc = new TextEncoder();
const dec = new TextDecoder();

async function pair() {
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, false, ["encrypt", "decrypt"]);
  const tx = new GcmStream(key);
  const rx = new GcmStream(key);
  const frames = [];
  for (let i = 0; i < 4; i++) frames.push(await tx.seal(enc.encode(`frame-${i}`)));
  return { rx, frames };
}

// In order: accepted.
{
  const { rx, frames } = await pair();
  for (let i = 0; i < frames.length; i++) assert.equal(dec.decode(await rx.open(frames[i])), `frame-${i}`);
  console.log("ok: in-order frames accepted");
}

// Dropped frame: 0, then 2 (1 deleted by the relay) → rejected.
{
  const { rx, frames } = await pair();
  await rx.open(frames[0]);
  await assert.rejects(rx.open(frames[2]), /dropped frame detected \(counter 2, expected 1\)/);
  console.log("ok: dropped frame rejected");
}

// Dropped first frame.
{
  const { rx, frames } = await pair();
  await assert.rejects(rx.open(frames[1]), /dropped frame/);
  console.log("ok: dropped first frame rejected");
}

// Replay: 0, 1, 1 → rejected.
{
  const { rx, frames } = await pair();
  await rx.open(frames[0]);
  await rx.open(frames[1]);
  await assert.rejects(rx.open(frames[1]), /replay detected/);
  console.log("ok: replayed frame rejected");
}

// Reorder: 1 before 0 → rejected.
{
  const { rx, frames } = await pair();
  await assert.rejects(rx.open(frames[1]), /dropped frame/);
  console.log("ok: reordered frame rejected");
}

// Forged frame carrying the expected counter fails authentication and does
// not move the window: the genuine frame with that counter still opens.
{
  const { rx, frames } = await pair();
  await rx.open(frames[0]);
  const forged = new Uint8Array(frames[1]);
  forged[forged.length - 1] ^= 0xff;
  await assert.rejects(rx.open(forged));
  assert.equal(dec.decode(await rx.open(frames[1])), "frame-1");
  console.log("ok: forged frame rejected without advancing the counter");
}

console.log("All GcmStream ordering tests passed ✓");