#!/usr/bin/env node
// Generate deterministic, incompressible microscope-image-block fixtures.
//
// Output layout (under tests/fixtures/data by default):
//   payloads/block-<n>.bin      128 files, each exactly 512 KiB, high entropy
//   manifest.json               size, per-file sha256 and an overall digest
//
// The generator is pure (sha256 over a seed/counter) so re-running it yields
// byte-identical files; the test suite uses makePayload() with the same
// construction, so on-disk fixtures and in-memory payloads always agree.
import { createHash } from "node:crypto";
import { mkdir, writeFile, rm } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const outDir = path.join(root, "tests", "fixtures", "data");
const payloadDir = path.join(outDir, "payloads");
const COUNT = 128;
const SIZE = 512 * 1024; // 512 KiB
const SEED_BASE = 0x5100;

function makePayload(seed, size) {
  const out = Buffer.alloc(size);
  let off = 0;
  let counter = 0;
  while (off < size) {
    const block = createHash("sha256")
      .update(Buffer.from(`${seed}:${counter++}`, "utf8"))
      .digest();
    const n = Math.min(block.length, size - off);
    block.copy(out, off, 0, n);
    off += n;
  }
  return out;
}

await rm(outDir, { recursive: true, force: true });
await mkdir(payloadDir, { recursive: true });

const files = [];
const overall = createHash("sha256");
for (let i = 0; i < COUNT; i++) {
  const seed = SEED_BASE + i;
  const buf = makePayload(seed, SIZE);
  const name = `block-${String(i).padStart(3, "0")}.bin`;
  await writeFile(path.join(payloadDir, name), buf);
  const sha = createHash("sha256").update(buf).digest("hex");
  overall.update(buf);
  files.push({ index: i, seed, name, size: SIZE, sha256: sha });
}

const manifest = {
  generator: "scripts/generate-fixture-data.mjs",
  count: COUNT,
  blockSize: SIZE,
  incompressible: true,
  construction: "sha256(`${seed}:${counter}`) blocks, seed = 0x5100 + index",
  overallSha256: overall.digest("hex"),
  files
};
await writeFile(path.join(outDir, "manifest.json"), JSON.stringify(manifest, null, 2) + "\n");

console.log(`wrote ${COUNT} x ${SIZE} byte incompressible blocks to ${payloadDir}`);
console.log(`overall sha256: ${manifest.overallSha256}`);
