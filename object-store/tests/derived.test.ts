/**
 * Acceptance tests for derived (interval-overlay) uploads.
 *
 * Covers the new workflow end to end through the real HTTP API:
 *  - create a derived session from a published version;
 *  - submit only the byte intervals to overwrite (idempotent retry, conflict,
 *    overlap and range validation);
 *  - publish and read the COMPLETE image through the existing version download
 *    endpoint, with uncovered bytes inherited from the base;
 *  - the original version stays byte-identical; deleting it makes new base
 *    downloads 404 while already-created derivations still publish and read,
 *    including concurrently with an active reclaim;
 *  - hard-kill + restart resumes the SAME upload session with confirmed
 *    intervals intact;
 *  - a fully chunk-covering interval is materialised so the superseded old
 *    block is actually reclaimed;
 *  - the headline budget: an 8 MiB original derives 8 versions, each patching
 *    4 KiB inside a different chunk; total storage file length stays <= 9 MiB
 *    both right after publish and after deleting the original + reclaim.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { startServer } from "../src/http";
import type { RunningServer } from "../src/http";
import {
  CHUNK,
  dirFileUsage,
  makePayload,
  sha256Hex,
  spawnServer,
  StoreClient,
  uploadFull,
  type SpawnedServer
} from "./helpers/client";

const KIB = 1024;
const MIB = 1024 * KIB;
const PATCH = 4 * KIB;
const BUDGET_9_MIB = 9 * MIB;
const ORIGINAL_8_MIB = 8 * MIB;
const DERIVED_COUNT = 8;

async function waitForGcStart(client: StoreClient, timeoutMs = 15000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const s = await client.gcStatus();
    if (s.running) return;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error("reclaim never started");
}

/** Concatenate every segment file's bytes (for physical-reclaim assertions). */
async function readSegmentBytes(dir: string): Promise<Buffer> {
  const segDir = path.join(dir, "segments");
  const names = (await readdir(segDir).catch(() => [] as string[]))
    .filter((n) => /^seg-\d+\.dat$/.test(n))
    .sort();
  const parts: Buffer[] = [];
  for (const name of names) parts.push(await readFile(path.join(segDir, name)));
  return Buffer.concat(parts);
}

/** Apply sparse patches to a copy of the base image. */
function patchedImage(base: Buffer, patches: Array<{ offset: number; data: Buffer }>): Buffer {
  const out = Buffer.from(base);
  for (const p of patches) p.data.copy(out, p.offset);
  return out;
}

async function jsonRequest(
  client: StoreClient,
  method: string,
  urlPath: string,
  body?: unknown
): Promise<{ status: number; body: { error?: string } & Record<string, unknown>; raw: Buffer }> {
  return client.request(method, urlPath, body === undefined ? undefined : JSON.stringify(body), {
    "content-type": "application/json"
  });
}

// ---------------------------------------------------------------------------
// Semantics / validation on a small in-process server
// ---------------------------------------------------------------------------

describe("derived upload: session, intervals and inheritance", () => {
  let server: RunningServer;
  let client: StoreClient;
  let dir: string;

  beforeAll(async () => {
    dir = await mkdtemp(path.join(tmpdir(), "os-derived-unit-"));
    server = await startServer(dir, 0);
    client = new StoreClient(`http://127.0.0.1:${server.port}`);
  }, 60000);

  afterAll(async () => {
    await server.close();
    await rm(dir, { recursive: true, force: true });
  });

  it("anchors a derived session to a published version and validates the base", async () => {
    const base = makePayload(0xd1, CHUNK * 2);
    const pub = await uploadFull(client, "deriv-basic", base);

    const d = await client.createDerivedUpload("deriv-basic", pub.version);
    expect(d.derived).toBe(true);
    expect(d.baseVersion).toBe(pub.version);
    expect(d.objectId).toBe("deriv-basic");
    expect(d.size).toBe(base.length);
    expect(d.totalChunks).toBe(2);
    expect(d.chunkSize).toBe(CHUNK);
    expect(d.version).toBeGreaterThan(pub.version);

    const st = await client.status(d.uploadId);
    expect(st.derived).toBe(true);
    expect(st.baseVersion).toBe(pub.version);
    expect(st.complete).toBe(false);
    expect(st.intervals).toEqual([]);
    expect(st.confirmedIntervalBytes).toBe(0);

    // unknown / malformed base versions are rejected
    const missing = await jsonRequest(client, "POST", "/objects/deriv-basic/derived-uploads", {
      baseVersion: 99999
    });
    expect(missing.status).toBe(404);
    const zero = await jsonRequest(client, "POST", "/objects/deriv-basic/derived-uploads", {
      baseVersion: 0
    });
    expect(zero.status).toBe(400);
    const bad = await jsonRequest(client, "POST", "/objects/deriv-basic/derived-uploads", {
      baseVersion: "nope"
    });
    expect(bad.status).toBe(400);

    // The classic upload route accepts { baseVersion } as an alias too.
    const alias = await jsonRequest(client, "POST", "/objects/deriv-basic/uploads", {
      baseVersion: pub.version
    });
    expect(alias.status).toBe(201);
    expect((alias.body as { derived?: boolean }).derived).toBe(true);

    // Short creation alias /derivations works as well.
    const alias2 = await jsonRequest(client, "POST", "/objects/deriv-basic/derivations", {
      baseVersion: pub.version
    });
    expect(alias2.status).toBe(201);
    expect((alias2.body as { baseVersion?: number }).baseVersion).toBe(pub.version);
  });

  it("stores only submitted intervals, retries idempotently and rejects conflicts", async () => {
    const base = makePayload(0xd2, CHUNK * 2);
    const pub = await uploadFull(client, "deriv-asm", base);
    const d = await client.createDerivedUpload("deriv-asm", pub.version);

    const patch0 = makePayload(0x1001, PATCH);
    const off0 = 0x1000; // 4 KiB inside chunk 0
    const patch1 = makePayload(0x1002, PATCH);
    const off1 = CHUNK + 0x2000; // 4 KiB inside chunk 1

    const r1 = await client.putInterval(d.uploadId, off0, patch0);
    expect(r1.status, r1.raw.toString()).toBe(200);
    expect(r1.body.duplicated).toBe(false);
    expect(r1.body.sha).toBe(sha256Hex(patch0));

    // byte-identical retry is idempotent
    const r2 = await client.putInterval(d.uploadId, off0, Buffer.from(patch0));
    expect(r2.status).toBe(200);
    expect(r2.body.duplicated).toBe(true);

    // same range, different bytes -> whole request fails 409, state unchanged
    const before = await client.status(d.uploadId);
    const conflict = await client.putInterval(d.uploadId, off0, makePayload(0x9999, PATCH));
    expect(conflict.status).toBe(409);
    const afterConflict = await client.status(d.uploadId);
    expect(afterConflict.intervals).toEqual(before.intervals);

    // overlapping distinct interval -> 409
    const overlap = await client.putInterval(d.uploadId, off0 + 1024, Buffer.alloc(PATCH, 7));
    expect(overlap.status).toBe(409);

    // interval crossing the object end -> 400
    const tooFar = await client.putInterval(d.uploadId, base.length - 10, Buffer.alloc(64));
    expect(tooFar.status).toBe(400);

    // second disjoint interval confirms
    const r3 = await client.putInterval(d.uploadId, off1, patch1);
    expect(r3.status, r3.raw.toString()).toBe(200);
    const st = await client.status(d.uploadId);
    expect(st.intervals!.map((i) => [i.offset, i.len])).toEqual([
      [off0, PATCH],
      [off1, PATCH]
    ]);
    expect(st.confirmedIntervalBytes).toBe(PATCH * 2);

    // publish -> the existing version download returns the FULL assembled image
    const dp = await client.complete(d.uploadId);
    const expected = patchedImage(base, [
      { offset: off0, data: patch0 },
      { offset: off1, data: patch1 }
    ]);
    const got = await client.download("deriv-asm", dp.version);
    expect(got.length).toBe(base.length);
    expect(sha256Hex(got)).toBe(sha256Hex(expected));

    // original content is untouched
    expect(sha256Hex(await client.download("deriv-asm", pub.version))).toBe(sha256Hex(base));

    // completion stays idempotent and returns the same version
    const again = await client.complete(d.uploadId);
    expect(again.version).toBe(dp.version);

    // alternate route alias (/ranges/:offset) works
    const d2 = await client.createDerivedUpload("deriv-asm", pub.version);
    const small = makePayload(0x2000, 128);
    const ar = await client.putInterval(d2.uploadId, 0, small, "ranges");
    expect(ar.status).toBe(200);
    const cp = await client.complete(d2.uploadId);
    expect(sha256Hex(await client.download("deriv-asm", cp.version))).toBe(
      sha256Hex(patchedImage(base, [{ offset: 0, data: small }]))
    );

    // query-offset variant PUT /uploads/:id/intervals?offset=N works too
    const d3 = await client.createDerivedUpload("deriv-asm", pub.version);
    const qPatch = makePayload(0x2100, 64);
    const qr = await client.request(
      "PUT",
      `/uploads/${d3.uploadId}/intervals?offset=${CHUNK + 128}`,
      qPatch,
      { "content-type": "application/octet-stream" }
    );
    expect(qr.status, qr.raw.toString()).toBe(200);
    const cq = await client.complete(d3.uploadId);
    expect(sha256Hex(await client.download("deriv-asm", cq.version))).toBe(
      sha256Hex(patchedImage(base, [{ offset: CHUNK + 128, data: qPatch }]))
    );

    // the interval endpoint is rejected on ordinary whole-chunk uploads
    const ordinary = await client.createUpload("deriv-asm", CHUNK);
    const badKind = await client.putInterval(ordinary.uploadId, 0, Buffer.alloc(16));
    expect(badKind.status).toBe(400);
  });

  it("lists a derived version together with its base", async () => {
    // Version numbers are allocated from one global sequence across objects,
    // so use a fresh object and compare against the exact publications.
    const base = makePayload(0xd2b, CHUNK);
    const pub = await uploadFull(client, "deriv-list", base);
    const d = await client.createDerivedUpload("deriv-list", pub.version);
    await client.putInterval(d.uploadId, 0, makePayload(0x2b, 16));
    const dp = await client.complete(d.uploadId);

    const list = await client.list("deriv-list");
    const versions = list.map((v) => v.version).sort((a, b) => a - b);
    expect(versions).toEqual([pub.version, dp.version]);
    expect(list.every((v) => !v.deleted)).toBe(true);
    const derivedRec = list.find((v) => v.version === dp.version)!;
    expect(derivedRec.size).toBe(base.length);
  });
});

// ---------------------------------------------------------------------------
// Deletion + reclaim interaction (dedicated server)
// ---------------------------------------------------------------------------

describe("derived upload: base deletion and online reclaim", () => {
  let server: RunningServer;
  let client: StoreClient;
  let dir: string;

  beforeAll(async () => {
    dir = await mkdtemp(path.join(tmpdir(), "os-derived-gc-"));
    server = await startServer(dir, 0);
    client = new StoreClient(`http://127.0.0.1:${server.port}`);
  }, 60000);

  afterAll(async () => {
    await server.close();
    await rm(dir, { recursive: true, force: true });
  });

  it("an already-created derivation publishes after base deletion and reclaim", async () => {
    const base = makePayload(0xd4, CHUNK * 2);
    const pub = await uploadFull(client, "deriv-gc-pub", base);

    // Create the derived session and confirm a patch BEFORE deleting the base.
    const d = await client.createDerivedUpload("deriv-gc-pub", pub.version);
    const patch = makePayload(0x4001, PATCH);
    const off = 0x8000;
    await client.putInterval(d.uploadId, off, patch);

    await client.delete("deriv-gc-pub", pub.version);
    const probe = await client.request("GET", `/objects/deriv-gc-pub/versions/${pub.version}`);
    expect(probe.status).toBe(404);

    // Reclaim while the unfinished derivation's snapshot still pins the base.
    const gc = await client.reclaim();
    expect(gc.movedChunks).toBeGreaterThan(0);

    // Publish the long-lived session using its inherited snapshot.
    const dp = await client.complete(d.uploadId);
    const expected = patchedImage(base, [{ offset: off, data: patch }]);
    expect(sha256Hex(await client.download("deriv-gc-pub", dp.version))).toBe(sha256Hex(expected));

    // A second reclaim must keep the derived image byte-identical.
    await client.reclaim();
    expect(sha256Hex(await client.download("deriv-gc-pub", dp.version))).toBe(sha256Hex(expected));

    // The deleted base stays refused.
    const again = await client.request("GET", `/objects/deriv-gc-pub/versions/${pub.version}`);
    expect(again.status).toBe(404);
  });

  it("publishes a derivation concurrently with an active reclaim copy window", async () => {
    const base = makePayload(0xd6, CHUNK * 3);
    const pub = await uploadFull(client, "deriv-conc", base);
    const d = await client.createDerivedUpload("deriv-conc", pub.version);
    const patch = makePayload(0xc001, PATCH);
    const off = CHUNK + 7;
    await client.putInterval(d.uploadId, off, patch);
    await client.delete("deriv-conc", pub.version);

    process.env.GC_COPY_DELAY_MS = "50";
    try {
      const gcPromise = client.reclaim();
      await waitForGcStart(client);
      // Complete the derived upload while GC is copying its inherited refs.
      const dp = await client.complete(d.uploadId);
      const gc = await gcPromise;
      expect(gc.movedChunks).toBeGreaterThan(0);

      const expected = patchedImage(base, [{ offset: off, data: patch }]);
      expect(sha256Hex(await client.download("deriv-conc", dp.version))).toBe(sha256Hex(expected));
    } finally {
      delete process.env.GC_COPY_DELAY_MS;
    }
  });

  it("keeps a paused derived download readable while reclaim unlinks its segments", async () => {
    const base = makePayload(0xd7, CHUNK * 4); // 1 MiB
    const pub = await uploadFull(client, "deriv-pause", base);
    const patch = makePayload(0x7777, PATCH);
    const off = 2 * CHUNK + 4096; // patch lives in chunk 2
    const d = await client.createDerivedUpload("deriv-pause", pub.version);
    await client.putInterval(d.uploadId, off, patch);
    const dp = await client.complete(d.uploadId);
    const expected = patchedImage(base, [{ offset: off, data: patch }]);

    // Suspend the derived download after the first 1 KiB; it holds both the
    // inherited chunk segments and the overlay byte segment open.
    const held = await client.pausedDownload("deriv-pause", dp.version, 1024);
    expect(held.first.length).toBe(1024);
    expect(sha256Hex(held.first)).toBe(sha256Hex(expected.subarray(0, 1024)));

    await client.delete("deriv-pause", pub.version);
    const gc = await client.reclaim();
    expect(gc.movedChunks).toBeGreaterThan(0);

    // The paused download resumes and yields the complete patched image even
    // though GC unlinked the old segment directory entries.
    const full = await held.resume();
    expect(full.length).toBe(base.length);
    expect(sha256Hex(full)).toBe(sha256Hex(expected));

    // Held-unlinked files drain once the download closes.
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      const s = await client.stats();
      if (s.heldUnlinkedFiles === 0) break;
      await new Promise((r) => setTimeout(r, 20));
    }
    expect((await client.stats()).heldUnlinkedFiles).toBe(0);
  });
});

// ---------------------------------------------------------------------------
// Fully overwritten old blocks are reclaimed (dedicated server for tight accounting)
// ---------------------------------------------------------------------------

describe("derived upload: fully overwritten chunks are reclaimed", () => {
  let server: RunningServer;
  let client: StoreClient;
  let dir: string;

  beforeAll(async () => {
    dir = await mkdtemp(path.join(tmpdir(), "os-derived-full-"));
    server = await startServer(dir, 0);
    client = new StoreClient(`http://127.0.0.1:${server.port}`);
  }, 60000);

  afterAll(async () => {
    await server.close();
    await rm(dir, { recursive: true, force: true });
  });

  it("materialises a whole-chunk interval and drops the superseded base block", async () => {
    const base = makePayload(0xd5, CHUNK * 2);
    const pub = await uploadFull(client, "deriv-full", base);
    const oldChunk0 = Buffer.from(base.subarray(0, CHUNK));
    const baseChunk1 = Buffer.from(base.subarray(CHUNK));

    const d = await client.createDerivedUpload("deriv-full", pub.version);
    const fullPatch = makePayload(0xf00d, CHUNK); // exactly one full 256 KiB chunk
    const pr = await client.putInterval(d.uploadId, 0, fullPatch);
    expect(pr.status).toBe(200);
    const dp = await client.complete(d.uploadId);

    const expected = Buffer.concat([fullPatch, baseChunk1]);
    expect(sha256Hex(await client.download("deriv-full", dp.version))).toBe(sha256Hex(expected));

    await client.delete("deriv-full", pub.version);
    const gc = await client.reclaim();
    expect(gc.unlinkedSegments.length).toBeGreaterThan(0);

    // Reads after reclaim are still exact.
    expect(sha256Hex(await client.download("deriv-full", dp.version))).toBe(sha256Hex(expected));

    // The superseded old chunk-0 bytes were copied nowhere and their segment
    // was unlinked: they must not appear in any surviving segment file.
    const segBytes = await readSegmentBytes(dir);
    expect(segBytes.includes(oldChunk0)).toBe(false);
    // The materialised replacement chunk and the inherited chunk 1 survive.
    expect(segBytes.includes(fullPatch)).toBe(true);
    expect(segBytes.includes(baseChunk1)).toBe(true);

    // Only ~2 live chunks (512 KiB) are compacted plus the small manifest.
    const usage = await dirFileUsage(dir);
    expect(usage.bytes).toBeLessThan(CHUNK * 2 + 256 * KIB);
    expect(usage.count).toBeLessThanOrEqual(4);
  });
});

// ---------------------------------------------------------------------------
// Headline budget scenario from the task statement
// ---------------------------------------------------------------------------

describe("acceptance: 8 MiB original -> 8 derivatives x 4 KiB in distinct chunks <= 9 MiB", () => {
  let server: RunningServer;
  let client: StoreClient;
  let dir: string;

  let original: Buffer;
  let baseVersion = 0;
  const derivedVersions: number[] = [];
  const expectedImages: Buffer[] = [];

  beforeAll(async () => {
    dir = await mkdtemp(path.join(tmpdir(), "os-derived-bench-"));
    server = await startServer(dir, 0);
    client = new StoreClient(`http://127.0.0.1:${server.port}`);
  }, 60000);

  afterAll(async () => {
    await server.close();
    await rm(dir, { recursive: true, force: true });
  });

  it("uploads the 8 MiB original and reads it back", async () => {
    original = makePayload(0x8b1e, ORIGINAL_8_MIB);
    expect(original.length).toBe(ORIGINAL_8_MIB);
    const pub = await uploadFull(client, "image8m", original);
    baseVersion = pub.version;
    expect(baseVersion).toBe(1); // fresh store: first published version
    expect(sha256Hex(await client.download("image8m", baseVersion))).toBe(sha256Hex(original));
  });

  it("derives 8 versions, each changing 4 KiB inside a different chunk", async () => {
    for (let i = 0; i < DERIVED_COUNT; i++) {
      const chunkIndex = i; // chunks 0..7 are distinct
      const offset = chunkIndex * CHUNK + 4096; // 4 KiB patch, page-aligned
      const data = makePayload(0xd310 + i, PATCH);

      const d = await client.createDerivedUpload("image8m", baseVersion);
      expect(d.baseVersion).toBe(baseVersion);
      expect(d.totalChunks).toBe(ORIGINAL_8_MIB / CHUNK); // 32

      const pr = await client.putInterval(d.uploadId, offset, data);
      expect(pr.status, pr.raw.toString()).toBe(200);
      expect(pr.body.duplicated).toBe(false);

      const pub = await client.complete(d.uploadId);
      derivedVersions.push(pub.version);

      const expected = patchedImage(original, [{ offset, data }]);
      expectedImages.push(expected);
      const got = await client.download("image8m", pub.version);
      expect(got.length).toBe(ORIGINAL_8_MIB);
      expect(sha256Hex(got)).toBe(sha256Hex(expected));
    }
    expect(derivedVersions).toEqual([2, 3, 4, 5, 6, 7, 8, 9]);

    // The original version is unchanged by all derivations.
    expect(sha256Hex(await client.download("image8m", baseVersion))).toBe(sha256Hex(original));

    // Budget checkpoint 1: right after all 8 derivations are published.
    const usage = await dirFileUsage(dir);
    const stats = await client.stats();
    console.log(
      `[derived-budget] after publish: files=${usage.count} diskBytes=${usage.bytes} ` +
        `(${(usage.bytes / MIB).toFixed(3)} MiB) stats.totalBytes=${stats.totalBytes} ` +
        `budget=${(BUDGET_9_MIB / MIB).toFixed(0)} MiB`
    );
    expect(usage.bytes).toBeLessThanOrEqual(BUDGET_9_MIB);
    expect(stats.totalBytes).toBeLessThanOrEqual(BUDGET_9_MIB);
    expect(stats.heldUnlinkedFiles).toBe(0);
  }, 120000);

  it("deletes the original and reclaims: base downloads 404, derivations read, storage still <= 9 MiB", async () => {
    await client.delete("image8m", baseVersion);
    const baseProbe = await client.request("GET", `/objects/image8m/versions/${baseVersion}`);
    expect(baseProbe.status).toBe(404);

    const gc = await client.reclaim();
    console.log(
      `[derived-budget] reclaim: movedChunks=${gc.movedChunks} movedIntervals=${gc.movedIntervals} ` +
        `unlinkedSegments=${JSON.stringify(gc.unlinkedSegments)}`
    );
    // 32 distinct inherited chunks (shared by all 8 versions) + 8 patches.
    expect(gc.movedChunks).toBe(32);
    expect(gc.movedIntervals).toBe(DERIVED_COUNT);
    expect(gc.unlinkedSegments.length).toBeGreaterThan(0);

    // Every derived version is still byte-identical after deletion + compaction.
    for (let i = 0; i < DERIVED_COUNT; i++) {
      const got = await client.download("image8m", derivedVersions[i]!);
      expect(got.length).toBe(ORIGINAL_8_MIB);
      expect(sha256Hex(got)).toBe(sha256Hex(expectedImages[i]!));
    }

    // Budget checkpoint 2: after deleting the original and completing reclaim.
    const usage = await dirFileUsage(dir);
    const stats = await client.stats();
    console.log(
      `[derived-budget] after delete+GC: files=${usage.count} diskBytes=${usage.bytes} ` +
        `(${(usage.bytes / MIB).toFixed(3)} MiB) stats.totalBytes=${stats.totalBytes} ` +
        `heldUnlinked=${stats.heldUnlinkedFiles} budget=${(BUDGET_9_MIB / MIB).toFixed(0)} MiB`
    );
    expect(stats.heldUnlinkedFiles).toBe(0);
    expect(usage.bytes).toBeLessThanOrEqual(BUDGET_9_MIB);
    expect(stats.totalBytes).toBeLessThanOrEqual(BUDGET_9_MIB);
    expect(usage.files.every((f) => f === "manifest.json" || /^segments\/seg-\d+\.dat$/.test(f))).toBe(true);

    // A further reclaim + full read round stays correct and within budget.
    await client.reclaim();
    for (let i = 0; i < DERIVED_COUNT; i++) {
      expect(sha256Hex(await client.download("image8m", derivedVersions[i]!))).toBe(
        sha256Hex(expectedImages[i]!)
      );
    }
    const finalUsage = await dirFileUsage(dir);
    expect(finalUsage.bytes).toBeLessThanOrEqual(BUDGET_9_MIB);
  }, 120000);
});

// ---------------------------------------------------------------------------
// Hard-kill recovery with a real child process
// ---------------------------------------------------------------------------

describe("derived upload: SIGKILL recovery with the same session", () => {
  let dir: string;
  let srv: SpawnedServer | undefined;

  beforeAll(async () => {
    dir = await mkdtemp(path.join(tmpdir(), "os-derived-kill-"));
  });

  afterAll(async () => {
    // Best-effort cleanup of any still-alive spawned server (the test itself
    // stops its servers on success); never let a lingering child hang teardown.
    if (srv && srv.process.exitCode === null && srv.process.signalCode === null) {
      await srv.stop("SIGKILL").catch(() => undefined);
    } else if (srv) {
      try {
        srv.process.kill("SIGKILL");
      } catch {
        // already gone
      }
    }
    await rm(dir, { recursive: true, force: true });
  });

  it("resumes the same derived upload after hard kill and keeps confirmed intervals", async () => {
    srv = await spawnServer(dir);
    let client = srv.client;

    const base = makePayload(0xd7, CHUNK * 4); // 1 MiB, 4 chunks
    const pub = await uploadFull(client, "deriv-kill", base);

    const d = await client.createDerivedUpload("deriv-kill", pub.version);
    const p0 = makePayload(0x7111, PATCH);
    const o0 = 0x1000; // chunk 0
    const p1 = makePayload(0x7222, PATCH);
    const o1 = CHUNK + 0x3000; // chunk 1
    const p2 = makePayload(0x7333, PATCH);
    const o2 = 2 * CHUNK + 0x100; // chunk 2

    await client.putInterval(d.uploadId, o0, p0);
    await client.putInterval(d.uploadId, o1, p1);
    const before = await client.status(d.uploadId);
    expect(before.intervals!.map((i) => i.offset).sort((a, b) => a - b)).toEqual([o0, o1]);

    // Hard kill: no graceful shutdown, all in-memory state is lost.
    await srv.stop("SIGKILL");

    // Restart against the SAME data directory and resume the SAME session id.
    srv = await spawnServer(dir);
    client = srv.client;

    const st = await client.status(d.uploadId);
    expect(st.uploadId).toBe(d.uploadId);
    expect(st.complete).toBe(false);
    expect(st.derived).toBe(true);
    expect(st.baseVersion).toBe(pub.version);
    expect(st.intervals!.map((i) => [i.offset, i.len]).sort((a, b) => a[0] - b[0])).toEqual([
      [o0, PATCH],
      [o1, PATCH]
    ]);

    // A confirmed interval retried after restart is still idempotent.
    const retry = await client.putInterval(d.uploadId, o0, Buffer.from(p0));
    expect(retry.status).toBe(200);
    expect(retry.body.duplicated).toBe(true);

    // Continue with the remaining interval and publish without re-uploading.
    const r2 = await client.putInterval(d.uploadId, o2, p2);
    expect(r2.status).toBe(200);
    const dp = await client.complete(d.uploadId);

    const expected = patchedImage(base, [
      { offset: o0, data: p0 },
      { offset: o1, data: p1 },
      { offset: o2, data: p2 }
    ]);
    expect(sha256Hex(await client.download("deriv-kill", dp.version))).toBe(sha256Hex(expected));

    // The base original survived and is still exactly readable.
    expect(sha256Hex(await client.download("deriv-kill", pub.version))).toBe(sha256Hex(base));

    // Delete base + reclaim on the restarted server: derivation remains valid.
    await client.delete("deriv-kill", pub.version);
    expect((await client.request("GET", `/objects/deriv-kill/versions/${pub.version}`)).status).toBe(404);
    await client.reclaim();
    expect(sha256Hex(await client.download("deriv-kill", dp.version))).toBe(sha256Hex(expected));

    // A second ordinary restart keeps the published derivation and deletion.
    await srv.stop("SIGTERM");
    srv = await spawnServer(dir);
    client = srv.client;
    expect(sha256Hex(await client.download("deriv-kill", dp.version))).toBe(sha256Hex(expected));
    expect((await client.request("GET", `/objects/deriv-kill/versions/${pub.version}`)).status).toBe(404);
    await srv.stop("SIGTERM");
    srv = undefined;
  }, 90000);
});
