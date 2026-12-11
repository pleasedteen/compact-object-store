import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  CHUNK,
  dirFileUsage,
  makePayload,
  sha256Hex,
  spawnServer,
  StoreClient,
  type SpawnedServer
} from "./helpers/client";

/** Deterministic tail length in the required 1..8 KiB range: 1,2,...,8 KiB by index. */
const tailLen = (i: number): number => 1024 * ((i % 8) + 1);
const KEEP_EVERY = 4;
const KEEP_COUNT = 128 / KEEP_EVERY; // 32
const MAX_FILES = 32;
const MAX_BYTES = 10 * 1024 * 1024;

let dir: string;
let srv: SpawnedServer;
let client: StoreClient;
const payloads: Buffer[] = [];
const kept = new Map<number, Buffer>();

async function waitForGcRunning(c: StoreClient, timeoutMs = 15000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if ((await c.gcStatus()).running) return;
    await new Promise((r) => setTimeout(r, 10));
  }
  throw new Error("GC never observed running");
}

beforeAll(async () => {
  dir = await mkdtemp(path.join(tmpdir(), "os-organize-"));
  // Slow the copy window so the out-of-order tail PUT lands while GC is copying.
  srv = await spawnServer(dir, { GC_COPY_DELAY_MS: "20" });
  client = srv.client;
}, 120000);

afterAll(async () => {
  await srv.stop("SIGTERM").catch(() => undefined);
  await rm(dir, { recursive: true, force: true });
});

describe("organize 128 versions (256 KiB body + 1..8 KiB tail), keep one per four", () => {
  it("meets the 10 MiB / 32-file checkpoint, survives SIGKILL and resumes with one missing chunk", async () => {
    const objectId = "images";

    // ---- 128 existing versions, each exactly one 256 KiB body + short tail -
    for (let i = 0; i < 128; i++) {
      const tail = tailLen(i);
      const payload = makePayload(0x7000 + i, CHUNK + tail);
      payloads[i] = payload;

      const up = await client.createUpload(objectId, payload.length);
      expect(up.totalChunks).toBe(2);
      const r0 = await client.putChunk(up.uploadId, 0, payload.subarray(0, CHUNK));
      expect(r0.status).toBe(200);
      const r1 = await client.putChunk(up.uploadId, 1, payload.subarray(CHUNK));
      expect(r1.status).toBe(200);

      const pub = await client.complete(up.uploadId);
      expect(pub.version).toBe(i + 1); // versions are assigned sequentially in upload order
      if (i % KEEP_EVERY === KEEP_EVERY - 1) kept.set(pub.version, payload);
    }
    expect(kept.size).toBe(KEEP_COUNT);

    // ---- delete the 96 versions outside the every-fourth keep set ----------
    const deletedVersions: number[] = [];
    for (let i = 0; i < 128; i++) {
      if (i % KEEP_EVERY !== KEEP_EVERY - 1) {
        const version = i + 1;
        await client.delete(objectId, version);
        deletedVersions.push(version);
      }
    }
    expect(deletedVersions).toHaveLength(96);
    const probe = await client.request("GET", `/objects/${objectId}/versions/${deletedVersions[0]}`);
    expect(probe.status).toBe(404);

    // ---- a download of the first kept version, paused halfway --------------
    // It keeps the backing (soon-to-be-unlinked) segment open across reclaim.
    const firstKeptVersion = 4; // i = 3 -> the first kept index
    expect(kept.has(firstKeptVersion)).toBe(true);
    const held = await client.pausedDownload(objectId, firstKeptVersion, CHUNK / 2);
    expect(held.first.length).toBe(CHUNK / 2);

    // ---- another upload with a MIDDLE chunk missing -----------------------
    // 3 chunks: full body (0), full middle (1, deliberately absent), short tail (2).
    const rescueTail = 4096;
    const rescuePayload = makePayload(0x8a55, CHUNK * 2 + rescueTail);
    const rescue = await client.createUpload("rescue-new", rescuePayload.length);
    expect(rescue.totalChunks).toBe(3);
    const putBody = await client.putChunk(rescue.uploadId, 0, rescuePayload.subarray(0, CHUNK));
    expect(putBody.status).toBe(200);
    // chunk 1 (middle) stays missing until after the restart.

    // ---- organize (reclaim); confirm the short tail DURING the copy -------
    const gcPromise = client.reclaim();
    await waitForGcRunning(client);
    const putTail = await client.putChunk(
      rescue.uploadId,
      2,
      rescuePayload.subarray(CHUNK * 2, CHUNK * 2 + rescueTail)
    );
    expect(putTail.status).toBe(200);
    expect(putTail.body).toMatchObject({ index: 2, duplicated: false });
    const gc = await gcPromise;
    expect(gc.movedChunks).toBeGreaterThan(0);
    expect(Array.isArray(gc.unlinkedSegments)).toBe(true);

    // The hole is still there; the out-of-order tail is confirmed.
    const preKillStatus = await client.status(rescue.uploadId);
    expect(preKillStatus.confirmedIndices.sort((a, b) => a - b)).toEqual([0, 2]);
    expect(preKillStatus.contiguousChunks).toBe(1);
    expect(preKillStatus.complete).toBe(false);

    // ---- checkpoint: all storage files <= 10 MiB and <= 32 ---------------
    // stats is the authoritative metric: it includes directory entries plus
    // unlinked-but-still-open files (the paused download's pinned segment) and
    // any manifest temp file bytes.
    const stats = await client.stats();
    const usage = await dirFileUsage(dir);
    console.log("organize checkpoint stats:", JSON.stringify(stats));
    console.log("organize checkpoint dir:", { count: usage.count, bytes: usage.bytes, files: usage.files });

    expect(stats.heldUnlinkedFiles).toBeGreaterThanOrEqual(1); // paused download pins a reclaimed segment
    expect(stats.fileCount).toBeLessThanOrEqual(MAX_FILES);
    expect(stats.totalBytes).toBeLessThanOrEqual(MAX_BYTES);
    expect(usage.count).toBeLessThanOrEqual(MAX_FILES);
    expect(usage.bytes).toBeLessThanOrEqual(MAX_BYTES);
    expect(usage.bytes).toBeLessThanOrEqual(stats.totalBytes);
    // No junk/temp files left behind at the stable checkpoint.
    expect(usage.files.every((f) => f === "manifest.json" || /^segments\/seg-\d+\.dat$/.test(f))).toBe(true);
    expect(usage.files).not.toContain("manifest.json.tmp");

    // ---- immediate hard kill + restart ------------------------------------
    // The paused download dies with the process; its pinned inode is released
    // by the OS. The checkpoint assertions above already counted it.
    await srv.stop("SIGKILL");
    srv = await spawnServer(dir);
    client = srv.client;

    // ---- the client fills ONLY the missing middle chunk and publishes ----
    const recovered = await client.status(rescue.uploadId);
    expect(recovered.confirmedIndices.sort((a, b) => a - b)).toEqual([0, 2]);
    const putMiddle = await client.putChunk(rescue.uploadId, 1, rescuePayload.subarray(CHUNK, CHUNK * 2));
    expect(putMiddle.status).toBe(200);
    const published = await client.complete(rescue.uploadId);
    expect(published.version).toBe(rescue.version); // pre-allocated version survives the crash

    const newBack = await client.download("rescue-new", published.version);
    expect(newBack.length).toBe(rescuePayload.length);
    expect(sha256Hex(newBack)).toBe(sha256Hex(rescuePayload));

    // ---- all 32 retained versions read back byte-for-byte ----------------
    for (const [version, payload] of kept) {
      const got = await client.download(objectId, version);
      expect(got.length).toBe(payload.length);
      expect(sha256Hex(got)).toBe(sha256Hex(payload));
    }

    // ---- deleted versions remain unreadable via new downloads -------------
    for (const version of deletedVersions) {
      const r = await client.request("GET", `/objects/${objectId}/versions/${version}`);
      expect(r.status).toBe(404);
    }

    // ---- stats stay consistent after recovery -----------------------------
    const after = await client.stats();
    expect(after.fileCount).toBeLessThanOrEqual(MAX_FILES);
    expect(after.totalBytes).toBeLessThanOrEqual(MAX_BYTES + CHUNK); // the newly published rescue shares/extends segments
    expect(after.heldUnlinkedFiles).toBe(0);
  }, 120000);
});
