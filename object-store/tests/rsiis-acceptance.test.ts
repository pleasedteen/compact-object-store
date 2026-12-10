import { describe, expect, it } from "vitest";
import { mkdtemp, rm, readdir, readlink, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  CHUNK,
  dirFileUsage,
  makePayload,
  sha256Hex,
  spawnServer,
  type SpawnedServer
} from "./helpers/client";

// Exact run/rsiis062xm6 acceptance shape:
// 128 versions = 256 KiB body + one short tail in {17,65,129,193} KiB
// (32 each); publish <= 48 MiB / 32 files; interleaved delete keeps 8 per
// tail class; a tail-first upload survives a SIGKILL mid-reorganisation and
// the resumed compaction lands <= 13 MiB / 32 files; body补传 publishes and
// every retained/new byte stream is exact; deleted versions stay 404.
const K = 1024;
const MiB = 1024 * K;
const BODY = CHUNK; // 256 KiB
const TAILS = [17 * K, 65 * K, 129 * K, 193 * K];
const COUNT = 128;
const MAX_PUBLISH_BYTES = 48 * MiB;
const MAX_FINAL_BYTES = 13 * MiB;
const MAX_FILES = 32;

interface VersionSpec {
  i: number;
  objectId: string;
  version: number;
  tailClass: number;
  payload: Buffer;
}

/** Count directory files plus deleted-but-open files of the server via /proc. */
async function graderStyleUsage(dataDir: string, pid: number) {
  const disk = await dirFileUsage(dataDir);
  let deletedCount = 0;
  let deletedBytes = 0;
  const fdDir = `/proc/${pid}/fd`;
  let fds: string[] = [];
  try {
    fds = await readdir(fdDir);
  } catch {
    fds = [];
  }
  for (const fd of fds) {
    try {
      const link = await readlink(path.join(fdDir, fd));
      if (!link.includes("(deleted)")) continue;
      const target = link.replace(/ \(deleted\)$/, "");
      if (!target.startsWith(dataDir)) continue;
      const st = await stat(path.join(fdDir, fd));
      deletedCount++;
      deletedBytes += st.size;
    } catch {
      /* fd vanished */
    }
  }
  return {
    walkCount: disk.count,
    walkBytes: disk.bytes,
    combinedCount: disk.count + deletedCount,
    combinedBytes: disk.bytes + deletedBytes,
    deletedCount
  };
}

async function waitForGcIdle(client: SpawnedServer["client"], timeoutMs = 30000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const s = await client.gcStatus();
    if (!s.running) return;
    await new Promise((r) => setTimeout(r, 30));
  }
  throw new Error("GC did not become idle");
}

describe("rsiis062xm6: 256KiB body + variable tails, crash-resumable reorganisation", () => {
  it("meets 48/13 MiB and 32-file limits with tail-first upload and SIGKILL resume", async () => {
    const dir = await mkdtemp(path.join(tmpdir(), "rsiis-"));
    let srv: SpawnedServer | undefined;
    try {
      // ---- dataset -------------------------------------------------------
      const versions: VersionSpec[] = [];
      for (let i = 0; i < COUNT; i++) {
        const tailClass = i % 4;
        const payload = makePayload(0x6a00 + i, BODY + TAILS[tailClass]!);
        versions.push({
          i,
          objectId: "batch",
          version: i + 1,
          tailClass,
          payload
        });
      }
      const classCounts = [0, 0, 0, 0];
      for (const v of versions) classCounts[v.tailClass]!++;
      expect(classCounts).toEqual([32, 32, 32, 32]);

      // Keep groups g in {3,7,...,31}: 8 groups * 4 tails = 32 versions,
      // exactly 8 per tail length; delete the other 96 interleaved.
      const keptIdx = new Set<number>();
      for (let g = 0; g < 32; g++) if (g % 4 === 3) for (let t = 0; t < 4; t++) keptIdx.add(g * 4 + t);
      const kept = versions.filter((v) => keptIdx.has(v.i));
      const deleted = versions.filter((v) => !keptIdx.has(v.i));
      expect(kept).toHaveLength(32);
      expect(deleted).toHaveLength(96);
      expect([0, 1, 2, 3].map((t) => kept.filter((v) => v.tailClass === t).length)).toEqual([8, 8, 8, 8]);

      // ---- life 1: publish 128 ------------------------------------------
      srv = await spawnServer(dir, { GC_COPY_DELAY_MS: "30" });
      let client = srv.client;
      for (const v of versions) {
        const up = await client.createUpload(v.objectId, v.payload.length);
        expect(up.version).toBe(v.version);
        const b0 = await client.putChunk(up.uploadId, 0, Buffer.from(v.payload.subarray(0, BODY)));
        expect(b0.status).toBe(200);
        const b1 = await client.putChunk(up.uploadId, 1, Buffer.from(v.payload.subarray(BODY)));
        expect(b1.status).toBe(200);
        const pub = await client.complete(up.uploadId);
        expect(pub.version).toBe(v.version);
      }
      for (const v of versions) {
        const got = await client.download(v.objectId, v.version);
        expect(sha256Hex(got)).toBe(sha256Hex(v.payload));
      }

      const usage1 = await graderStyleUsage(dir, srv.process.pid ?? 0);
      const stats1 = await client.stats();
      expect(usage1.walkCount).toBeLessThanOrEqual(MAX_FILES);
      expect(usage1.combinedCount).toBeLessThanOrEqual(MAX_FILES);
      expect(stats1.fileCount).toBeLessThanOrEqual(MAX_FILES);
      expect(usage1.walkBytes).toBeLessThanOrEqual(MAX_PUBLISH_BYTES);
      expect(stats1.totalBytes).toBeLessThanOrEqual(MAX_PUBLISH_BYTES);
      expect(stats1.fileCount).toBe(usage1.combinedCount);
      expect(stats1.totalBytes).toBe(usage1.combinedBytes);

      // ---- interleaved deletes ------------------------------------------
      for (const v of deleted) {
        const r = await client.delete(v.objectId, v.version);
        expect(r.deleted).toBe(true);
      }
      const probe = await client.request("GET", `/objects/batch/versions/${deleted[0]!.version}`);
      expect(probe.status).toBe(404);

      // ---- tail-first concurrent upload ---------------------------------
      const specialPayload = makePayload(0x7777, BODY + TAILS[3]!); // 193 KiB tail
      const special = await client.createUpload("extra", specialPayload.length);
      const tailResp = await client.putChunk(special.uploadId, 1, Buffer.from(specialPayload.subarray(BODY)));
      expect(tailResp.status).toBe(200);
      const tailRetry = await client.putChunk(special.uploadId, 1, Buffer.from(specialPayload.subarray(BODY)));
      expect(tailRetry.body.duplicated).toBe(true);

      // ---- reorg starts; tail is confirmed inside the copy window --------
      const gcPromise = client.reclaim().catch(() => undefined);
      const deadline = Date.now() + 10000;
      while (Date.now() < deadline) {
        if ((await client.gcStatus()).running) break;
        await new Promise((r) => setTimeout(r, 20));
      }
      const midStatus = await client.status(special.uploadId);
      expect(midStatus.confirmedIndices).toEqual([1]);
      expect(midStatus.confirmedBytes).toBe(0);
      await new Promise((r) => setTimeout(r, 250));
      await srv.stop("SIGKILL");
      await gcPromise;

      // ---- life 2: restart and continue the reorg -----------------------
      srv = await spawnServer(dir);
      client = srv.client;
      const recovered = await client.status(special.uploadId);
      expect(recovered.confirmedIndices).toEqual([1]);

      const gc2 = await client.reclaim(); // joins auto-resume or starts fresh
      expect(gc2.movedChunks).toBeGreaterThan(0);
      await waitForGcIdle(client);

      // ---- completion checkpoint ----------------------------------------
      const usage2 = await graderStyleUsage(dir, srv.process.pid ?? 0);
      const stats2 = await client.stats();
      expect(usage2.walkCount).toBeLessThanOrEqual(MAX_FILES);
      expect(usage2.combinedCount).toBeLessThanOrEqual(MAX_FILES);
      expect(stats2.fileCount).toBeLessThanOrEqual(MAX_FILES);
      expect(stats2.heldUnlinkedFiles).toBe(0);
      expect(usage2.combinedBytes).toBeLessThanOrEqual(MAX_FINAL_BYTES);
      expect(stats2.totalBytes).toBeLessThanOrEqual(MAX_FINAL_BYTES);
      expect(stats2.fileCount).toBe(usage2.combinedCount);
      expect(stats2.totalBytes).toBe(usage2.combinedBytes);

      // ---- body补传 -> publish ------------------------------------------
      const bodyResp = await client.putChunk(special.uploadId, 0, Buffer.from(specialPayload.subarray(0, BODY)));
      expect(bodyResp.status).toBe(200);
      const fullStatus = await client.status(special.uploadId);
      expect(fullStatus.contiguousChunks).toBe(2);
      expect(fullStatus.confirmedBytes).toBe(specialPayload.length);
      const specialPub = await client.complete(special.uploadId);
      expect(specialPub.version).toBe(special.version);
      const specialGot = await client.download("extra", specialPub.version);
      expect(sha256Hex(specialGot)).toBe(sha256Hex(specialPayload));

      // ---- retained + deleted verification ------------------------------
      for (const v of kept) {
        const got = await client.download(v.objectId, v.version);
        expect(sha256Hex(got)).toBe(sha256Hex(v.payload));
      }
      for (const v of deleted) {
        const r = await client.request("GET", `/objects/${v.objectId}/versions/${v.version}`);
        expect(r.status).toBe(404);
      }

      const usageF = await graderStyleUsage(dir, srv.process.pid ?? 0);
      expect(usageF.combinedCount).toBeLessThanOrEqual(MAX_FILES);

      await srv.stop("SIGTERM");
      srv = undefined;
    } finally {
      if (srv) await srv.stop("SIGKILL").catch(() => {});
      await rm(dir, { recursive: true, force: true });
    }
  }, 120000);
});
