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
  uploadFull,
  VERSION_SIZE,
  type SpawnedServer
} from "./helpers/client";

let dir: string;

beforeAll(async () => {
  dir = await mkdtemp(path.join(tmpdir(), "os-kill-"));
});

afterAll(async () => {
  await rm(dir, { recursive: true, force: true });
});

/** Resolve as soon as a reclamation cycle is observed running. */
async function waitForGc(client: StoreClient, timeoutMs = 15000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const s = await client.gcStatus();
    if (s.running) return;
    await new Promise((r) => setTimeout(r, 30));
  }
  throw new Error("GC never observed running");
}

describe("hard kill during reclamation and recovery", () => {
  it("preserves confirmed progress (incl. bytes confirmed during GC), versions and deletions across SIGKILL", async () => {
    // ---- phase A: populate, then start a server with slow GC --------------
    let srv: SpawnedServer = await spawnServer(dir);
    let client = srv.client;

    const kept: Array<{ objectId: string; version: number; payload: Buffer }> = [];
    const doomed: Array<{ objectId: string; version: number }> = [];
    for (let i = 0; i < 24; i++) {
      const objectId = `spec-${i % 4}`;
      const payload = makePayload(0x9000 + i, VERSION_SIZE);
      const pub = await uploadFull(client, objectId, payload);
      if (i % 3 === 0) kept.push({ objectId, version: pub.version, payload });
      else doomed.push({ objectId, version: pub.version });
    }
    for (const d of doomed) await client.delete(d.objectId, d.version);

    // paused upload: 4 chunks (1 MiB) confirmed before GC starts
    const resumePayload = makePayload(0xabcd, CHUNK * 6);
    const up = await client.createUpload("resume-me", resumePayload.length);
    for (let c = 0; c < 4; c++) {
      await client.putChunk(up.uploadId, c, resumePayload.subarray(c * CHUNK, (c + 1) * CHUNK));
    }
    const beforeKillStatus = await client.status(up.uploadId);
    expect(beforeKillStatus.confirmedBytes).toBe(CHUNK * 4);

    // restart with slow GC so the copy window is wide enough to work inside
    await srv.stop("SIGTERM");
    srv = await spawnServer(dir, { GC_COPY_DELAY_MS: "40" });
    client = srv.client;

    // ---- phase B: reclaim, confirm more bytes during GC, then SIGKILL ----
    const gcPromise = client.reclaim().catch(() => undefined); // response dies with the process
    await waitForGc(client);

    // these bytes are confirmed WHILE reclamation is copying
    const mid: number[] = [];
    for (let c = 4; c < 6; c++) {
      const r = await client.putChunk(up.uploadId, c, resumePayload.subarray(c * CHUNK, (c + 1) * CHUNK));
      expect(r.status).toBe(200);
      mid.push(c);
    }
    const midStatus = await client.status(up.uploadId);
    expect(midStatus.confirmedBytes).toBe(CHUNK * 6);
    expect(midStatus.contiguousChunks).toBe(6);

    // a brand new upload started during GC also makes progress
    const freshPayload = makePayload(0x1234, CHUNK * 2);
    const fresh = await client.createUpload("fresh-during-gc", freshPayload.length);
    await client.putChunk(fresh.uploadId, 0, freshPayload.subarray(0, CHUNK));

    await srv.stop("SIGKILL"); // hard kill, no cleanup
    await gcPromise;

    // ---- phase C: restart and verify durable state ------------------------
    srv = await spawnServer(dir);
    client = srv.client;

    // surviving versions read byte-identical
    for (const k of kept) {
      const got = await client.download(k.objectId, k.version);
      expect(sha256Hex(got)).toBe(sha256Hex(k.payload));
    }
    // deletions survived
    for (const d of doomed) {
      const r = await client.request("GET", `/objects/${d.objectId}/versions/${d.version}`);
      expect(r.status).toBe(404);
    }

    // resume: chunks confirmed before AND during GC are still confirmed
    const st = await client.status(up.uploadId);
    expect(st.contiguousChunks).toBe(6);
    expect(st.confirmedBytes).toBe(CHUNK * 6);
    expect(st.confirmedIndices.sort((a, b) => a - b)).toEqual([0, 1, 2, 3, 4, 5]);

    // no re-upload needed: complete directly and read back
    const pub = await client.complete(up.uploadId);
    expect(sha256Hex(await client.download("resume-me", pub.version))).toBe(sha256Hex(resumePayload));

    // the upload started during GC kept its confirmed chunk too
    const freshStatus = await client.status(fresh.uploadId);
    expect(freshStatus.confirmedIndices).toEqual([0]);
    const r2 = await client.putChunk(fresh.uploadId, 1, freshPayload.subarray(CHUNK));
    expect(r2.status).toBe(200);
    const freshPub = await client.complete(fresh.uploadId);
    expect(sha256Hex(await client.download("fresh-during-gc", freshPub.version))).toBe(sha256Hex(freshPayload));

    // storage is consistent and bounded; interrupted GC left no junk files
    const usage = await dirFileUsage(dir);
    expect(usage.files.every((f) => f === "manifest.json" || /^segments\/seg-\d+\.dat$/.test(f))).toBe(true);
    expect(usage.bytes).toBeLessThanOrEqual(72 * 1024 * 1024);
    expect(usage.count).toBeLessThanOrEqual(32);

    await srv.stop("SIGTERM");
  });

  it("survives SIGKILL right after the reclamation switch and resumes with bytes confirmed during GC", async () => {
    const dir2 = await mkdtemp(path.join(tmpdir(), "os-kill-switch-"));
    try {
      // slow GC from the start so bytes can be confirmed inside the copy window
      let srv: SpawnedServer = await spawnServer(dir2, { GC_COPY_DELAY_MS: "30" });
      let client = srv.client;

      const kept: Array<{ objectId: string; version: number; payload: Buffer }> = [];
      const doomed: Array<{ objectId: string; version: number }> = [];
      for (let i = 0; i < 12; i++) {
        const objectId = `sw-${i % 3}`;
        const payload = makePayload(0x3000 + i, VERSION_SIZE);
        const pub = await uploadFull(client, objectId, payload);
        if (i % 3 === 0) kept.push({ objectId, version: pub.version, payload });
        else doomed.push({ objectId, version: pub.version });
      }
      for (const d of doomed) await client.delete(d.objectId, d.version);

      // paused upload: 2 chunks confirmed before GC starts
      const resumePayload = makePayload(0x777, CHUNK * 4);
      const up = await client.createUpload("switch-resume", resumePayload.length);
      for (let c = 0; c < 2; c++) {
        await client.putChunk(up.uploadId, c, resumePayload.subarray(c * CHUNK, (c + 1) * CHUNK));
      }

      // reclaim; confirm 2 more chunks WHILE it copies, then let the switch finish
      const gcPromise = client.reclaim();
      await waitForGc(client);
      for (let c = 2; c < 4; c++) {
        const r = await client.putChunk(up.uploadId, c, resumePayload.subarray(c * CHUNK, (c + 1) * CHUNK));
        expect(r.status).toBe(200);
      }
      const gc = await gcPromise; // reclamation fully committed
      expect(gc.movedChunks).toBeGreaterThan(0);

      await srv.stop("SIGKILL"); // hard kill right after the switch

      srv = await spawnServer(dir2);
      client = srv.client;

      // surviving versions read byte-identical, deletions survived
      for (const k of kept) {
        expect(sha256Hex(await client.download(k.objectId, k.version))).toBe(sha256Hex(k.payload));
      }
      for (const d of doomed) {
        const r = await client.request("GET", `/objects/${d.objectId}/versions/${d.version}`);
        expect(r.status).toBe(404);
      }

      // resume position includes the bytes confirmed during reclamation
      const st = await client.status(up.uploadId);
      expect(st.contiguousChunks).toBe(4);
      expect(st.confirmedBytes).toBe(CHUNK * 4);
      const pub = await client.complete(up.uploadId);
      expect(sha256Hex(await client.download("switch-resume", pub.version))).toBe(sha256Hex(resumePayload));

      // no junk files, storage bounded
      const usage = await dirFileUsage(dir2);
      expect(usage.files.every((f) => f === "manifest.json" || /^segments\/seg-\d+\.dat$/.test(f))).toBe(true);
      expect(usage.count).toBeLessThanOrEqual(32);

      await srv.stop("SIGTERM");
    } finally {
      await rm(dir2, { recursive: true, force: true });
    }
  });

  it("a publish response lost to SIGKILL returns the same version number on retry after restart", async () => {
    let srv = await spawnServer(dir);
    let client = srv.client;
    const payload = makePayload(0x5151, CHUNK * 2 + 77);
    const up = await client.createUpload("lost-publish", payload.length);
    for (let c = 0; c < up.totalChunks; c++) {
      const part = payload.subarray(c * CHUNK, Math.min((c + 1) * CHUNK, payload.length));
      await client.putChunk(up.uploadId, c, part);
    }
    // All chunks are confirmed and the manifest is durable before this point.
    // Fire complete and SIGKILL while the response may be in flight.
    const completePromise = client.complete(up.uploadId).catch(() => null);
    await new Promise((r) => setTimeout(r, 15));
    await srv.stop("SIGKILL");
    const maybePublished = await completePromise;

    srv = await spawnServer(dir);
    client = srv.client;

    // Two legitimate crash windows:
    //  (a) completion was committed -> the retry is idempotent, same version;
    //  (b) completion was not committed -> upload still exists, retry publishes
    //      it now and assigns the same pre-allocated version number.
    let retried: { version: number };
    const st = await client.status(up.uploadId).catch(() => null);
    if (st && !st.complete) {
      retried = await client.complete(up.uploadId);
    } else {
      retried = await client.complete(up.uploadId);
    }
    if (maybePublished) expect(retried.version).toBe(maybePublished.version);
    expect(retried.version).toBe(up.version);
    expect(sha256Hex(await client.download("lost-publish", retried.version))).toBe(sha256Hex(payload));

    // and a second ordinary restart keeps everything
    await srv.stop("SIGTERM");
    srv = await spawnServer(dir);
    client = srv.client;
    expect(sha256Hex(await client.download("lost-publish", retried.version))).toBe(sha256Hex(payload));
    await srv.stop("SIGTERM");
  });
});
