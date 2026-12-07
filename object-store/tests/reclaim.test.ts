import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { startServer } from "../src/http";
import type { RunningServer } from "../src/http";
import {
  CHUNK,
  DELETE_COUNT,
  dirFileUsage,
  makePayload,
  sha256Hex,
  StoreClient,
  uploadFull,
  VERSION_COUNT,
  VERSION_SIZE
} from "./helpers/client";

const MAX_FILES = 32;
const MAX_BYTES = 72 * 1024 * 1024;
const POST_GC_BYTES = 24 * 1024 * 1024;

let server: RunningServer;
let client: StoreClient;
let dir: string;
const payloads: Buffer[] = [];
const keptVersions = new Map<number, Buffer>(); // version number -> payload

beforeAll(async () => {
  dir = await mkdtemp(path.join(tmpdir(), "os-gc-"));
  server = await startServer(dir, 0);
  client = new StoreClient(`http://127.0.0.1:${server.port}`);
}, 60000);

afterAll(async () => {
  await server.close();
  await rm(dir, { recursive: true, force: true });
});

describe("acceptance: interlaced versions and online reclamation", () => {
  it("stores 128 incompressible 512 KiB versions using at most 32 files / 72 MiB", async () => {
    expect(VERSION_COUNT).toBe(128);
    expect(VERSION_SIZE).toBe(512 * 1024);

    // Upload in parallel waves to exercise concurrent writers.
    const wave = 16;
    const published: Array<{ version: number; index: number }> = [];
    for (let base = 0; base < VERSION_COUNT; base += wave) {
      const results = await Promise.all(
        Array.from({ length: Math.min(wave, VERSION_COUNT - base) }, async (_, w) => {
          const i = base + w;
          const payload = makePayload(0x5100 + i, VERSION_SIZE);
          payloads[i] = payload;
          const pub = await uploadFull(client, `slide-${i % 7}`, payload);
          return { version: pub.version, index: i };
        })
      );
      published.push(...results);
    }
    expect(published).toHaveLength(VERSION_COUNT);

    // every version is byte-identical on read-back
    await Promise.all(
      published.map(async ({ version, index }) => {
        const got = await client.download(`slide-${index % 7}`, version);
        expect(got.length).toBe(VERSION_SIZE);
        expect(sha256Hex(got)).toBe(sha256Hex(payloads[index]!));
      })
    );

    const usage = await dirFileUsage(dir);
    const stats = await client.stats();
    // 64 MiB of dense payload + tiny manifest, packed into 4 MiB segments => 16 files
    expect(usage.bytes).toBeLessThanOrEqual(MAX_BYTES);
    expect(usage.count).toBeLessThanOrEqual(MAX_FILES);
    expect(stats.totalBytes).toBeLessThanOrEqual(MAX_BYTES);
    expect(stats.fileCount).toBeLessThanOrEqual(MAX_FILES);
    expect(stats.heldUnlinkedFiles).toBe(0);
    expect(stats.fileCount).toBe(usage.count);
    expect(stats.totalBytes).toBe(usage.bytes);
  });

  it("deletes 96 versions interlaced with the 32 kept ones", async () => {
    // every 4th version is kept (indices 3,7,11,...); the other 96 are deleted
    const deleted: number[] = [];
    const kept: number[] = [];
    for (let i = 0; i < VERSION_COUNT; i++) {
      const version = i + 1; // versions are assigned 1..128 in upload order
      if (i % 4 === 3) {
        kept.push(version);
        keptVersions.set(version, payloads[i]!);
      } else {
        deleted.push(version);
      }
    }
    expect(deleted).toHaveLength(DELETE_COUNT);
    expect(kept).toHaveLength(32);

    // interlaced deletion order to prove ordering does not matter
    for (let k = 0; k < deleted.length; k += 2) {
      const pair = [deleted[k]!, deleted[k + 1]].filter((v): v is number => v !== undefined);
      await Promise.all(pair.map((v) => client.delete(`slide-${(v - 1) % 7}`, v)));
    }

    // deleted versions refuse new downloads
    const probe = await client.request("GET", `/objects/slide-0/versions/${deleted[0]}`);
    expect(probe.status).toBe(404);
  });

  it("completes reclamation while a download is paused halfway and a 1 MiB upload is paused", async () => {
    // --- paused download of a kept version, stopped halfway ----------------
    const keptEntry = [...keptVersions.entries()][0]!;
    const [keptVersion, keptPayload] = keptEntry;
    const held = await client.pausedDownload(`slide-${(keptVersion - 1) % 7}`, keptVersion, VERSION_SIZE / 2);
    expect(held.first.length).toBe(VERSION_SIZE / 2);

    // --- paused 1 MiB upload with four confirmed chunks --------------------
    const pausedPayload = makePayload(0xdead, CHUNK * 4);
    const pausedUp = await client.createUpload("paused-upload", pausedPayload.length);
    for (let c = 0; c < 4; c++) {
      const r = await client.putChunk(pausedUp.uploadId, c, pausedPayload.subarray(c * CHUNK, (c + 1) * CHUNK));
      expect(r.status).toBe(200);
    }
    const pausedStatus = await client.status(pausedUp.uploadId);
    expect(pausedStatus.confirmedBytes).toBe(CHUNK * 4);

    // --- reclaim must finish despite both pauses ---------------------------
    const gc = await client.reclaim();
    expect(gc.movedChunks).toBeGreaterThan(0);

    // --- accounting: held-unlinked files still count, total <= 24 MiB ------
    // The server's stats are the authoritative accounting: they include files
    // whose directory entry was removed but which a paused download still holds
    // open (exactly the acceptance rule). A plain directory walk cannot see
    // those unlinked files, so it is only used to bound the linked subset.
    const stats = await client.stats();
    const disk = await dirFileUsage(dir);
    expect(stats.heldUnlinkedFiles).toBeGreaterThan(0); // paused download pins old segments
    expect(disk.count).toBeLessThanOrEqual(MAX_FILES);
    expect(stats.fileCount).toBeLessThanOrEqual(MAX_FILES);
    expect(stats.totalBytes).toBeLessThanOrEqual(POST_GC_BYTES);
    // linked-only view must never exceed the full accounting
    expect(disk.bytes).toBeLessThanOrEqual(stats.totalBytes);

    // --- paused download finishes and matches pre-delete content ----------
    const full = await held.resume();
    expect(sha256Hex(full)).toBe(sha256Hex(keptPayload));

    // once holders drain, pinned files close and usage drops further
    const after = await client.stats();
    expect(after.heldUnlinkedFiles).toBe(0);
    expect(after.totalBytes).toBeLessThanOrEqual(stats.totalBytes);
    expect(after.totalBytes).toBeLessThanOrEqual(POST_GC_BYTES);

    // --- paused upload resumes from the confirmed position and publishes ---
    const st = await client.status(pausedUp.uploadId);
    expect(st.confirmedBytes).toBe(CHUNK * 4);
    const pub = await client.complete(pausedUp.uploadId);
    const back = await client.download("paused-upload", pub.version);
    expect(sha256Hex(back)).toBe(sha256Hex(pausedPayload));
  });

  it("all 32 surviving versions still read byte-identical, deleted ones stay gone", async () => {
    for (const [version, payload] of keptVersions) {
      const got = await client.download(`slide-${(version - 1) % 7}`, version);
      expect(sha256Hex(got)).toBe(sha256Hex(payload));
    }
    for (let i = 0; i < VERSION_COUNT; i++) {
      if (i % 4 === 3) continue;
      const r = await client.request("GET", `/objects/slide-${i % 7}/versions/${i + 1}`);
      expect(r.status).toBe(404);
    }
    const finalUsage = await dirFileUsage(dir);
    expect(finalUsage.bytes).toBeLessThanOrEqual(POST_GC_BYTES);
    expect(finalUsage.count).toBeLessThanOrEqual(MAX_FILES);
  });

  it("new uploads and downloads work normally after reclamation", async () => {
    const payload = makePayload(0xbeef, CHUNK * 2 + 9);
    const pub = await uploadFull(client, "after-gc", payload);
    expect(sha256Hex(await client.download("after-gc", pub.version))).toBe(sha256Hex(payload));
    const gc2 = await client.reclaim();
    expect(gc2.unlinkedSegments).toBeDefined();
    expect(sha256Hex(await client.download("after-gc", pub.version))).toBe(sha256Hex(payload));
  });
});
