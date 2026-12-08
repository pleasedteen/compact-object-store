import { afterEach, describe, expect, it } from "vitest";
import { mkdtemp, rm } from "node:fs/promises";
import { readdirSync, statSync, readlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { startServer } from "../src/http";
import type { RunningServer } from "../src/http";
import { CHUNK, makePayload, sha256Hex, StoreClient, uploadFull } from "./helpers/client";

// Same independent oracle as scripts/verify-stats.mjs, but measuring the
// in-process server's own fds via /proc/self/fd (the server runs inside the
// vitest worker). It cross-checks GET /stats against raw directory stat sizes
// plus fstat lengths of unlinked-but-open segment handles.

interface DirOracle {
  count: number;
  bytes: number;
  manifestBytes: number;
  segDirBytes: number;
}

function directoryOracle(dataDir: string): DirOracle {
  let count = 0;
  let bytes = 0;
  let manifestBytes = 0;
  let segDirBytes = 0;
  const walk = (dir: string, relPrefix: string): void => {
    for (const ent of readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, ent.name);
      const rel = relPrefix ? `${relPrefix}/${ent.name}` : ent.name;
      if (ent.isDirectory()) {
        walk(full, rel);
        continue;
      }
      if (!ent.isFile()) continue;
      const st = statSync(full);
      count++;
      bytes += st.size;
      if (ent.name.startsWith("manifest")) manifestBytes += st.size;
      if (/^segments\/seg-\d+\.dat$/.test(rel)) segDirBytes += st.size;
    }
  };
  walk(dataDir, "");
  return { count, bytes, manifestBytes, segDirBytes };
}

interface HeldOracle {
  heldCount: number;
  heldBytes: number;
  ids: number[];
}

function heldHandleOracle(dataDir: string, pid = process.pid): HeldOracle {
  let heldCount = 0;
  let heldBytes = 0;
  const ids: number[] = [];
  for (const fd of readdirSync(`/proc/${pid}/fd`)) {
    const fdPath = `/proc/${pid}/fd/${fd}`;
    let link: string;
    try {
      link = readlinkSync(fdPath);
    } catch {
      continue;
    }
    const m = /^(.+\/segments\/seg-(\d+)\.dat)( \(deleted\))?$/.exec(link);
    if (!m || !m[3]) continue;
    if (m[1] !== path.join(dataDir, "segments", `seg-${m[2]}.dat`)) continue;
    const st = statSync(fdPath);
    heldCount++;
    heldBytes += st.size;
    ids.push(Number(m[2]));
  }
  return { heldCount, heldBytes, ids };
}

function expectedStats(dataDir: string) {
  const dir = directoryOracle(dataDir);
  const held = heldHandleOracle(dataDir);
  return {
    expected: {
      fileCount: dir.count + held.heldCount,
      totalBytes: dir.bytes + held.heldBytes,
      segmentBytes: dir.segDirBytes + held.heldBytes,
      manifestBytes: dir.manifestBytes,
      heldUnlinkedFiles: held.heldCount
    },
    dir,
    held
  };
}

async function waitFor(predicate: () => Promise<boolean> | boolean, timeoutMs: number, label: string): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error(`timed out waiting for ${label}`);
}

async function gateWaiting(client: StoreClient, token: string): Promise<boolean> {
  const r = await client.request<{ waiting: boolean }>("GET", `/__fault/hold/status?token=${encodeURIComponent(token)}`);
  return r.status === 200 && r.body.waiting === true;
}

async function waitForGate(client: StoreClient, token: string): Promise<void> {
  await waitFor(() => gateWaiting(client, token), 15000, `fault gate ${token}`);
}

async function resumeGate(client: StoreClient, token: string): Promise<void> {
  const r = await client.request("POST", `/__fault/hold/resume?token=${encodeURIComponent(token)}`);
  expect(r.status).toBe(200);
}

interface Harness {
  dir: string;
  server: RunningServer;
  client: StoreClient;
}

async function startHarness(): Promise<Harness> {
  const dir = await mkdtemp(path.join(tmpdir(), "os-stats-"));
  const server = await startServer(dir, 0);
  const client = new StoreClient(`http://127.0.0.1:${server.port}`);
  return { dir, server, client };
}

async function stopHarness(h: Harness): Promise<void> {
  await h.server.close();
  await rm(h.dir, { recursive: true, force: true });
}

const harnesses: Harness[] = [];
afterEach(async () => {
  while (harnesses.length) {
    const h = harnesses.pop()!;
    await stopHarness(h).catch(() => {});
  }
  delete process.env.WRITE_EXTEND_HOLD_TOKEN;
  delete process.env.MANIFEST_RENAME_HOLD_TOKEN;
});

// The /proc/<pid>/fd oracle is Linux-specific; the server-side snapshot itself
// uses portable stat/fstat APIs. The dedicated `npm run verify:stats` command
// is the Linux independent cross-check requested for the three windows.
describe.skipIf(process.platform !== "linux")("GET /stats during reclamation windows (independent oracle)", () => {
  it("counts the extended segment length while its write is parked before fsync", async () => {
    const h = await startHarness();
    harnesses.push(h);
    const { client, dir } = h;
    const token = "vitest-write-extend-a";
    process.env.WRITE_EXTEND_HOLD_TOKEN = token;

    const payload = makePayload(0x57a, CHUNK);
    const up = await client.createUpload("stats-window-a", payload.length);
    const putPromise = client.putChunk(up.uploadId, 0, payload);
    await waitForGate(client, token);

    // The directory entry already has the grown length; the server must use
    // real lengths, not the pre-write cached cursor.
    expect(statSync(path.join(dir, "segments", "seg-1.dat")).size).toBe(CHUNK);

    const stats = await client.stats();
    const { expected, held } = expectedStats(dir);
    expect(stats).toEqual(expected);
    expect(stats.segmentBytes).toBe(CHUNK);
    expect(stats.fileCount).toBe(2); // manifest.json + seg-1.dat
    expect(stats.heldUnlinkedFiles).toBe(0);
    expect(held.heldCount).toBe(0);

    await resumeGate(client, token);
    const put = await putPromise;
    expect(put.status).toBe(200);

    // After the operation recovers, the snapshot still matches the oracle.
    const after = await client.stats();
    expect(after).toEqual(expectedStats(dir).expected);
  });

  it("counts both manifest.json and manifest.json.tmp while the rename is parked", async () => {
    const h = await startHarness();
    harnesses.push(h);
    const { client, dir } = h;
    const token = "vitest-manifest-rename-b";
    process.env.MANIFEST_RENAME_HOLD_TOKEN = token;

    await client.createUpload("stats-window-b1", 1234); // first persist creates manifest.json
    const oldSize = statSync(path.join(dir, "manifest.json")).size;

    const create2 = client.createUpload("stats-window-b2", 4096);
    await waitForGate(client, token);

    const tmpPath = path.join(dir, "manifest.json.tmp");
    const tmpSize = statSync(tmpPath).size;
    expect(tmpSize).toBeGreaterThan(0);
    expect(statSync(path.join(dir, "manifest.json")).size).toBe(oldSize);

    const stats = await client.stats();
    const { expected, dir: oracle } = expectedStats(dir);
    expect(stats).toEqual(expected);
    expect(stats.fileCount).toBe(2);
    expect(stats.manifestBytes).toBe(oldSize + tmpSize);
    expect(stats.segmentBytes).toBe(0);
    expect(oracle.manifestBytes).toBe(oldSize + tmpSize);

    await resumeGate(client, token);
    const up2 = await create2;
    expect(up2.uploadId).toBeTruthy();
  });

  it("counts the unlinked still-open old segment at full length, then drops it after close", async () => {
    const h = await startHarness();
    harnesses.push(h);
    const { client, dir } = h;

    const payload = makePayload(0x57c, CHUNK * 2);
    const pub = await uploadFull(client, "stats-window-c", payload);

    const held = await client.pausedDownload("stats-window-c", pub.version, 16 * 1024);
    await waitForGate(client, held.token);

    await client.delete("stats-window-c", pub.version);
    const probeNew = await client.request("GET", `/objects/stats-window-c/versions/${pub.version}`);
    expect(probeNew.status).toBe(404);

    const gc = await client.reclaim();
    expect(gc.unlinkedSegments).toContain(1);

    // Critical window: stats before the paused download is resumed.
    const stats = await client.stats();
    const oracleNow = expectedStats(dir);
    expect(stats).toEqual(oracleNow.expected);
    expect(stats.heldUnlinkedFiles).toBe(1);
    expect(oracleNow.held.heldCount).toBe(1);
    expect(oracleNow.held.ids).toEqual([1]);
    expect(oracleNow.held.heldBytes).toBe(payload.length); // full old segment
    expect(stats.segmentBytes).toBe(payload.length);
    expect(stats.fileCount).toBe(2); // manifest.json + held seg-1

    // Existing download still returns the original bytes via the unlinked fd.
    const full = await held.resume();
    expect(full.length).toBe(payload.length);
    expect(sha256Hex(full)).toBe(sha256Hex(payload));

    // Once the handle really closes, the segment leaves the accounting.
    await waitFor(async () => {
      const s = await client.stats();
      return s.heldUnlinkedFiles === 0 && heldHandleOracle(dir).heldCount === 0;
    }, 10000, "held segment close");

    const finalStats = await client.stats();
    expect(finalStats).toEqual(expectedStats(dir).expected);
    expect(finalStats.heldUnlinkedFiles).toBe(0);

    // Deletion still refuses new downloads after the held one finished.
    const probeAfter = await client.request("GET", `/objects/stats-window-c/versions/${pub.version}`);
    expect(probeAfter.status).toBe(404);
  });

  it("never returns 500 and stays additive under concurrent stats, writes and GC", async () => {
    const h = await startHarness();
    harnesses.push(h);
    const { client } = h;

    for (let i = 0; i < 6; i++) {
      const payload = makePayload(0x57d + i, CHUNK * 2);
      await uploadFull(client, `race-${i % 2}`, payload);
    }
    for (let v = 1; v <= 6; v += 2) {
      await client.delete(`race-${(v - 1) % 2}`, v);
    }

    const gcPromise = client.reclaim().catch(() => undefined);
    const writer = (async () => {
      for (let i = 0; i < 12; i++) {
        const up = await client.createUpload(`race-write-${i}`, CHUNK);
        const r = await client.putChunk(up.uploadId, 0, makePayload(0x900 + i, CHUNK));
        if (r.status !== 200) throw new Error(`writer chunk failed ${r.status}`);
      }
    })();

    const statResults = await Promise.all(
      Array.from({ length: 80 }, () => client.request<unknown>("GET", "/stats").then((r) => r.status))
    );
    await writer;
    await gcPromise;

    expect(statResults.every((s) => s === 200)).toBe(true);
    const stats = await client.stats();
    expect(stats.totalBytes).toBe(stats.segmentBytes + stats.manifestBytes);
    expect(stats.heldUnlinkedFiles).toBeGreaterThanOrEqual(0);
  });
});
