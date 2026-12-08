#!/usr/bin/env node
// Independent /stats verification for the three reclamation windows.
//
// One command:  npm run verify:stats   (builds first, then runs this script)
// Or after build: node scripts/verify-stats.mjs
//
// For each of the three moments called out in the task, the script spawns the
// REAL built server as a separate OS process, parks the relevant operation at
// its exact window via the test-only fault gates, calls GET /stats, and then
// independently recomputes the expected occupancy WITHOUT touching server
// internals:
//
//   1. every regular file still in the data directory, measured with stat()
//      (this sees a segment extended by a completed write but not yet
//      fsynced, and BOTH manifest.json + manifest.json.tmp while the temp
//      manifest is written but not renamed);
//   2. every open segment handle of the server process whose directory entry
//      is gone (".../segments/seg-N.dat (deleted)" in /proc/<pid>/fd), whose
//      real length is measured by stat() on /proc/<pid>/fd/<n> (an fstat of
//      the open inode) — this is the still-open old segment pinned by a
//      paused download, counted at its FULL length.
//
// The server's five response fields are compared field-by-field against that
// oracle at the same parked instant. The script also checks the lifecycle
// guarantees: the parked download resumes to byte-identical content, the old
// segment disappears from accounting after its handle closes, and downloads of
// a deleted version stay 404 before and after.
//
// Linux only (uses /proc/<pid>/fd); the project's vitest suite covers the same
// accounting in-process on all platforms where Node runs.

import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import {
  mkdtempSync,
  rmSync,
  readdirSync,
  statSync,
  readlinkSync,
  existsSync
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import http from "node:http";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "..");
const SERVER = process.env.OBJECT_STORE_SERVER ?? path.join(ROOT, "dist", "server.js");
const CHUNK = 256 * 1024;

let failures = 0;
let checks = 0;

function check(cond, label, detail = "") {
  checks++;
  if (cond) {
    console.log(`  ✓ ${label}`);
  } else {
    failures++;
    console.log(`  ✗ ${label}${detail ? `  -> ${detail}` : ""}`);
  }
}

function sha256(buf) {
  return createHash("sha256").update(buf).digest("hex");
}

/** Deterministic high-entropy payload, same construction as tests/helpers. */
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

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---------------------------------------------------------------------------
// Independent ground-truth oracle: directory files + open handles' lengths.
// ---------------------------------------------------------------------------

/** Measure every regular file currently reachable in the data directory. */
function directoryOracle(dataDir) {
  const files = [];
  let count = 0;
  let bytes = 0;
  let manifestBytes = 0;
  let segDirBytes = 0;

  const walk = (dir, relPrefix) => {
    let entries;
    try {
      entries = readdirSync(dir, { withFileTypes: true });
    } catch (err) {
      if (err.code === "ENOENT") return;
      throw err;
    }
    for (const ent of entries) {
      const full = path.join(dir, ent.name);
      const rel = relPrefix ? `${relPrefix}/${ent.name}` : ent.name;
      if (ent.isDirectory()) {
        walk(full, rel);
        continue;
      }
      if (!ent.isFile()) continue;
      const st = statSync(full); // real kernel length, incl. un-fsynced extension
      count++;
      bytes += st.size;
      files.push({ rel, name: ent.name, size: st.size });
      if (ent.name.startsWith("manifest")) manifestBytes += st.size;
      if (/^segments\/seg-\d+\.dat$/.test(rel)) segDirBytes += st.size;
    }
  };
  walk(dataDir, "");
  return { count, bytes, manifestBytes, segDirBytes, files };
}

/**
 * Measure open segment handles of `pid` whose directory entry has been
 * unlinked. stat('/proc/<pid>/fd/<n>') follows the magic symlink and returns
 * the open inode's real length (equivalent to fstat on the handle).
 */
function heldHandleOracle(pid, dataDir) {
  const fdDir = `/proc/${pid}/fd`;
  const held = [];
  let heldBytes = 0;
  let fds;
  try {
    fds = readdirSync(fdDir);
  } catch (err) {
    throw new Error(`cannot scan ${fdDir}: ${err.message}`);
  }
  for (const fd of fds) {
    const fdPath = path.join(fdDir, fd);
    let link;
    try {
      link = readlinkSync(fdPath);
    } catch {
      continue; // fd closed between readdir and readlink
    }
    const m = /^(.+\/segments\/seg-(\d+)\.dat)( \(deleted\))?$/.exec(link);
    if (!m) continue;
    const openedPath = m[1];
    const id = Number(m[2]);
    if (openedPath !== path.join(dataDir, "segments", `seg-${id}.dat`)) continue;
    const st = statSync(fdPath); // actual length of the still-open file
    held.push({ id, fd, size: st.size, deleted: Boolean(m[3]) });
    if (m[3]) heldBytes += st.size;
  }
  return { heldCount: held.filter((h) => h.deleted).length, heldBytes, held };
}

/** The exact stats shape the oracle implies for the same instant. */
function expectedStats(dir, held) {
  return {
    fileCount: dir.count + held.heldCount,
    totalBytes: dir.bytes + held.heldBytes,
    segmentBytes: dir.segDirBytes + held.heldBytes,
    manifestBytes: dir.manifestBytes,
    heldUnlinkedFiles: held.heldCount
  };
}

function compareStats(label, stats, dataDir, pid) {
  const dir = directoryOracle(dataDir);
  const held = heldHandleOracle(pid, dataDir);
  const expected = expectedStats(dir, held);

  console.log(`  [oracle] directory files=${dir.count} bytes=${dir.bytes} ` +
    `(manifest=${dir.manifestBytes}, segment-dir=${dir.segDirBytes})`);
  for (const f of dir.files) console.log(`            disk  ${f.rel} ${f.size}B`);
  console.log(`  [oracle] deleted open segment handles=${held.heldCount} bytes=${held.heldBytes}`);
  for (const h of held.held) console.log(`            fd    seg-${h.id} fd=${h.fd} size=${h.size}B deleted=${h.deleted}`);
  console.log(`  [stats ] ${JSON.stringify(stats)}`);

  for (const field of ["fileCount", "totalBytes", "segmentBytes", "manifestBytes", "heldUnlinkedFiles"]) {
    check(
      stats[field] === expected[field],
      `${label}: ${field} matches independent oracle`,
      `server=${stats[field]} oracle=${expected[field]}`
    );
  }
  // The supported layout is exactly manifest* + segments/seg-*.dat, so the
  // two byte buckets must add up to the total.
  check(
    expected.totalBytes === expected.manifestBytes + expected.segmentBytes,
    `${label}: oracle buckets sum to total`,
    `${expected.totalBytes} !== ${expected.manifestBytes} + ${expected.segmentBytes}`
  );
  return { dir, held, expected };
}

// ---------------------------------------------------------------------------
// HTTP + process helpers
// ---------------------------------------------------------------------------

function request(port, method, urlPath, body, headers = {}) {
  return new Promise((resolve, reject) => {
    const payload = body === undefined || body === null ? null : Buffer.isBuffer(body) ? body : Buffer.from(body);
    const finalHeaders = { ...headers };
    if (payload) finalHeaders["content-length"] = String(payload.length);
    const req = http.request({ host: "127.0.0.1", port, method, path: urlPath, headers: finalHeaders }, (res) => {
      const chunks = [];
      res.on("data", (c) => chunks.push(c));
      res.on("end", () => {
        const raw = Buffer.concat(chunks);
        let json = null;
        if ((res.headers["content-type"] ?? "").includes("json")) {
          try { json = JSON.parse(raw.toString("utf8") || "{}"); } catch { /* keep null */ }
        }
        resolve({ status: res.statusCode ?? 0, raw, json });
      });
    });
    req.on("error", reject);
    if (payload) req.write(payload);
    req.end();
  });
}

function spawnServer(dataDir, envExtra = {}) {
  const child = spawn(process.execPath, [SERVER], {
    env: {
      ...process.env,
      OBJECT_STORE_DIR: dataDir,
      PORT: "0",
      FAULT_INJECTION: "1",
      ...envExtra
    },
    stdio: ["ignore", "pipe", "pipe"]
  });
  let output = "";
  child.stdout.on("data", (d) => { output += d.toString(); });
  child.stderr.on("data", (d) => { output += d.toString(); });
  const portPromise = new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`server startup timeout for ${dataDir}\n${output}`)), 20000);
    const iv = setInterval(() => {
      const m = /listening on http:\/\/127\.0\.0\.1:(\d+)/.exec(output);
      if (m) {
        clearInterval(iv);
        clearTimeout(timer);
        resolve(Number(m[1]));
      }
    }, 15);
  });
  return {
    child,
    portPromise,
    async stop() {
      if (child.exitCode === null && child.signalCode === null) {
        await new Promise((resolve) => {
          const t = setTimeout(() => { try { child.kill("SIGKILL"); } catch {} }, 5000);
          child.once("exit", () => { clearTimeout(t); resolve(); });
          child.kill("SIGTERM");
        });
      }
    }
  };
}

async function waitForHold(port, token, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const r = await request(port, "GET", `/__fault/hold/status?token=${encodeURIComponent(token)}`);
    if (r.status === 200 && r.json && r.json.waiting === true) return;
    await sleep(20);
  }
  throw new Error(`fault gate ${token} never parked`);
}

async function resumeGate(port, token) {
  const r = await request(port, "POST", `/__fault/hold/resume?token=${encodeURIComponent(token)}`);
  if (r.status !== 200 || !r.json || r.json.ok !== true) {
    throw new Error(`resume ${token} failed: ${r.status} ${r.raw.toString().slice(0, 200)}`);
  }
}

async function uploadFull(port, objectId, payload) {
  const created = (await request(port, "POST", `/objects/${encodeURIComponent(objectId)}/uploads`,
    JSON.stringify({ size: payload.length }), { "content-type": "application/json" })).json;
  if (!created || created.totalChunks == null) throw new Error("createUpload failed");
  for (let i = 0; i < created.totalChunks; i++) {
    const part = payload.subarray(i * CHUNK, Math.min((i + 1) * CHUNK, payload.length));
    const r = await request(port, "PUT", `/uploads/${created.uploadId}/chunks/${i}`, Buffer.from(part),
      { "content-type": "application/octet-stream" });
    if (r.status !== 200) throw new Error(`chunk ${i} failed: ${r.status} ${r.raw.toString().slice(0, 200)}`);
  }
  const pub = (await request(port, "POST", `/uploads/${created.uploadId}/complete`)).json;
  return { ...created, ...pub };
}

/** Start a download that the server parks after the first 16 KiB piece. */
function startPausedDownload(port, objectId, version, afterBytes, token) {
  const chunks = [];
  let resolveEnd;
  let rejectEnd;
  const full = new Promise((resolve, reject) => { resolveEnd = () => resolve(Buffer.concat(chunks)); rejectEnd = reject; });
  const req = http.get(
    {
      host: "127.0.0.1",
      port,
      path: `/objects/${encodeURIComponent(objectId)}/versions/${version}` +
        `?hold=${encodeURIComponent(token)}&afterBytes=${afterBytes}`
    },
    (res) => {
      if (res.statusCode !== 200) {
        res.resume();
        rejectEnd(new Error(`paused download status ${res.statusCode}`));
        return;
      }
      res.on("data", (c) => chunks.push(c));
      res.on("end", () => resolveEnd());
      res.on("error", rejectEnd);
    }
  );
  req.on("error", rejectEnd);
  return { token, full, resume: () => resumeGate(port, token) };
}

function freshDir(prefix) {
  return mkdtempSync(path.join(tmpdir(), `verify-stats-${prefix}-`));
}

// ---------------------------------------------------------------------------
// Scenario A: segment extended by a write, fsync not yet done.
// ---------------------------------------------------------------------------

async function scenarioA() {
  console.log("\n=== 场景 A：段扩长后尚未刷盘（write 已扩展文件长度，fsync 未完成）===");
  const dataDir = freshDir("a-write-");
  const server = spawnServer(dataDir, { WRITE_EXTEND_HOLD_TOKEN: "verify-write-a" });
  try {
    const port = await server.portPromise;
    const token = "verify-write-a";
    const payload = makePayload(0x0a01, CHUNK); // exactly one 256 KiB chunk

    const up = (await request(port, "POST", "/objects/case-a/uploads",
      JSON.stringify({ size: payload.length }), { "content-type": "application/json" })).json;
    check(up && up.uploadId, "A: upload created", JSON.stringify(up));

    // Fire the chunk write and leave its response pending while the server is
    // parked inside writeAt after the extension but before fsync.
    const putPromise = request(port, "PUT", `/uploads/${up.uploadId}/chunks/0`, payload,
      { "content-type": "application/octet-stream" });
    await waitForHold(port, token);

    const segPath = path.join(dataDir, "segments", "seg-1.dat");
    const diskSizeAtWindow = statSync(segPath).size;
    check(diskSizeAtWindow === CHUNK,
      "A: directory segment already shows the extended length before fsync",
      `stat seg-1.dat=${diskSizeAtWindow} expected=${CHUNK}`);

    const statsR = await request(port, "GET", "/stats");
    check(statsR.status === 200, "A: /stats returns 200 while the write is parked", `status=${statsR.status} ${statsR.raw.toString().slice(0, 160)}`);
    if (statsR.status === 200) {
      compareStats("A", statsR.json, dataDir, server.child.pid);
      check(statsR.json.segmentBytes === CHUNK,
        "A: segmentBytes counts the extended (not stale/cached) length",
        `segmentBytes=${statsR.json.segmentBytes}`);
      check(statsR.json.heldUnlinkedFiles === 0, "A: nothing unlinked yet");
    }

    await resumeGate(port, token);
    const putR = await putPromise;
    check(putR.status === 200 && putR.json && putR.json.index === 0,
      "A: parked chunk write resumes and completes", `status=${putR.status} ${putR.raw.toString().slice(0, 120)}`);

    // After recovery the snapshot still matches a fresh independent measurement.
    const after = await request(port, "GET", "/stats");
    check(after.status === 200, "A: /stats after resume still 200");
    if (after.status === 200) compareStats("A-after", after.json, dataDir, server.child.pid);
  } finally {
    await server.stop();
    rmSync(dataDir, { recursive: true, force: true });
  }
}

// ---------------------------------------------------------------------------
// Scenario B: manifest.json.tmp fully written, rename not yet done.
// ---------------------------------------------------------------------------

async function scenarioB() {
  console.log("\n=== 场景 B：临时清单写完尚未替换（manifest.json + manifest.json.tmp 并存）===");
  const dataDir = freshDir("b-manifest-");
  const server = spawnServer(dataDir, { MANIFEST_RENAME_HOLD_TOKEN: "verify-manifest-b" });
  try {
    const port = await server.portPromise;
    const token = "verify-manifest-b";

    // First persist creates manifest.json with no replacement in flight.
    const first = (await request(port, "POST", "/objects/case-b1/uploads",
      JSON.stringify({ size: 1234 }), { "content-type": "application/json" })).json;
    check(first && first.uploadId, "B: first upload creates manifest.json", JSON.stringify(first));
    const manifestPath = path.join(dataDir, "manifest.json");
    const tmpPath = path.join(dataDir, "manifest.json.tmp");
    const oldManifestSize = statSync(manifestPath).size;

    // Second state change persists a new manifest: it parks after the tmp file
    // is durable and closed, before the rename over manifest.json.
    const create2Promise = request(port, "POST", "/objects/case-b2/uploads",
      JSON.stringify({ size: 4096 }), { "content-type": "application/json" });
    await waitForHold(port, token);

    check(statSync(manifestPath).size === oldManifestSize, "B: old manifest.json untouched while parked");
    const tmpSize = statSync(tmpPath).size;
    check(tmpSize > 0, "B: manifest.json.tmp is fully written", `tmp size=${tmpSize}`);

    const statsR = await request(port, "GET", "/stats");
    check(statsR.status === 200, "B: /stats returns 200 while the rename is parked",
      `status=${statsR.status} ${statsR.raw.toString().slice(0, 160)}`);
    if (statsR.status === 200) {
      const { dir } = compareStats("B", statsR.json, dataDir, server.child.pid);
      const manifestNames = dir.files.filter((f) => f.name.startsWith("manifest")).map((f) => f.name).sort();
      check(JSON.stringify(manifestNames) === JSON.stringify(["manifest.json", "manifest.json.tmp"]),
        "B: oracle sees BOTH manifests", manifestNames.join(","));
      check(statsR.json.fileCount === 2, "B: fileCount counts both manifest files",
        `fileCount=${statsR.json.fileCount}`);
      check(statsR.json.manifestBytes === oldManifestSize + tmpSize,
        "B: manifestBytes is the sum of both manifests' real lengths",
        `server=${statsR.json.manifestBytes} expected=${oldManifestSize + tmpSize}`);
    }

    await resumeGate(port, token);
    const create2 = await create2Promise;
    check(create2.status === 201 && create2.json && create2.json.uploadId,
      "B: parked manifest switch resumes and the upload is created",
      `status=${create2.status} ${create2.raw.toString().slice(0, 120)}`);

    check(!existsSync(tmpPath), "B: temp manifest was renamed away");
    const after = await request(port, "GET", "/stats");
    if (after.status === 200) compareStats("B-after", after.json, dataDir, server.child.pid);
  } finally {
    await server.stop();
    rmSync(dataDir, { recursive: true, force: true });
  }
}

// ---------------------------------------------------------------------------
// Scenario C: old segment unlinked by GC but still held by a paused download.
// ---------------------------------------------------------------------------

async function scenarioC() {
  console.log("\n=== 场景 C：旧段取消链接但下载仍暂停（fd 持有完整旧段长度）===");
  const dataDir = freshDir("c-held-");
  const server = spawnServer(dataDir);
  try {
    const port = await server.portPromise;
    const pid = server.child.pid;
    const payload = makePayload(0xc0ffee, CHUNK * 2); // 512 KiB -> seg-1 slots 0,1
    const payloadSha = sha256(payload);

    const pub = await uploadFull(port, "old-seg", payload);
    check(pub.version >= 1, "C: published 512 KiB version", `version=${pub.version}`);

    const dlToken = `verify-dl-c-${Date.now()}`;
    const dl = startPausedDownload(port, "old-seg", pub.version, 16 * 1024, dlToken);
    await waitForHold(port, dlToken); // server is parked inside the download loop
    check(true, "C: download parked after first 16 KiB with segment holds open");

    // Delete first: new downloads must be refused from now on.
    const delR = await request(port, "DELETE", `/objects/old-seg/versions/${pub.version}`);
    check(delR.status === 200 && delR.json && delR.json.deleted === true,
      "C: version deleted", `status=${delR.status}`);
    const probeNew = await request(port, "GET", `/objects/old-seg/versions/${pub.version}`);
    check(probeNew.status === 404, "C: new download of deleted version refused (404)", `status=${probeNew.status}`);

    // Reclaim compacts; with the version deleted its only segment is old and
    // gets unlinked while the paused download keeps the fd alive.
    const gcR = await request(port, "POST", "/reclaim");
    check(gcR.status === 200, "C: reclaim completes", `status=${gcR.status} ${gcR.raw.toString().slice(0, 160)}`);
    if (gcR.status === 200) {
      check(Array.isArray(gcR.json.unlinkedSegments) && gcR.json.unlinkedSegments.includes(1),
        "C: reclaim unlinks seg-1", `unlinked=${JSON.stringify(gcR.json.unlinkedSegments)}`);
    }

    // The critical instant: /stats must answer BEFORE the download resumes.
    const statsR = await request(port, "GET", "/stats");
    check(statsR.status === 200, "C: /stats returns 200 while the old segment is unlinked+held",
      `status=${statsR.status} ${statsR.raw.toString().slice(0, 200)}`);
    if (statsR.status === 200) {
      const { held } = compareStats("C", statsR.json, dataDir, pid);
      check(statsR.json.heldUnlinkedFiles === 1, "C: heldUnlinkedFiles=1 (the pinned old segment)",
        `got=${statsR.json.heldUnlinkedFiles}`);
      check(held.heldCount === 1 && held.held[0] && held.held[0].id === 1 && held.held[0].deleted,
        "C: /proc oracle finds exactly the deleted seg-1 handle",
        JSON.stringify(held.held));
      check(held.heldBytes === payload.length,
        "C: open handle reports the OLD segment's FULL length",
        `handle bytes=${held.heldBytes} expected=${payload.length}`);
      check(statsR.json.segmentBytes === payload.length,
        "C: segmentBytes includes the full unlinked old segment",
        `segmentBytes=${statsR.json.segmentBytes}`);
      check(statsR.json.fileCount === 2,
        "C: fileCount = manifest.json + held old segment",
        `fileCount=${statsR.json.fileCount}`);

      // Repeated/concurrent stats must never 500 in this window.
      const repeats = await Promise.all(Array.from({ length: 8 }, () => request(port, "GET", "/stats")));
      check(repeats.every((r) => r.status === 200), "C: 8 concurrent /stats calls all return 200",
        `statuses=${repeats.map((r) => r.status).join(",")}`);
    }

    // Resume the already-started download: it must still return the original bytes.
    await dl.resume();
    const full = await dl.full;
    check(full.length === payload.length, "C: resumed download returns the full original length",
      `got=${full.length} expected=${payload.length}`);
    check(sha256(full) === payloadSha, "C: resumed download content is byte-identical",
      `sha=${sha256(full)}`);

    // Wait until the server actually closes the pinned segment (map removal is
    // synchronous in release(); the /proc fd close may lag a moment).
    let closed = false;
    const deadline = Date.now() + 10000;
    while (Date.now() < deadline) {
      const h = heldHandleOracle(pid, dataDir);
      const s = (await request(port, "GET", "/stats")).json;
      if (h.heldCount === 0 && s && s.heldUnlinkedFiles === 0) { closed = true; break; }
      await sleep(30);
    }
    check(closed, "C: old segment removed from accounting after the download closes");

    const finalStatsR = await request(port, "GET", "/stats");
    check(finalStatsR.status === 200, "C: final /stats returns 200");
    if (finalStatsR.status === 200) compareStats("C-after-close", finalStatsR.json, dataDir, pid);

    const probeAfter = await request(port, "GET", `/objects/old-seg/versions/${pub.version}`);
    check(probeAfter.status === 404, "C: new download still refused after the held download finished",
      `status=${probeAfter.status}`);
  } finally {
    await server.stop();
    rmSync(dataDir, { recursive: true, force: true });
  }
}

async function main() {
  if (!existsSync(SERVER)) {
    console.error(`server build not found at ${SERVER}\nRun "npm run build" first (or use npm run verify:stats).`);
    process.exit(2);
  }
  console.log(`Independent /stats verification against ${SERVER}`);
  console.log(`node ${process.version} on ${process.platform}`);

  await scenarioA();
  await scenarioB();
  await scenarioC();

  console.log(`\n----------------------------------------`);
  console.log(`checks=${checks} failures=${failures}`);
  if (failures === 0) {
    console.log("VERIFY STATS OK: all three windows match the directory + open-handle oracle");
  } else {
    console.error(`VERIFY STATS FAILED: ${failures} check(s) failed`);
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error("verifier crashed:", err);
  process.exit(1);
});
