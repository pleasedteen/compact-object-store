#!/usr/bin/env node
// Standalone acceptance harness for arbitrary byte-position uploads.
//
//   node scripts/byte-range-stress.mjs stress  # 3 x 48 MiB concurrent, pause at tail + GC + RSS
//   node scripts/byte-range-stress.mjs crash   # one published, two in-flight -> SIGKILL -> restart
//   node scripts/byte-range-stress.mjs all     # both (default)
//
// It spawns the compiled server in dist/server.js. Build first with `npm run build`.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import http from "node:http";

const ROOT = path.resolve(import.meta.dirname, "..");
const SERVER = path.join(ROOT, "dist", "server.js");
const MiB = 1024 * 1024;
const SIZE = 48 * MiB;
const CHUNK = 256 * 1024;
const PAUSE_TAIL = 1; // hold each request with exactly its final byte unsent
const RSS_LIMIT = 128 * MiB;

function sha256(buffer) {
  return createHash("sha256").update(buffer).digest("hex");
}

function startServer(dataDir, extraEnv = {}) {
  const child = spawn(process.execPath, [SERVER], {
    cwd: ROOT,
    env: {
      ...process.env,
      OBJECT_STORE_DIR: dataDir,
      PORT: "0",
      FAULT_INJECTION: "1",
      ...extraEnv
    },
    stdio: ["ignore", "pipe", "pipe"]
  });

  let output = "";
  const whenListening = new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`server startup timeout\n${output}`));
    }, 20000);
    child.stdout.on("data", (chunk) => {
      output += chunk.toString();
      const match = /listening on http:\/\/127\.0\.0\.1:(\d+)/.exec(output);
      if (match) {
        clearTimeout(timer);
        resolve({ child, port: Number(match[1]) });
      }
    });
    child.stderr.on("data", (chunk) => {
      output += chunk.toString();
    });
    child.on("exit", (code, signal) => {
      clearTimeout(timer);
      reject(new Error(`server exited early code=${code} signal=${signal}\n${output}`));
    });
  });

  let exitInfo = null;
  child.once("exit", (code, signal) => {
    exitInfo = { code, signal };
  });

  return {
    child,
    whenListening,
    stop: (signal = "SIGTERM") =>
      new Promise((resolve) => {
        if (exitInfo) {
          resolve(exitInfo);
          return;
        }
        child.once("exit", (code, exitSignal) => resolve({ code, signal: exitSignal }));
        child.kill(signal);
      })
  };
}

async function waitHealth(port, timeoutMs = 10000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const body = await jsonRequest(port, "GET", "/health");
      if (body.ok) return;
    } catch {
      // server is starting
    }
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error("health check timed out");
}

function jsonRequest(port, method, urlPath, body) {
  return new Promise((resolve, reject) => {
    const payload = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
    const req = http.request(
      {
        host: "127.0.0.1",
        port,
        path: urlPath,
        method,
        headers: payload ? { "content-type": "application/json", "content-length": payload.length } : {}
      },
      (res) => {
        const parts = [];
        res.on("data", (c) => parts.push(c));
        res.on("end", () => {
          const raw = Buffer.concat(parts).toString("utf8");
          let json = null;
          try {
            json = raw ? JSON.parse(raw) : null;
          } catch {
            // leave json null for non-JSON error diagnostics
          }
          if (res.statusCode < 200 || res.statusCode >= 300) {
            reject(new Error(`${method} ${urlPath} failed ${res.statusCode}: ${raw.slice(0, 1000)}`));
            return;
          }
          resolve(json);
        });
      }
    );
    req.on("error", reject);
    if (payload) req.write(payload);
    req.end();
  });
}

function putBuffer(port, urlPath, body, headers = {}) {
  return new Promise((resolve, reject) => {
    const req = http.request(
      {
        host: "127.0.0.1",
        port,
        path: urlPath,
        method: "PUT",
        headers: { "content-type": "application/octet-stream", "content-length": body.length, ...headers }
      },
      (res) => {
        const parts = [];
        res.on("data", (c) => parts.push(c));
        res.on("end", () => {
          const raw = Buffer.concat(parts);
          let json = null;
          try {
            json = JSON.parse(raw.toString("utf8") || "{}");
          } catch {}
          resolve({ status: res.statusCode ?? 0, json, raw });
        });
      }
    );
    req.on("error", reject);
    req.end(body);
  });
}

async function downloadSha256(port, objectId, version) {
  return new Promise((resolve, reject) => {
    const req = http.get(
      {
        host: "127.0.0.1",
        port,
        path: `/objects/${encodeURIComponent(objectId)}/versions/${version}`
      },
      (res) => {
        if (res.statusCode !== 200) {
          res.resume();
          reject(new Error(`download ${objectId} v${version} failed ${res.statusCode}`));
          return;
        }
        const hash = createHash("sha256");
        let length = 0;
        res.on("data", (chunk) => {
          hash.update(chunk);
          length += chunk.length;
        });
        res.on("end", () => resolve({ sha: hash.digest("hex"), length }));
        res.on("error", reject);
      }
    );
    req.on("error", reject);
  });
}

/**
 * Send a range from offset 0. Stop after pauseBytes have been written and wait
 * for `release`; the caller can then run GC while the HTTP request is still open.
 */
function sendPausedRange(port, uploadId, payload, pauseBytes, onPause, release) {
  const req = http.request({
    host: "127.0.0.1",
    port,
    path: `/uploads/${encodeURIComponent(uploadId)}/bytes/0`,
    method: "PUT",
    headers: {
      "content-type": "application/octet-stream",
      "content-length": String(payload.length)
    }
  });

  let resolveDone;
  let rejectDone;
  const done = new Promise((resolve, reject) => {
    resolveDone = resolve;
    rejectDone = reject;
  });

  req.on("error", rejectDone);
  req.on("response", (res) => {
    const parts = [];
    res.on("data", (c) => parts.push(c));
    res.on("end", () => {
      const raw = Buffer.concat(parts).toString("utf8");
      let json = null;
      try {
        json = JSON.parse(raw || "{}");
      } catch {}
      if (res.statusCode !== 200) rejectDone(new Error(`byte upload ${uploadId} failed ${res.statusCode}: ${raw}`));
      else resolveDone({ status: res.statusCode, json });
    });
  });

  let sent = 0;
  let paused = false;

  const writeUntil = (target, thenDone) => {
    while (sent < target) {
      const length = Math.min(256 * 1024, target - sent);
      const chunk = payload.subarray(sent, sent + length);
      const keepGoing = req.write(chunk);
      sent += length;
      if (!keepGoing) {
        req.once("drain", () => writeUntil(target, thenDone));
        return;
      }
    }
    thenDone();
  };

  writeUntil(pauseBytes, () => {
    if (!paused) {
      paused = true;
      onPause?.();
      void Promise.resolve(release).then(
        () =>
          writeUntil(payload.length, () => {
            req.end();
          }),
        (err) => req.destroy(err)
      );
    }
  });

  return { req, done };
}

function readVmHwm(pid) {
  try {
    const status = readFileSync(`/proc/${pid}/status`, "utf8");
    const match = /VmHWM:\s+(\d+)\s+kB/.exec(status);
    return match ? Number(match[1]) * 1024 : 0;
  } catch {
    return 0;
  }
}

function startRssSampler(pid) {
  let peakRss = 0;
  const timer = setInterval(() => {
    try {
      const status = readFileSync(`/proc/${pid}/status`, "utf8");
      const match = /VmRSS:\s+(\d+)\s+kB/.exec(status);
      if (match) peakRss = Math.max(peakRss, Number(match[1]) * 1024);
    } catch {
      // process may have exited
    }
  }, 20);
  return {
    stop() {
      clearInterval(timer);
      return Math.max(peakRss, readVmHwm(pid));
    }
  };
}

async function waitForSpoolBytes(port, expectedBytes, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs;
  let last = 0;
  while (Date.now() < deadline) {
    const stats = await jsonRequest(port, "GET", "/stats");
    last = stats.otherBytes ?? 0;
    if (last >= expectedBytes - 4096) return stats;
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`timed out waiting for ${expectedBytes} spool bytes, last=${last}`);
}

async function uploadChunkedSeed(port, objectId, payload) {
  const up = await jsonRequest(port, "POST", `/objects/${objectId}/uploads`, { size: payload.length });
  for (let i = 0; i < up.totalChunks; i++) {
    const start = i * CHUNK;
    const part = payload.subarray(start, Math.min(start + CHUNK, payload.length));
    const r = await putBuffer(port, `/uploads/${up.uploadId}/chunks/${i}`, Buffer.from(part));
    assert.equal(r.status, 200, `seed chunk ${i} failed: ${r.raw.toString()}`);
  }
  return jsonRequest(port, "POST", `/uploads/${up.uploadId}/complete`);
}

async function runStress() {
  const dir = await mkdtemp(path.join(os.tmpdir(), "os-byte-stress-"));
  console.log(`[stress] data dir: ${dir}`);
  const server = await startServer(dir);
  const { child, port } = await server.whenListening;
  const rss = startRssSampler(child.pid);
  try {
    await waitHealth(port);
    console.log(`[stress] server port ${port}, idle VmHWM=${(readVmHwm(child.pid) / MiB).toFixed(1)} MiB`);

    // Put some ordinary chunked versions through delete/interleave and GC so
    // reclamation has real live/dead work while the large byte requests pause.
    for (let i = 0; i < 8; i++) {
      const payload = randomBytes(1 * MiB);
      await uploadChunkedSeed(port, `gc-seed-${i}`, payload);
    }
    // Upload order assigns versions 1..8; odd zero-based seed indices own the
    // even version numbers and are deleted to create interlaced live/dead data.
    for (const i of [1, 3, 5, 7]) {
      await jsonRequest(port, "DELETE", `/objects/gc-seed-${i}/versions/${i + 1}`);
    }

    const uploads = [];
    const payloads = [];
    for (let i = 0; i < 3; i++) {
      const payload = randomBytes(SIZE);
      payloads.push(payload);
      const up = await jsonRequest(port, "POST", `/objects/byte-stress-${i}/uploads`, { size: SIZE });
      uploads.push({ ...up, objectId: `byte-stress-${i}` });
    }

    let pausedCount = 0;
    let markAllPaused;
    const allPaused = new Promise((resolve) => {
      markAllPaused = resolve;
    });
    let releaseAll;
    const release = new Promise((resolve) => {
      releaseAll = resolve;
    });

    const jobs = uploads.map((up, i) => {
      const job = sendPausedRange(
        port,
        up.uploadId,
        payloads[i],
        SIZE - PAUSE_TAIL,
        () => {
          pausedCount += 1;
          console.log(`[stress] upload ${i} paused at tail (${pausedCount}/3)`);
          if (pausedCount === 3) markAllPaused();
        },
        release
      );
      job.done.catch(() => {});
      return job;
    });

    await allPaused;
    await waitForSpoolBytes(port, 3 * (SIZE - PAUSE_TAIL));
    const pausedRss = rss.stop();
    console.log(`[stress] all three paused; sampled peak RSS=${(pausedRss / MiB).toFixed(1)} MiB`);

    const gcStart = Date.now();
    const gc = await jsonRequest(port, "POST", "/reclaim");
    console.log(`[stress] reclaim completed in ${Date.now() - gcStart}ms`, gc);
    assert.ok(gc.movedChunks > 0, "expected seeded chunks to be moved by GC");

    releaseAll();
    const responses = await Promise.all(jobs.map((job) => job.done));
    responses.forEach((r, i) => {
      assert.equal(r.status, 200, `byte request ${i} failed`);
      assert.equal(r.json.confirmedBytes, SIZE, `upload ${i} not fully confirmed`);
      console.log(`[stress] upload ${i} committed:`, r.json);
    });

    for (let i = 0; i < 3; i++) {
      const pub = await jsonRequest(port, "POST", `/uploads/${uploads[i].uploadId}/complete`);
      const got = await downloadSha256(port, uploads[i].objectId, pub.version);
      const expected = sha256(payloads[i]);
      assert.equal(got.sha, expected, `payload ${i} mismatch`);
      assert.equal(got.length, SIZE);
      console.log(`[stress] object ${i} published and verified sha256=${got.sha.slice(0, 16)}...`);
    }

    const stats = await jsonRequest(port, "GET", "/stats");
    const peakRss = rss.stop();
    console.log("[stress] stats:", stats);
    console.log(`[stress] peak RSS (VmHWM/sampled)=${(peakRss / MiB).toFixed(2)} MiB limit=128 MiB`);
    assert.ok(peakRss <= RSS_LIMIT, `peak RSS ${peakRss} exceeded 128 MiB`);

    await server.stop("SIGTERM");
    if (!process.env.KEEP_DIR) await rm(dir, { recursive: true, force: true });
    console.log("[stress] OK");
  } finally {
    rss.stop();
    await server.stop("SIGKILL").catch(() => {});
    if (!process.env.KEEP_DIR) await rm(dir, { recursive: true, force: true }).catch(() => {});
  }
}

async function runCrash() {
  const dir = await mkdtemp(path.join(os.tmpdir(), "os-byte-crash-"));
  console.log(`[crash] data dir: ${dir}`);
  let server = await startServer(dir);
  let { child, port } = await server.whenListening;
  const jobs = [];
  try {
    await waitHealth(port);

    const goodPayload = randomBytes(SIZE);
    const goodUp = await jsonRequest(port, "POST", "/objects/byte-crash-ok/uploads", { size: SIZE });
    const full = await putBuffer(port, `/uploads/${goodUp.uploadId}/bytes/0`, goodPayload);
    assert.equal(full.status, 200, `successful byte request failed: ${full.raw.toString()}`);
    const goodPub = await jsonRequest(port, "POST", `/uploads/${goodUp.uploadId}/complete`);
    const goodHash = sha256(goodPayload);

    const partial = [];
    for (let i = 0; i < 2; i++) {
      const payload = randomBytes(SIZE);
      partial.push(payload);
      const up = await jsonRequest(port, "POST", `/objects/byte-crash-partial-${i}/uploads`, { size: SIZE });
      let markPaused;
      const paused = new Promise((resolve) => {
        markPaused = resolve;
      });
      let release;
      const releasePromise = new Promise((resolve) => {
        release = resolve;
      });
      const job = sendPausedRange(
        port,
        up.uploadId,
        payload,
        SIZE - PAUSE_TAIL,
        () => markPaused(),
        releasePromise
      );
      job.done.catch(() => {});
      jobs.push({ ...job, uploadId: up.uploadId, release });
      await paused;
      console.log(`[crash] partial upload ${i} paused near tail`);
    }

    await waitForSpoolBytes(port, 2 * (SIZE - PAUSE_TAIL));
    await new Promise((r) => setTimeout(r, 300));

    console.log("[crash] sending SIGKILL to server while two requests are unfinished");
    await server.stop("SIGKILL");
    child = undefined;

    // Destroy client sockets only after the server is dead; their errors are
    // already detached via job.done.catch.
    for (const job of jobs) job.req.destroy();

    server = await startServer(dir);
    ({ child, port } = await server.whenListening);
    await waitHealth(port);
    console.log("[crash] restarted on same data directory");

    const goodStatus = await jsonRequest(port, "GET", `/uploads/${goodUp.uploadId}`);
    assert.equal(goodStatus.complete, true);
    assert.equal(goodStatus.size, SIZE);
    const downloaded = await downloadSha256(port, "byte-crash-ok", goodPub.version);
    assert.equal(downloaded.sha, goodHash);
    console.log("[crash] successful published object survived and matches");

    for (let i = 0; i < jobs.length; i++) {
      const status = await jsonRequest(port, "GET", `/uploads/${jobs[i].uploadId}`);
      assert.equal(status.complete, false);
      assert.equal(status.confirmedBytes, 0, `partial upload ${i} exposed confirmed bytes`);
      assert.deepEqual(status.confirmedRanges, [], `partial upload ${i} exposed ranges`);
      console.log(`[crash] unfinished upload ${i} has no committed byte ranges`);
    }

    const spoolFiles = await readdir(path.join(dir, "spool")).catch(() => []);
    assert.equal(spoolFiles.length, 0, `stale spool files remain: ${spoolFiles.join(",")}`);

    await server.stop("SIGTERM");
    if (!process.env.KEEP_DIR) await rm(dir, { recursive: true, force: true });
    console.log("[crash] OK");
  } finally {
    for (const job of jobs) job.req?.destroy();
    if (child) await server.stop("SIGKILL").catch(() => {});
    if (!process.env.KEEP_DIR) await rm(dir, { recursive: true, force: true }).catch(() => {});
  }
}

const mode = process.argv[2] ?? "all";
if (mode === "stress") await runStress();
else if (mode === "crash") await runCrash();
else if (mode === "all") {
  await runStress();
  await runCrash();
} else {
  console.error(`unknown mode ${mode}; expected stress, crash or all`);
  process.exit(2);
}
