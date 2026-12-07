#!/usr/bin/env node
// End-to-end crash-recovery smoke test, independent of the test runner.
//
// It spawns the built server as a real child process, publishes a version and
// leaves a second upload half-confirmed, deletes a version, then sends SIGKILL
// (no graceful shutdown) and restarts against the same data directory. After
// recovery it verifies: resume position, successful publish, byte-identical
// download, and that the deletion survived.
//
// Run after `npm run build`:  node scripts/e2e-check.mjs
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import http from "node:http";

const SERVER = path.resolve("dist/server.js");
const CHUNK = 256 * 1024;

function sha(data) {
  return createHash("sha256").update(data).digest("hex");
}
function payload(seed, size) {
  const out = Buffer.alloc(size);
  let off = 0;
  let counter = 0;
  while (off < size) {
    const b = createHash("sha256").update(`${seed}:${counter++}`).digest();
    b.copy(out, off, 0, Math.min(b.length, size - off));
    off += b.length;
  }
  return out;
}

function req(port, method, urlPath, body) {
  return new Promise((resolve, reject) => {
    const r = http.request({ host: "127.0.0.1", port, method, path: urlPath, headers: body ? { "content-length": Buffer.byteLength(body) } : {} }, (res) => {
      const parts = [];
      res.on("data", (c) => parts.push(c));
      res.on("end", () => {
        const raw = Buffer.concat(parts);
        let json = null;
        try { json = JSON.parse(raw.toString("utf8")); } catch { /* binary */ }
        resolve({ status: res.statusCode, json, raw });
      });
    });
    r.on("error", reject);
    if (body) r.write(body);
    r.end();
  });
}

function start(dataDir) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [SERVER], {
      env: { ...process.env, OBJECT_STORE_DIR: dataDir, PORT: "0" },
      stdio: ["ignore", "pipe", "pipe"]
    });
    let log = "";
    const t = setTimeout(() => reject(new Error("startup timeout: " + log)), 10000);
    child.stdout.on("data", (d) => {
      log += d;
      const m = /listening on http:\/\/127\.0\.0\.1:(\d+)/.exec(log);
      if (m) { clearTimeout(t); resolve({ child, port: Number(m[1]) }); }
    });
    child.stderr.on("data", (d) => { log += d; });
  });
}
const stop = (child, signal) => new Promise((res) => { child.once("exit", res); child.kill(signal); });

async function uploadFull(port, id, data) {
  const up = (await req(port, "POST", `/objects/${id}/uploads`, JSON.stringify({ size: data.length }))).json;
  for (let i = 0; i < up.totalChunks; i++) {
    await req(port, "PUT", `/uploads/${up.uploadId}/chunks/${i}`, data.subarray(i * CHUNK, Math.min((i + 1) * CHUNK, data.length)));
  }
  return (await req(port, "POST", `/uploads/${up.uploadId}/complete`)).json;
}

const dir = await mkdtemp(path.join(tmpdir(), "e2e-"));
try {
  // --- first life ---
  let srv = await start(dir);
  const keep = payload(1, CHUNK * 2);
  const doomed = payload(2, CHUNK);
  const keepPub = await uploadFull(srv.port, "keep", keep);
  const doomPub = await uploadFull(srv.port, "doomed", doomed);
  await req(srv.port, "DELETE", `/objects/doomed/versions/${doomPub.version}`);

  // half-finished resumable upload (2 of 4 chunks)
  const resumeData = payload(3, CHUNK * 4);
  const up = (await req(srv.port, "POST", "/objects/resume/uploads", JSON.stringify({ size: resumeData.length }))).json;
  for (let i = 0; i < 2; i++) await req(srv.port, "PUT", `/uploads/${up.uploadId}/chunks/${i}`, resumeData.subarray(i * CHUNK, (i + 1) * CHUNK));

  console.log("SIGKILL-ing server...");
  await stop(srv.child, "SIGKILL");

  // --- second life: recovery ---
  srv = await start(dir);
  const st = (await req(srv.port, "GET", `/uploads/${up.uploadId}`)).json;
  console.log("recovered confirmedBytes =", st.confirmedBytes, "(expect", CHUNK * 2, ")");
  if (st.confirmedBytes !== CHUNK * 2) throw new Error("resume position lost");

  for (let i = 2; i < up.totalChunks; i++) await req(srv.port, "PUT", `/uploads/${up.uploadId}/chunks/${i}`, resumeData.subarray(i * CHUNK, (i + 1) * CHUNK));
  const resumePub = (await req(srv.port, "POST", `/uploads/${up.uploadId}/complete`)).json;

  const dl = await req(srv.port, "GET", `/objects/keep/versions/${keepPub.version}`);
  if (sha(dl.raw) !== sha(keep)) throw new Error("kept version bytes differ after recovery");
  const rdl = await req(srv.port, "GET", `/objects/resume/versions/${resumePub.version}`);
  if (sha(rdl.raw) !== sha(resumeData)) throw new Error("resumed-and-published bytes differ");
  const deleted = await req(srv.port, "GET", `/objects/doomed/versions/${doomPub.version}`);
  if (deleted.status !== 404) throw new Error("deletion did not survive restart");

  console.log("E2E OK: resume, publish, byte-identical reads and deletion all survived SIGKILL");
  await stop(srv.child, "SIGTERM");
} finally {
  await rm(dir, { recursive: true, force: true });
}
