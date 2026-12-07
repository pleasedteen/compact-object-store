import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { startServer } from "../src/http";
import type { RunningServer } from "../src/http";
import { CHUNK, makePayload, sha256Hex, StoreClient } from "./helpers/client";

let server: RunningServer;
let client: StoreClient;
let dir: string;

beforeAll(async () => {
  dir = await mkdtemp(path.join(tmpdir(), "os-core-"));
  server = await startServer(dir, 0);
  client = new StoreClient(`http://127.0.0.1:${server.port}`);
});

afterAll(async () => {
  await server.close();
  await rm(dir, { recursive: true, force: true });
});

describe("resumable upload semantics", () => {
  it("reports confirmed contiguous bytes for resume, including out-of-order chunks", async () => {
    const payload = makePayload(11, CHUNK * 4 + 17);
    const up = await client.createUpload("img-A", payload.length);
    expect(up.totalChunks).toBe(5);

    let st = await client.status(up.uploadId);
    expect(st.confirmedBytes).toBe(0);
    expect(st.contiguousChunks).toBe(0);

    // out of order: chunk 2 first
    await client.putChunk(up.uploadId, 2, payload.subarray(2 * CHUNK, 3 * CHUNK));
    st = await client.status(up.uploadId);
    expect(st.confirmedBytes).toBe(0); // gap means no contiguous confirmation
    expect(st.confirmedIndices).toEqual([2]);

    await client.putChunk(up.uploadId, 0, payload.subarray(0, CHUNK));
    await client.putChunk(up.uploadId, 1, payload.subarray(CHUNK, 2 * CHUNK));
    st = await client.status(up.uploadId);
    expect(st.contiguousChunks).toBe(3);
    expect(st.confirmedBytes).toBe(3 * CHUNK);

    for (const i of [3, 4]) {
      const part = payload.subarray(i * CHUNK, Math.min((i + 1) * CHUNK, payload.length));
      const r = await client.putChunk(up.uploadId, i, part);
      expect(r.status, r.raw.toString()).toBe(200);
    }
    st = await client.status(up.uploadId);
    expect(st.contiguousChunks).toBe(5);
    expect(st.confirmedBytes).toBe(payload.length); // capped at object size

    const pub = await client.complete(up.uploadId);
    const got = await client.download("img-A", pub.version);
    expect(sha256Hex(got)).toBe(sha256Hex(payload));
  });

  it("accepts byte-identical retried chunk requests without changing progress", async () => {
    const payload = makePayload(22, CHUNK * 2);
    const up = await client.createUpload("img-B", payload.length);
    const part = payload.subarray(0, CHUNK);
    const r1 = await client.putChunk(up.uploadId, 0, Buffer.from(part));
    const r2 = await client.putChunk(up.uploadId, 0, Buffer.from(part));
    const r3 = await client.putChunk(up.uploadId, 0, Buffer.from(part));
    expect(r1.status).toBe(200);
    expect(r2.body.duplicated).toBe(true);
    expect(r3.body.duplicated).toBe(true);
    expect(r1.body.sha).toBe(r3.body.sha);

    const st = await client.status(up.uploadId);
    expect(st.confirmedIndices).toEqual([0]);
  });

  it("fails the whole request on overlapping-byte conflict and keeps prior state", async () => {
    const payload = makePayload(33, CHUNK * 2);
    const up = await client.createUpload("img-C", payload.length);
    await client.putChunk(up.uploadId, 0, payload.subarray(0, CHUNK));
    const before = await client.status(up.uploadId);

    const evil = makePayload(999, CHUNK);
    const bad = await client.putChunk(up.uploadId, 0, evil);
    expect(bad.status).toBe(409);

    const after = await client.status(up.uploadId);
    expect(after.confirmedBytes).toBe(before.confirmedBytes);
    expect(after.confirmedIndices).toEqual(before.confirmedIndices);

    // content still intact: finish with original bytes and publish
    await client.putChunk(up.uploadId, 1, payload.subarray(CHUNK));
    const pub = await client.complete(up.uploadId);
    expect(sha256Hex(await client.download("img-C", pub.version))).toBe(sha256Hex(payload));
  });

  it("refuses to publish before all chunks are confirmed", async () => {
    const up = await client.createUpload("img-D", CHUNK * 2);
    await client.putChunk(up.uploadId, 0, makePayload(7, CHUNK));
    const r = await client.request("POST", `/uploads/${up.uploadId}/complete`);
    expect(r.status).toBe(400);
  });

  it("completion is idempotent and always returns the same version number", async () => {
    const payload = makePayload(44, CHUNK + 5);
    const up = await client.createUpload("img-E", payload.length);
    await client.putChunk(up.uploadId, 0, payload.subarray(0, CHUNK));
    await client.putChunk(up.uploadId, 1, payload.subarray(CHUNK));
    const v1 = await client.complete(up.uploadId);
    const v2 = await client.complete(up.uploadId); // response-lost retry
    const v3 = await client.complete(up.uploadId);
    expect(v2.version).toBe(v1.version);
    expect(v3.version).toBe(v1.version);
  });
});

describe("version reads and deletion", () => {
  it("publishes and reads multiple versions of one object", async () => {
    const p1 = makePayload(101, CHUNK);
    const p2 = makePayload(102, CHUNK);
    const a = await client.createUpload("obj-multi", p1.length);
    await client.putChunk(a.uploadId, 0, p1);
    const va = await client.complete(a.uploadId);
    const b = await client.createUpload("obj-multi", p2.length);
    await client.putChunk(b.uploadId, 0, p2);
    const vb = await client.complete(b.uploadId);
    expect(vb.version).not.toBe(va.version);
    expect(sha256Hex(await client.download("obj-multi", va.version))).toBe(sha256Hex(p1));
    expect(sha256Hex(await client.download("obj-multi", vb.version))).toBe(sha256Hex(p2));
  });

  it("deleted versions cannot be downloaded again but the record stays", async () => {
    const payload = makePayload(55, CHUNK);
    const up = await client.createUpload("img-del", payload.length);
    await client.putChunk(up.uploadId, 0, payload);
    const pub = await client.complete(up.uploadId);

    const held = await client.pausedDownload("img-del", pub.version, 1024);
    expect(held.first.length).toBe(1024);

    await client.delete("img-del", pub.version);
    const r = await client.request("GET", `/objects/img-del/versions/${pub.version}`);
    expect(r.status).toBe(404);

    // download already in progress still completes with identical bytes
    const full = await held.resume();
    expect(sha256Hex(full)).toBe(sha256Hex(payload));

    const versions = await client.list("img-del");
    expect(versions.some((v) => v.version === pub.version && v.deleted)).toBe(true);
  });

  it("delete is idempotent", async () => {
    const payload = makePayload(66, CHUNK);
    const up = await client.createUpload("img-del2", payload.length);
    await client.putChunk(up.uploadId, 0, payload);
    const pub = await client.complete(up.uploadId);
    await client.delete("img-del2", pub.version);
    const again = await client.delete("img-del2", pub.version);
    expect(again.deleted).toBe(true);
  });
});

describe("concurrent readers and writers", () => {
  it("serves many parallel uploads and downloads correctly", async () => {
    const objects = 12;
    const payloads = new Map<string, Buffer>();
    const versions = new Map<string, number>();

    await Promise.all(
      Array.from({ length: objects }, async (_, i) => {
        const id = `conc-${i}`;
        const payload = makePayload(700 + i, CHUNK * 3 + (i % 2 === 0 ? 31 : 0));
        payloads.set(id, payload);
        const up = await client.createUpload(id, payload.length);
        await Promise.all(
          Array.from({ length: up.totalChunks }, (__, c) =>
            client.putChunk(up.uploadId, c, Buffer.from(payload.subarray(c * CHUNK, Math.min((c + 1) * CHUNK, payload.length))))
          )
        );
        const pub = await client.complete(up.uploadId);
        versions.set(id, pub.version);
      })
    );

    await Promise.all(
      [...versions].map(async ([id, v]) => {
        const got = await client.download(id, v);
        expect(sha256Hex(got)).toBe(sha256Hex(payloads.get(id)!));
      })
    );
  });
});
