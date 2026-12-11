import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { startServer } from "../src/http";
import type { RunningServer } from "../src/http";
import { CHUNK, makePayload, sha256Hex, spawnServer, StoreClient } from "./helpers/client";

let server: RunningServer;
let client: StoreClient;
let dir: string;

beforeAll(async () => {
  dir = await mkdtemp(path.join(tmpdir(), "os-byte-"));
  server = await startServer(dir, 0);
  client = new StoreClient(`http://127.0.0.1:${server.port}`);
});

afterAll(async () => {
  await server.close();
  await rm(dir, { recursive: true, force: true });
});

describe("byte-position resumable writes", () => {
  it("accepts a range that starts inside a confirmed chunk, fills holes and overlaps a confirmed tail", async () => {
    const size = CHUNK * 4 + 17;
    const payload = makePayload(0xb17, size);
    const up = await client.createUpload("byte-bridge", size);

    // A legacy chunk client confirms the first full chunk and the short last
    // tail chunk before the byte-position request arrives.
    const chunk0 = payload.subarray(0, CHUNK);
    const chunkTail = payload.subarray(CHUNK * 4);
    expect((await client.putChunk(up.uploadId, 0, Buffer.from(chunk0))).status).toBe(200);
    expect((await client.putChunk(up.uploadId, 4, Buffer.from(chunkTail))).status).toBe(200);

    const start = CHUNK - 123; // inside confirmed chunk 0
    const end = CHUNK * 4 + 7; // seven bytes into confirmed short tail chunk
    const range = Buffer.from(payload.subarray(start, end));
    const put = await client.putByteRange(up.uploadId, start, range);
    expect(put.status, put.raw.toString()).toBe(200);
    expect(put.body.duplicated).toBe(false);
    expect(put.body.sha256).toBe(sha256Hex(range));
    expect(put.body.confirmedBytes).toBe(size);
    expect(put.body.confirmedRanges).toEqual([{ start: 0, end: size }]);

    const status = await client.byteStatus(up.uploadId);
    expect(status.confirmedBytes).toBe(size);
    expect(status.contiguousBytes).toBe(size);
    expect(status.confirmedRanges).toEqual([{ start: 0, end: size }]);

    // The same logical request is an idempotent retransmission.
    const retry = await client.putByteRange(up.uploadId, start, range);
    expect(retry.status).toBe(200);
    expect(retry.body.duplicated).toBe(true);

    const published = await client.complete(up.uploadId);
    expect(sha256Hex(await client.download("byte-bridge", published.version))).toBe(sha256Hex(payload));
  });

  it("rejects the whole request when only its final overlapping byte conflicts and keeps prior state", async () => {
    const size = CHUNK * 3 + 33;
    const payload = makePayload(0xc00f1, size);
    const up = await client.createUpload("byte-conflict", size);

    await client.putChunk(up.uploadId, 0, Buffer.from(payload.subarray(0, CHUNK)));
    await client.putChunk(
      up.uploadId,
      3,
      Buffer.from(payload.subarray(CHUNK * 3, size))
    );
    const before = await client.byteStatus(up.uploadId);
    expect(before.confirmedRanges).toEqual([
      { start: 0, end: CHUNK },
      { start: CHUNK * 3, end: size }
    ]);

    const start = CHUNK - 50;
    const end = CHUNK * 3 + 11;
    const bad = Buffer.from(payload.subarray(start, end));
    bad[bad.length - 1] ^= 0xff; // only the last byte differs, inside tail chunk 3

    const conflict = await client.putByteRange(up.uploadId, start, bad);
    expect(conflict.status).toBe(409);
    expect(conflict.raw.toString()).toContain("conflicts");

    const after = await client.byteStatus(up.uploadId);
    expect(after.confirmedBytes).toBe(before.confirmedBytes);
    expect(after.confirmedByteCount).toBe(before.confirmedByteCount);
    expect(after.confirmedRanges).toEqual(before.confirmedRanges);

    // The unmodified request now succeeds and bridges every gap.
    const good = Buffer.from(payload.subarray(start, end));
    const ok = await client.putByteRange(up.uploadId, start, good);
    expect(ok.status, ok.raw.toString()).toBe(200);
    expect(ok.body.confirmedBytes).toBe(size);

    const published = await client.complete(up.uploadId);
    expect(sha256Hex(await client.download("byte-conflict", published.version))).toBe(sha256Hex(payload));
  });

  it("supports query, root and Content-Range spellings and remains compatible with chunk completion", async () => {
    const payload = makePayload(0xa11a, CHUNK * 2);
    const up = await client.createUpload("byte-aliases", payload.length);

    const r1 = await client.putByteRange(up.uploadId, 0, Buffer.from(payload.subarray(0, 100)), "query");
    expect(r1.status, r1.raw.toString()).toBe(200);
    const r2 = await client.putByteRange(
      up.uploadId,
      100,
      Buffer.from(payload.subarray(100, 200)),
      "root"
    );
    expect(r2.status, r2.raw.toString()).toBe(200);
    const r3 = await client.putByteRange(
      up.uploadId,
      200,
      Buffer.from(payload.subarray(200, 300)),
      "content-range"
    );
    expect(r3.status, r3.raw.toString()).toBe(200);
    const r4 = await client.request(
      "PUT",
      `/uploads/${up.uploadId}/chunks/9?offset=300`,
      Buffer.from(payload.subarray(300, 400)),
      { "content-type": "application/octet-stream" }
    );
    expect(r4.status, r4.raw.toString()).toBe(200);

    // The legacy chunk for index 0 contains the same first 400 bytes plus the
    const c0 = await client.putChunk(up.uploadId, 0, Buffer.from(payload.subarray(0, CHUNK)));
    expect(c0.status, c0.raw.toString()).toBe(200);
    const c1 = await client.putChunk(up.uploadId, 1, Buffer.from(payload.subarray(CHUNK)));
    expect(c1.status, c1.raw.toString()).toBe(200);

    const published = await client.complete(up.uploadId);
    expect(sha256Hex(await client.download("byte-aliases", published.version))).toBe(sha256Hex(payload));
  });

  it("reports exact contiguous bytes after out-of-order byte ranges", async () => {
    const size = CHUNK * 2;
    const payload = makePayload(0x00de, size);
    const up = await client.createUpload("byte-order", size);

    // Tail-side range arrives first and leaves a middle gap plus a leading gap.
    const leadingEnd = CHUNK + 10;
    const farStart = CHUNK * 2 - 100;
    const tailEnd = size - 5;
    const first = await client.putByteRange(
      up.uploadId,
      farStart,
      Buffer.from(payload.subarray(farStart, tailEnd))
    );
    expect(first.status).toBe(200);
    let status = await client.byteStatus(up.uploadId);
    expect(status.confirmedBytes).toBe(0);
    expect(status.contiguousBytes).toBe(0);
    expect(status.confirmedRanges).toEqual([{ start: farStart, end: tailEnd }]);

    // Two writes extend the leading prefix exactly to leadingEnd.
    await client.putByteRange(up.uploadId, 0, Buffer.from(payload.subarray(0, 100)));
    const bridge = await client.putByteRange(
      up.uploadId,
      100,
      Buffer.from(payload.subarray(100, leadingEnd))
    );
    expect(bridge.status).toBe(200);
    status = await client.byteStatus(up.uploadId);
    expect(status.confirmedBytes).toBe(leadingEnd);
    expect(status.contiguousBytes).toBe(leadingEnd);
    expect(status.confirmedRanges).toEqual([
      { start: 0, end: leadingEnd },
      { start: farStart, end: tailEnd }
    ]);

    // Fill the middle gap, then the final five bytes close the object.
    const middle = await client.putByteRange(
      up.uploadId,
      leadingEnd,
      Buffer.from(payload.subarray(leadingEnd, farStart))
    );
    expect(middle.status).toBe(200);
    status = await client.byteStatus(up.uploadId);
    expect(status.confirmedBytes).toBe(tailEnd);

    const last = await client.putByteRange(
      up.uploadId,
      tailEnd,
      Buffer.from(payload.subarray(tailEnd, size))
    );
    expect(last.status).toBe(200);
    status = await client.byteStatus(up.uploadId);
    expect(status.confirmedBytes).toBe(size);

    const published = await client.complete(up.uploadId);
    expect(sha256Hex(await client.download("byte-order", published.version))).toBe(sha256Hex(payload));
  });

  it("survives SIGKILL with committed byte ranges and ignores an unfinished spool", async () => {
    const dir = await mkdtemp(path.join(tmpdir(), "os-byte-crash-"));
    try {
      let spawned = await spawnServer(dir);
      let crashClient = spawned.client;
      const payload = makePayload(0xb17c, CHUNK * 2 + 123);
      const up = await crashClient.createUpload("byte-crash", payload.length);

      const firstStart = 100;
      const firstEnd = CHUNK * 2;
      const committed = await crashClient.putByteRange(
        up.uploadId,
        firstStart,
        Buffer.from(payload.subarray(firstStart, firstEnd))
      );
      expect(committed.status).toBe(200);
      await spawned.stop("SIGKILL");

      spawned = await spawnServer(dir);
      crashClient = spawned.client;
      const recovered = await crashClient.byteStatus(up.uploadId);
      expect(recovered.confirmedRanges).toEqual([{ start: firstStart, end: firstEnd }]);
      expect(recovered.confirmedBytes).toBe(0);

      await crashClient.putByteRange(
        up.uploadId,
        0,
        Buffer.from(payload.subarray(0, firstStart))
      );
      await crashClient.putByteRange(
        up.uploadId,
        firstEnd,
        Buffer.from(payload.subarray(firstEnd, payload.length))
      );
      const published = await crashClient.complete(up.uploadId);
      expect(sha256Hex(await crashClient.download("byte-crash", published.version))).toBe(
        sha256Hex(payload)
      );
      await spawned.stop("SIGTERM");
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
});
