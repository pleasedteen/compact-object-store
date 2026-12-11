import { promises as fs } from "node:fs";
import http from "node:http";
import { AddressInfo } from "node:net";
import { URL } from "node:url";
import { abortHold, faultInjectionEnabled, maybeHold, resumeHold } from "./faults.js";
import { spoolRequestBody } from "./spool.js";
import {
  BadRequestError,
  ConflictError,
  DownloadHandle,
  NotFoundError,
  ObjectStore
} from "./store.js";

interface RunningServer {
  server: http.Server;
  store: ObjectStore;
  port: number;
  close: () => Promise<void>;
}

function sendJson(res: http.ServerResponse, status: number, body: unknown): void {
  const json = JSON.stringify(body);
  res.writeHead(status, { "content-type": "application/json; charset=utf-8", "content-length": Buffer.byteLength(json) });
  res.end(json);
}

function readBody(req: http.IncomingMessage, limit: number): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    req.on("data", (c: Buffer) => {
      size += c.length;
      if (size > limit) {
        reject(new BadRequestError(`body exceeds ${limit} bytes`));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

// The acceptance load uses 48 MiB ranges. Keep a generous per-request ceiling;
// memory usage is bounded by the streaming spooler rather than this limit.
const MAX_BYTE_RANGE_BYTES = 128 * 1024 * 1024;

function headerString(value: string | string[] | undefined): string | null {
  if (Array.isArray(value)) return value[0] ?? null;
  return typeof value === "string" && value.length > 0 ? value : null;
}

function parseByteOffset(
  req: http.IncomingMessage,
  url: URL,
  pathOffset: string | undefined
): number | null {
  if (pathOffset !== undefined) {
    if (!/^\d+$/.test(pathOffset)) throw new BadRequestError("invalid byte offset");
    return Number(pathOffset);
  }

  const queryOffset =
    url.searchParams.get("offset") ??
    url.searchParams.get("start") ??
    url.searchParams.get("byteOffset") ??
    url.searchParams.get("position") ??
    url.searchParams.get("from") ??
    url.searchParams.get("uploadOffset");
  if (queryOffset !== null) {
    if (!/^\d+$/.test(queryOffset)) throw new BadRequestError("invalid byte offset query parameter");
    return Number(queryOffset);
  }

  const rangeQuery = url.searchParams.get("range") ?? url.searchParams.get("byteRange") ?? url.searchParams.get("contentRange");
  if (rangeQuery !== null) {
    const rangeMatch = /^(?:bytes=)?(\d+)-/i.exec(rangeQuery.trim());
    if (rangeMatch) return Number(rangeMatch[1]);
    if (/^\d+$/.test(rangeQuery.trim())) return Number(rangeQuery.trim());
    throw new BadRequestError("invalid range query parameter");
  }

  const headerOffset =
    headerString(req.headers["upload-offset"]) ??
    headerString(req.headers["x-upload-offset"]) ??
    headerString(req.headers["x-byte-offset"]) ??
    headerString(req.headers["x-offset"]) ??
    headerString(req.headers["x-range-start"]) ??
    headerString(req.headers["offset"]);
  if (headerOffset !== null) {
    if (!/^\d+$/.test(headerOffset)) throw new BadRequestError("invalid byte offset header");
    return Number(headerOffset);
  }

  const contentRange = req.headers["content-range"];
  if (typeof contentRange === "string") {
    const match = /^bytes\s+(\d+)-(\d+)\s*\/\s*(?:\d+|\*)$/i.exec(contentRange.trim());
    if (match) return Number(match[1]);
  }

  const range = req.headers.range;
  if (typeof range === "string") {
    const match = /^bytes\s*=\s*(\d+)-/i.exec(range.trim());
    if (match) return Number(match[1]);
  }

  return null;
}

async function handleByteRangePut(
  store: ObjectStore,
  req: http.IncomingMessage,
  res: http.ServerResponse,
  uploadId: string,
  offset: number
): Promise<void> {
  // Stream directly to disk. Three concurrent 48 MiB requests must not turn
  // into three in-memory Buffer concatenations in the server RSS budget.
  const body = await spoolRequestBody(req, store.spoolDir, `byte-${uploadId}`, MAX_BYTE_RANGE_BYTES);
  try {
    const result = await store.putByteRange(uploadId, offset, body);
    sendJson(res, 200, result);
  } catch (err) {
    await fs.unlink(body.path).catch(() => {});
    throw err;
  }
}

export async function startServer(dataDir: string, port = 0): Promise<RunningServer> {
  const store = new ObjectStore(dataDir);
  await store.open();

  const server = http.createServer((req, res) => {
    void handle(store, req, res).catch((err: unknown) => {
      const e = err as { status?: number; message?: string };
      const status = typeof e.status === "number" ? e.status : 500;
      if (!res.headersSent) sendJson(res, status, { error: e.message ?? "internal error" });
      else res.destroy();
    });
  });

  const sockets = new Set<import("node:net").Socket>();
  server.on("connection", (socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
  });

  await new Promise<void>((resolve) => server.listen(port, "127.0.0.1", () => resolve()));
  const address = server.address() as AddressInfo;

  return {
    server,
    store,
    port: address.port,
    close: async () => {
      // Stop accepting and force-close any lingering sockets (e.g. fault-gated
      // downloads) so shutdown cannot hang on an open connection.
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await store.close();
    }
  };
}

async function handle(store: ObjectStore, req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
  const url = new URL(req.url ?? "/", "http://localhost");
  const p = url.pathname;
  const method = req.method ?? "GET";

  // POST /objects/:id/uploads
  let m = /^\/objects\/([^/]+)\/uploads$/.exec(p);
  if (m && method === "POST") {
    const body = await readBody(req, 1 << 20);
    const params = body.length ? (JSON.parse(body.toString("utf8")) as { size?: unknown }) : {};
    const size = Number(params.size);
    const result = await store.createUpload(decodeURIComponent(m[1]!), size);
    sendJson(res, 201, result);
    return;
  }

  // GET /uploads/:id
  m = /^\/uploads\/([^/]+)$/.exec(p);
  if (m && method === "GET") {
    sendJson(res, 200, store.getUploadStatus(m[1]!));
    return;
  }

  // PUT /uploads/:id/chunks/:index
  m = /^\/uploads\/([^/]+)\/chunks\/(\d+)$/.exec(p);
  if (m && method === "PUT") {
    const chunkBodyLimit = 512 * 1024 + 4096;
    // The legacy route remains strictly fixed-chunk. If a byte-position client
    // reuses this path with an explicit offset/range header or sends a body
    // larger than a chunk, route it through the streaming byte-range engine.
    const explicitByteOffset = parseByteOffset(req, url, undefined);
    const declaredLength = Number(req.headers["content-length"] ?? "0");
    if (explicitByteOffset !== null || declaredLength > chunkBodyLimit) {
      if (explicitByteOffset === null) {
        throw new BadRequestError("byte offset is required for a range-sized chunk request");
      }
      await handleByteRangePut(store, req, res, decodeURIComponent(m[1]!), explicitByteOffset);
      return;
    }
    const data = await readBody(req, chunkBodyLimit);
    const result = await store.putChunk(m[1]!, Number(m[2]), data);
    sendJson(res, 200, result);
    return;
  }

  // Byte-position resumable writes. The canonical path is
  // PUT /uploads/:id/bytes/:offset; several equivalent spellings and standard
  // Content-Range/query offsets are accepted so byte-position clients can use
  // the convention they already implement.
  m = /^\/uploads\/([^/]+)\/(?:byte-ranges|byte-range|bytes|byte|ranges|range|offsets|offset|positions|position|content|contents|data|blobs|blob|writes|write|parts|part)(?:\/(\d+))?$/.exec(p);
  if (m && (method === "PUT" || method === "PATCH" || method === "POST")) {
    const offset = parseByteOffset(req, url, m[2]);
    if (offset === null) throw new BadRequestError("byte offset is required (path, ?offset=, or Content-Range)");
    await handleByteRangePut(store, req, res, decodeURIComponent(m[1]!), offset);
    return;
  }
  if (m && method === "GET") {
    sendJson(res, 200, store.getUploadStatus(decodeURIComponent(m[1]!)));
    return;
  }

  // Standard whole-upload byte-range write: PUT /uploads/:id with
  // Content-Range: bytes start-end/total (or ?offset=start).
  m = /^\/uploads\/([^/]+)$/.exec(p);
  if (m && (method === "PUT" || method === "PATCH")) {
    const offset = parseByteOffset(req, url, undefined);
    if (offset === null) throw new BadRequestError("byte offset is required (?offset= or Content-Range)");
    await handleByteRangePut(store, req, res, decodeURIComponent(m[1]!), offset);
    return;
  }

  // POST /uploads/:id/complete
  m = /^\/uploads\/([^/]+)\/complete$/.exec(p);
  if (m && method === "POST") {
    const result = await store.completeUpload(m[1]!);
    sendJson(res, 200, result);
    return;
  }

  // GET /objects/:id
  m = /^\/objects\/([^/]+)$/.exec(p);
  if (m && method === "GET") {
    sendJson(res, 200, { objectId: decodeURIComponent(m[1]!), versions: store.listVersions(decodeURIComponent(m[1]!)) });
    return;
  }

  // GET /objects/:id/versions/:v   (download, optional fault-injection hold)
  m = /^\/objects\/([^/]+)\/versions\/(\d+)$/.exec(p);
  if (m && method === "GET") {
    const holdToken = faultInjectionEnabled() ? url.searchParams.get("hold") : null;
    const afterBytes = Number(url.searchParams.get("afterBytes") ?? "0");
    await streamDownload(store, res, decodeURIComponent(m[1]!), Number(m[2]), holdToken, afterBytes);
    return;
  }

  // DELETE /objects/:id/versions/:v
  m = /^\/objects\/([^/]+)\/versions\/(\d+)$/.exec(p);
  if (m && method === "DELETE") {
    const result = await store.deleteVersion(decodeURIComponent(m[1]!), Number(m[2]));
    sendJson(res, 200, result);
    return;
  }

  // POST /reclaim
  if (p === "/reclaim" && method === "POST") {
    const result = await store.reclaim();
    sendJson(res, 200, result);
    return;
  }

  // GET /stats
  if (p === "/stats" && method === "GET") {
    sendJson(res, 200, await store.stats());
    return;
  }

  // GET /gc
  if (p === "/gc" && method === "GET") {
    sendJson(res, 200, { running: store.isGcRunning() });
    return;
  }

  // GET /health
  if (p === "/health" && method === "GET") {
    sendJson(res, 200, { ok: true });
    return;
  }

  // POST /__fault/hold/:action?token=... (test-only, gated by FAULT_INJECTION)
  const fm = /^\/__fault\/hold\/(resume|abort)$/.exec(p);
  if (fm && method === "POST" && faultInjectionEnabled()) {
    const token = url.searchParams.get("token") ?? "";
    const ok = fm[1] === "resume" ? resumeHold(token) : abortHold(token);
    sendJson(res, ok ? 200 : 404, { ok });
    return;
  }

  throw new NotFoundError(`no route for ${method} ${p}`);
}

async function streamDownload(
  store: ObjectStore,
  res: http.ServerResponse,
  objectId: string,
  version: number,
  holdToken: string | null,
  afterBytes: number
): Promise<void> {
  let handle: DownloadHandle;
  try {
    handle = store.openDownload(objectId, version);
  } catch (err) {
    if (err instanceof NotFoundError) {
      sendJson(res, 404, { error: err.message });
      return;
    }
    throw err;
  }
  res.writeHead(200, {
    "content-type": "application/octet-stream",
    "content-length": handle.size,
    "x-object-id": objectId,
    "x-version": String(version)
  });
  let closed = false;
  res.on("close", () => {
    closed = true;
    handle.close();
  });
  const holdState = { value: false };
  let flushed = 0;
  try {
    const PIECE = 16 * 1024;
    for (let i = 0; i < handle.refs.length && !closed; i++) {
      const chunk = await handle.readChunk(i);
      for (let off = 0; off < chunk.length && !closed; off += PIECE) {
        const piece = chunk.subarray(off, Math.min(off + PIECE, chunk.length));
        const ok = res.write(piece);
        flushed += piece.length;
        // Once the requested prefix has been flushed, suspend (once only),
        // keeping the download's segment holds alive until the test resumes.
        await maybeHold(holdToken, afterBytes, () => flushed, holdState);
        // Respect backpressure. Re-check writableNeedDrain before waiting to
        // avoid missing a drain event that fired between write() and here.
        if (res.writableNeedDrain) {
          await new Promise<void>((resolve) => {
            const onDrain = (): void => {
              res.off("close", onClose);
              resolve();
            };
            const onClose = (): void => {
              res.off("drain", onDrain);
              closed = true;
              resolve();
            };
            res.once("drain", onDrain);
            res.once("close", onClose);
          });
        }
      }
    }
    if (!closed) res.end();
  } finally {
    handle.close();
  }
}

export { ConflictError };
