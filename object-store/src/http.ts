import http from "node:http";
import { AddressInfo } from "node:net";
import { URL } from "node:url";
import { abortHold, faultInjectionEnabled, isHoldWaiting, maybeHold, resumeHold } from "./faults.js";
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
    const data = await readBody(req, 512 * 1024 + 4096);
    const result = await store.putChunk(m[1]!, Number(m[2]), data);
    sendJson(res, 200, result);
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

  // GET /__fault/hold/status?token=... -> { waiting } while a gate is parked
  const sm = /^\/__fault\/hold\/status$/.exec(p);
  if (sm && method === "GET" && faultInjectionEnabled()) {
    const token = url.searchParams.get("token") ?? "";
    sendJson(res, 200, { waiting: isHoldWaiting(token) });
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
