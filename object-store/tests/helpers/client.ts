import { spawn, type ChildProcess } from "node:child_process";
import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import * as path from "node:path";
import http from "node:http";

export const CHUNK = 256 * 1024;
export const VERSION_SIZE = 512 * 1024; // 512 KiB
export const VERSION_COUNT = 128;
export const DELETE_COUNT = 96;

export interface JsonResponse<T> {
  status: number;
  body: T;
}

export class StoreClient {
  constructor(public readonly base: string) {}

  private request<T>(method: string, urlPath: string, body?: Buffer | string, headers: Record<string, string> = {}): Promise<{ status: number; body: T; raw: Buffer }> {
    return new Promise((resolve, reject) => {
      const payload = body === undefined ? undefined : Buffer.isBuffer(body) ? body : Buffer.from(body);
      const req = http.request(
        this.base + urlPath,
        {
          method,
          headers: payload ? { ...headers, "content-length": String(payload.length) } : headers
        },
        (res) => {
          const chunks: Buffer[] = [];
          res.on("data", (c: Buffer) => chunks.push(c));
          res.on("end", () => {
            const raw = Buffer.concat(chunks);
            const ct = res.headers["content-type"] ?? "";
            resolve({
              status: res.statusCode ?? 0,
              body: ct.includes("json") ? (JSON.parse(raw.toString("utf8") || "{}") as T) : (raw as unknown as T),
              raw
            });
          });
        }
      );
      req.on("error", reject);
      if (payload) req.write(payload);
      req.end();
    });
  }

  async createUpload(objectId: string, size: number) {
    const r = await this.request<{ uploadId: string; version: number; totalChunks: number }>(
      "POST",
      `/objects/${encodeURIComponent(objectId)}/uploads`,
      JSON.stringify({ size }),
      { "content-type": "application/json" }
    );
    if (r.status !== 201) throw new Error(`createUpload failed ${r.status}: ${r.raw.toString()}`);
    return r.body;
  }

  async status(uploadId: string) {
    const r = await this.request<{
      uploadId: string;
      version: number;
      totalChunks: number;
      contiguousChunks: number;
      confirmedBytes: number;
      confirmedIndices: number[];
      complete: boolean;
    }>("GET", `/uploads/${uploadId}`);
    if (r.status !== 200) throw new Error(`status failed ${r.status}: ${r.raw.toString()}`);
    return r.body;
  }

  async putChunk(uploadId: string, index: number, data: Buffer) {
    const r = await this.request<{ index: number; sha: string; duplicated: boolean }>(
      "PUT",
      `/uploads/${uploadId}/chunks/${index}`,
      data,
      { "content-type": "application/octet-stream" }
    );
    return r;
  }

  /**
   * Put an arbitrary byte-position range. `style` exercises the supported route
   * conventions: canonical path offset, query offset, root PUT with query, or
   * standard Content-Range.
   */
  async putByteRange(
    uploadId: string,
    offset: number,
    data: Buffer,
    style: "path" | "query" | "root" | "content-range" = "path"
  ) {
    let urlPath = `/uploads/${uploadId}/bytes/${offset}`;
    const headers: Record<string, string> = { "content-type": "application/octet-stream" };
    if (style === "query") {
      urlPath = `/uploads/${uploadId}/bytes?offset=${offset}`;
    } else if (style === "root") {
      urlPath = `/uploads/${uploadId}?offset=${offset}`;
    } else if (style === "content-range") {
      urlPath = `/uploads/${uploadId}/bytes`;
      headers["content-range"] = `bytes ${offset}-${offset + data.length - 1}/*`;
    }
    return this.request<{
      offset: number;
      start: number;
      end: number;
      length: number;
      sha256: string;
      duplicated: boolean;
      confirmedBytes: number;
      confirmedRanges: Array<{ start: number; end: number }>;
    }>("PUT", urlPath, data, headers);
  }

  async byteStatus(uploadId: string) {
    const r = await this.request<{
      uploadId: string;
      size: number;
      confirmedBytes: number;
      contiguousBytes: number;
      confirmedRanges: Array<{ start: number; end: number }>;
      confirmedByteRanges: Array<{ start: number; end: number }>;
      confirmedByteCount: number;
      complete: boolean;
    }>("GET", `/uploads/${uploadId}/bytes`);
    if (r.status !== 200) throw new Error(`byte status failed ${r.status}: ${r.raw.toString()}`);
    return r.body;
  }

  async complete(uploadId: string) {
    const r = await this.request<{ objectId: string; version: number; size: number }>(
      "POST",
      `/uploads/${uploadId}/complete`
    );
    if (r.status !== 200) throw new Error(`complete failed ${r.status}: ${r.raw.toString()}`);
    return r.body;
  }

  async delete(objectId: string, version: number) {
    const r = await this.request<{ deleted: boolean }>(
      "DELETE",
      `/objects/${encodeURIComponent(objectId)}/versions/${version}`
    );
    if (r.status !== 200) throw new Error(`delete failed ${r.status}: ${r.raw.toString()}`);
    return r.body;
  }

  async reclaim() {
    const r = await this.request<{ movedChunks: number; unlinkedSegments: number[] }>("POST", "/reclaim");
    if (r.status !== 200) throw new Error(`reclaim failed ${r.status}: ${r.raw.toString()}`);
    return r.body;
  }

  async stats() {
    const r = await this.request<{
      fileCount: number;
      totalBytes: number;
      segmentBytes: number;
      manifestBytes: number;
      heldUnlinkedFiles: number;
    }>("GET", "/stats");
    if (r.status !== 200) throw new Error(`stats failed ${r.status}`);
    return r.body;
  }

  async gcStatus() {
    const r = await this.request<{ running: boolean }>("GET", "/gc");
    if (r.status !== 200) throw new Error(`gc status failed ${r.status}`);
    return r.body;
  }

  async list(objectId: string) {
    const r = await this.request<{ versions: Array<{ version: number; deleted: boolean; size: number }> }>(
      "GET",
      `/objects/${encodeURIComponent(objectId)}`
    );
    if (r.status !== 200) throw new Error(`list failed ${r.status}`);
    return r.body.versions;
  }

  /** Full download into a buffer. */
  async download(objectId: string, version: number): Promise<Buffer> {
    const r = await this.request<Buffer>("GET", `/objects/${encodeURIComponent(objectId)}/versions/${version}`);
    if (r.status !== 200) throw new Error(`download failed ${r.status}: ${r.raw.toString().slice(0, 200)}`);
    return r.raw;
  }

  /**
   * Start a download and suspend it server-side via the local fault fixture
   * (requires FAULT_INJECTION=1 on the server). The server blocks inside the
   * download loop after sending `readBytes`, keeping the download's segment
   * holds alive until resume()/abort() is called.
   */
  pausedDownload(objectId: string, version: number, readBytes: number) {
    const token = `hold-${Math.random().toString(36).slice(2)}-${Date.now()}`;
    const firstParts: Buffer[] = [];
    const overflowParts: Buffer[] = [];
    let got = 0;
    let readyResolved = false;
    let incoming: http.IncomingMessage | undefined;
    let resolveReady: (c: { first: Buffer; resume: () => Promise<Buffer>; abort: () => Promise<void> }) => void;
    let rejectReady: (e: Error) => void;
    const ready = new Promise<{ first: Buffer; resume: () => Promise<Buffer>; abort: () => Promise<void> }>((res, rej) => {
      resolveReady = res;
      rejectReady = rej;
    });

    const gate = (action: string): Promise<void> =>
      new Promise((resolve, reject) => {
        const r = http.request(
          this.base + `/__fault/hold/${action}?token=${encodeURIComponent(token)}`,
          { method: "POST" },
          (resp) => {
            resp.resume();
            if ((resp.statusCode ?? 500) >= 300) reject(new Error(`fault ${action} failed ${resp.statusCode}`));
            else resolve();
          }
        );
        r.on("error", reject);
        r.end();
      });

    const onData = (c: Buffer): void => {
      if (readyResolved) return;
      const remaining = readBytes - got;
      if (remaining > 0) {
        if (c.length <= remaining) {
          firstParts.push(c);
          got += c.length;
        } else {
          firstParts.push(c.subarray(0, remaining));
          got = readBytes;
          // bytes beyond the prefix arrived in the same chunk; keep them
          overflowParts.push(c.subarray(remaining));
        }
      } else {
        overflowParts.push(c);
      }
      if (got >= readBytes && incoming) {
        readyResolved = true;
        incoming.off("data", onData);
        incoming.pause();
        resolveReady({
          first: Buffer.concat(firstParts),
          resume: () =>
            new Promise<Buffer>((res2, rej2) => {
              const stream = incoming!;
              stream.removeAllListeners("data");
              stream.on("data", (d: Buffer) => overflowParts.push(d));
              stream.on("end", () => res2(Buffer.concat([...firstParts, ...overflowParts])));
              stream.on("error", rej2);
              // Drain locally first, then release the server-side gate, so the
              // server's subsequent writes never stall on backpressure.
              stream.resume();
              gate("resume").catch(rej2);
            }),
          abort: async () => {
            await gate("abort").catch(() => undefined);
            req.destroy();
          }
        });
      }
    };

    const req = http.get(
      this.base +
        `/objects/${encodeURIComponent(objectId)}/versions/${version}?hold=${encodeURIComponent(token)}&afterBytes=${readBytes}`,
      (res) => {
        incoming = res;
        if (res.statusCode !== 200) {
          res.resume();
          rejectReady(new Error(`paused download status ${res.statusCode}`));
          return;
        }
        res.on("error", rejectReady);
        res.on("data", onData);
      }
    );
    req.on("error", rejectReady);
    return ready;
  }
}

/** Deterministic, high-entropy, incompressible payload built from sha256 blocks. */
export function makePayload(seed: number, size: number): Buffer {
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

export function sha256Hex(data: Buffer): string {
  return createHash("sha256").update(data).digest("hex");
}

/** Recursively count regular files and sum their st_size (the acceptance metric). */
export async function dirFileUsage(dir: string): Promise<{ count: number; bytes: number; files: string[] }> {
  let count = 0;
  let bytes = 0;
  const files: string[] = [];
  const walk = async (d: string): Promise<void> => {
    const names = await fs.readdir(d);
    for (const name of names) {
      const full = path.join(d, name);
      const st = await fs.stat(full);
      if (st.isDirectory()) await walk(full);
      else {
        count++;
        bytes += st.size;
        files.push(path.relative(dir, full));
      }
    }
  };
  await walk(dir).catch((err: NodeJS.ErrnoException) => {
    if (err.code !== "ENOENT") throw err;
  });
  return { count, bytes, files };
}

export interface SpawnedServer {
  process: ChildProcess;
  port: number;
  client: StoreClient;
  stop: (signal: NodeJS.Signals) => Promise<void>;
  dataDir: string;
}

/**
 * Launch the compiled server as a real OS process so SIGKILL simulates a
 * hard crash (no graceful shutdown, no in-memory state survives).
 */
export function spawnServer(dataDir: string, env: Record<string, string> = {}): Promise<SpawnedServer> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path.resolve("dist/server.js")], {
      env: {
        ...process.env,
        OBJECT_STORE_DIR: dataDir,
        PORT: "0",
        FAULT_INJECTION: "1",
        ...env
      },
      stdio: ["ignore", "pipe", "pipe"]
    });
    let output = "";
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error("server startup timed out: " + output));
    }, 15000);
    child.stdout!.on("data", (d: Buffer) => {
      output += d.toString();
      const m = /listening on http:\/\/127\.0\.0\.1:(\d+)/.exec(output);
      if (m) {
        clearTimeout(timer);
        const port = Number(m[1]);
        resolve({
          process: child,
          port,
          client: new StoreClient(`http://127.0.0.1:${port}`),
          dataDir,
          stop: (signal) =>
            new Promise<void>((res2) => {
              child.once("exit", () => res2());
              child.kill(signal);
            })
        });
      }
    });
    child.stderr!.on("data", (d: Buffer) => {
      output += d.toString();
    });
    child.on("exit", (code, sig) => {
      clearTimeout(timer);
      reject(new Error(`server exited early code=${code} sig=${sig}: ${output}`));
    });
  });
}

/** Upload an object's full payload, returning published version metadata. */
export async function uploadFull(client: StoreClient, objectId: string, payload: Buffer) {
  const up = await client.createUpload(objectId, payload.length);
  const total = up.totalChunks;
  for (let i = 0; i < total; i++) {
    const start = i * CHUNK;
    const part = payload.subarray(start, Math.min(start + CHUNK, payload.length));
    const r = await client.putChunk(up.uploadId, i, Buffer.from(part));
    if (r.status !== 200) throw new Error(`putChunk ${i} failed ${r.status}: ${r.raw.toString()}`);
  }
  const pub = await client.complete(up.uploadId);
  return { ...up, ...pub };
}
