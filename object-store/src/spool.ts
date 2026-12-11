import { createHash, randomUUID } from "node:crypto";
import type { IncomingMessage } from "node:http";
import { promises as fs } from "node:fs";
import path from "node:path";

export interface SpooledBody {
  path: string;
  size: number;
  sha: string;
}

export class BodyTooLargeError extends Error {
  status = 400;
  constructor(limit: number) {
    super(`request body exceeds ${limit} bytes`);
    this.name = "BodyTooLargeError";
  }
}

/**
 * Stream an HTTP request body to a durable temporary file instead of buffering
 * it in memory. Large byte-range uploads (tens of MiB, several concurrent)
 * must not multiply the server's RSS by the sum of request sizes.
 *
 * The returned file is fsynced before this resolves. The caller either renames
 * it into the segment store after validation or unlinks it on failure.
 */
export async function spoolRequestBody(
  req: IncomingMessage,
  dir: string,
  prefix: string,
  maxBytes: number
): Promise<SpooledBody> {
  await fs.mkdir(dir, { recursive: true });
  const file = path.join(dir, `${prefix}-${process.pid}-${Date.now()}-${randomUUID()}.tmp`);
  const handle = await fs.open(file, "w");
  const hash = createHash("sha256");
  let size = 0;
  let completed = false;

  try {
    for await (const chunk of req) {
      const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
      size += buffer.length;
      if (size > maxBytes) {
        req.destroy();
        throw new BodyTooLargeError(maxBytes);
      }
      hash.update(buffer);

      let offset = 0;
      while (offset < buffer.length) {
        const written = await handle.write(buffer, offset, buffer.length - offset);
        if (written.bytesWritten <= 0) throw new Error("short write while spooling request body");
        offset += written.bytesWritten;
      }
    }

    await handle.sync();
    completed = true;
    return { path: file, size, sha: hash.digest("hex") };
  } finally {
    await handle.close().catch(() => {});
    if (!completed) await fs.unlink(file).catch(() => {});
  }
}
