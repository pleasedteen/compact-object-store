import * as fs from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import * as fssync from "node:fs";
import path from "node:path";
import { maybeWriteExtendHold } from "./faults.js";
import { CHUNK_SIZE, CHUNKS_PER_SEGMENT, GC_CHUNKS_PER_SEGMENT } from "./types.js";

interface OpenSeg {
  id: number;
  path: string;
  handle: FileHandle;
  /** next free slot index */
  allocCursor: number;
  /** number of slots this segment can hold (16 for normal, 8 for GC-built) */
  capacity: number;
  /** true once the directory entry has been removed; bytes still count while held */
  unlinked: boolean;
  /** number of in-flight readers/writers keeping this file alive */
  holders: number;
  /** current file length in bytes */
  length: number;
}

/**
 * Owns every segment file descriptor. Segments are fixed-capacity (4 MiB);
 * chunk N of a segment lives at byte offset N*CHUNK_SIZE. A segment whose
 * directory entry has been removed stays fully readable until all holders
 * release it, and its bytes remain included in space accounting.
 */
export class SegmentManager {
  private segs = new Map<number, OpenSeg>();
  readonly dir: string;

  constructor(dir: string) {
    this.dir = dir;
  }

  segPath(id: number): string {
    return path.join(this.dir, `seg-${id}.dat`);
  }

  /** Open an existing segment (after restart). */
  async openExisting(id: number, capacity = CHUNKS_PER_SEGMENT): Promise<void> {
    const p = this.segPath(id);
    const handle = await fs.open(p, "r+");
    const st = await handle.stat();
    this.segs.set(id, {
      id,
      path: p,
      handle,
      allocCursor: Math.floor(st.size / CHUNK_SIZE),
      capacity,
      unlinked: false,
      holders: 0,
      length: st.size
    });
  }

  /** Create a fresh segment. It grows densely as slots are written. */
  async create(id: number, capacity = CHUNKS_PER_SEGMENT): Promise<OpenSeg> {
    const p = this.segPath(id);
    const handle = await fs.open(p, "w+");
    const seg: OpenSeg = {
      id,
      path: p,
      handle,
      allocCursor: 0,
      capacity,
      unlinked: false,
      holders: 0,
      length: 0
    };
    this.segs.set(id, seg);
    return seg;
  }

  async addNewSegment(id: number): Promise<OpenSeg> {
    return this.create(id);
  }

  /** Create a compacted (smaller) segment used as a GC destination. */
  async addGcSegment(id: number): Promise<OpenSeg> {
    return this.create(id, GC_CHUNKS_PER_SEGMENT);
  }

  get(id: number): OpenSeg {
    const s = this.segs.get(id);
    if (!s) throw new Error(`segment ${id} is not open`);
    return s;
  }

  has(id: number): boolean {
    return this.segs.has(id);
  }

  liveIds(): number[] {
    return [...this.segs.keys()].sort((a, b) => a - b);
  }

  /** Allocate a free slot from a linked, non-full segment. */
  allocate(): { seg: OpenSeg; slot: number } {
    let seg: OpenSeg | undefined;
    for (const s of this.segs.values()) {
      if (!s.unlinked && s.allocCursor < s.capacity) {
        seg = s;
        break;
      }
    }
    if (!seg) throw new Error("no writable segment: call addNewSegment first");
    const slot = seg.allocCursor++;
    return { seg, slot };
  }

  /** Record that GC wrote a slot, so normal allocation never reuses it. */
  markUsed(id: number, slot: number): void {
    const seg = this.get(id);
    seg.allocCursor = Math.max(seg.allocCursor, slot + 1);
  }

  acquire(id: number): OpenSeg {
    const seg = this.get(id);
    seg.holders++;
    return seg;
  }

  release(id: number): void {
    const seg = this.segs.get(id);
    if (!seg) return;
    seg.holders = Math.max(0, seg.holders - 1);
    if (seg.holders === 0 && seg.unlinked) {
      void this.closeAndForget(seg);
    }
  }

  /** Remove the directory entry; the file stays readable until holders drain. */
  async unlink(id: number): Promise<void> {
    const seg = this.get(id);
    if (seg.unlinked) return;
    seg.unlinked = true;
    await fs.unlink(seg.path).catch((err: NodeJS.ErrnoException) => {
      if (err.code !== "ENOENT") throw err;
    });
    if (seg.holders <= 0) {
      await this.closeAndForget(seg);
    }
  }

  private async closeAndForget(seg: OpenSeg): Promise<void> {
    this.segs.delete(seg.id);
    await seg.handle.close().catch(() => {});
  }

  /** Read one chunk's payload (used by GC copy). Acquires/releases its own hold. */
  async readAt(id: number, slot: number, len: number): Promise<Buffer> {
    const seg = this.acquire(id);
    try {
      return await this.readHeld(seg, slot, len);
    } finally {
      this.release(id);
    }
  }

  /** Read from a segment the caller already holds (e.g. an open download). */
  async readHeld(seg: OpenSeg, slot: number, len: number): Promise<Buffer> {
    const buf = Buffer.allocUnsafe(len);
    let off = 0;
    while (off < len) {
      const { bytesRead } = await seg.handle.read(buf, off, len - off, slot * CHUNK_SIZE + off);
      if (bytesRead === 0) throw new Error(`unexpected EOF in segment ${seg.id} slot ${slot}`);
      off += bytesRead;
    }
    return buf;
  }

  /**
   * Write one chunk with fsync so a confirmed ref is always backed by durable
   * bytes. Writes are serialised per segment by the store's write mutex.
   *
   * The fault gate (test only) parks after the bytes are written — at which
   * point the kernel already reports the extended file length via stat/fstat —
   * and before fsync, so /stats can be checked against the grown length.
   */
  async writeAt(id: number, slot: number, data: Buffer): Promise<void> {
    const seg = this.acquire(id);
    try {
      const offset = slot * CHUNK_SIZE;
      let off = 0;
      while (off < data.length) {
        const { bytesWritten } = await seg.handle.write(data, off, data.length - off, offset + off);
        if (bytesWritten <= 0) throw new Error("short write");
        off += bytesWritten;
      }
      seg.length = Math.max(seg.length, offset + data.length);
      await maybeWriteExtendHold();
      await seg.handle.sync();
    } finally {
      this.release(id);
    }
  }

  /**
   * Lock-free accounting snapshot taken from the real kernel inode metadata.
   * `fstat` on the open handle reports the true current length even when the
   * write that extended the file has not yet been fsynced, and keeps working
   * after the directory entry was unlinked while the handle stays open.
   * dev/ino identity lets the store reconcile each handle against the
   * directory scan (same inode => already counted as a directory file; no
   * matching directory inode => an unlinked-but-held segment).
   */
  snapshotHandles(): Array<{ id: number; bytes: number; dev: number; ino: number }> {
    const out: Array<{ id: number; bytes: number; dev: number; ino: number }> = [];
    for (const seg of this.segs.values()) {
      try {
        const st = fssync.fstatSync(seg.handle.fd);
        out.push({ id: seg.id, bytes: st.size, dev: st.dev, ino: st.ino });
      } catch {
        // The handle is mid-close during shutdown; it no longer occupies space.
      }
    }
    return out;
  }

  /** Reconcile after restart: remove segment files that the manifest no longer knows. */
  async removeUnknownFiles(knownIds: Set<number>): Promise<string[]> {
    const removed: string[] = [];
    const entries = await fs.readdir(this.dir).catch((err: NodeJS.ErrnoException) => {
      if (err.code === "ENOENT") return [] as string[];
      throw err;
    });
    for (const name of entries) {
      const m = /^seg-(\d+)\.dat$/.exec(name);
      if (!m) continue;
      const id = Number(m[1]);
      if (!knownIds.has(id)) {
        await fs.unlink(path.join(this.dir, name)).catch(() => {});
        removed.push(name);
      }
    }
    return removed;
  }

  async closeAll(): Promise<void> {
    for (const seg of [...this.segs.values()]) {
      await seg.handle.close().catch(() => {});
    }
    this.segs.clear();
  }
}

export function fsyncDir(dir: string): Promise<void> {
  return new Promise((resolve, reject) => {
    fssync.open(dir, "r", (err, fd) => {
      if (err) return reject(err);
      fssync.fsync(fd, (err2) => {
        fssync.close(fd, () => (err2 ? reject(err2) : resolve()));
      });
    });
  });
}
