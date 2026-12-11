import * as fs from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import * as fssync from "node:fs";
import path from "node:path";
import { CHUNKS_PER_SEGMENT, GC_CHUNKS_PER_SEGMENT } from "./types.js";

export interface OpenSeg {
  id: number;
  path: string;
  handle: FileHandle;
  /** number of packed chunks currently in the segment */
  chunkCount: number;
  /** maximum number of chunks this segment may hold (10 normal, 8 GC) */
  maxChunks: number;
  /** bytes already packed densely; also the next write offset */
  usedBytes: number;
  /** true once the directory entry has been removed; bytes still count while held */
  unlinked: boolean;
  /** number of in-flight readers/writers keeping this file alive */
  holders: number;
  /** current file length in bytes */
  length: number;
}

/**
 * Owns every segment file descriptor. Chunks are packed **back-to-back by their
 * real payload length** at dense byte offsets (a 1..8 KiB tail does not waste a
 * full 256 KiB slot). A segment rolls after `maxChunks` chunks (10 for normal
 * write segments ≈ 2.5 MiB of full chunks; 8 for GC destinations = 2 MiB).
 * A segment whose directory entry has been removed stays fully readable until
 * all holders release it, and its bytes remain included in space accounting.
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

  /** Open an existing segment after restart. Dense layout makes st_size the packed end. */
  async openExisting(id: number, maxChunks = CHUNKS_PER_SEGMENT): Promise<void> {
    const p = this.segPath(id);
    const handle = await fs.open(p, "r+");
    const st = await handle.stat();
    this.segs.set(id, {
      id,
      path: p,
      handle,
      chunkCount: 0, // reconciled from manifest refs via adoptChunkCount
      maxChunks,
      usedBytes: st.size,
      unlinked: false,
      holders: 0,
      length: st.size
    });
  }

  /** Record how many manifest references point at a reopened segment. */
  adoptChunkCount(id: number, count: number): void {
    const s = this.segs.get(id);
    if (s) s.chunkCount = Math.max(s.chunkCount, count);
  }

  /** Create a fresh segment. It grows densely as chunks are packed. */
  async create(id: number, maxChunks = CHUNKS_PER_SEGMENT): Promise<OpenSeg> {
    const p = this.segPath(id);
    const handle = await fs.open(p, "w+");
    const seg: OpenSeg = {
      id,
      path: p,
      handle,
      chunkCount: 0,
      maxChunks,
      usedBytes: 0,
      unlinked: false,
      holders: 0,
      length: 0
    };
    this.segs.set(id, seg);
    return seg;
  }

  async addNewSegment(id: number): Promise<OpenSeg> {
    return this.create(id, CHUNKS_PER_SEGMENT);
  }

  /** Create a compacted (smaller chunk-count) segment used as a GC destination. */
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

  /** Whether any linked segment still has a free chunk slot. */
  hasAllocatable(): boolean {
    for (const s of this.segs.values()) {
      if (!s.unlinked && s.chunkCount < s.maxChunks) return true;
    }
    return false;
  }

  /**
   * Allocate dense space for one chunk in the first linked segment (creation
   * order) that still has a chunk slot. Returns the byte offset the payload is
   * written at and advances the packing cursor.
   */
  allocate(len: number): { seg: OpenSeg; off: number } {
    let seg: OpenSeg | undefined;
    for (const s of this.segs.values()) {
      if (!s.unlinked && s.chunkCount < s.maxChunks) {
        seg = s;
        break;
      }
    }
    if (!seg) throw new Error("no writable segment: call addNewSegment first");
    const off = seg.usedBytes;
    seg.usedBytes += len;
    seg.chunkCount++;
    return { seg, off };
  }

  /** Allocate in a specific segment (used by GC's own destination cursor). */
  allocateIn(id: number, len: number): { seg: OpenSeg; off: number } {
    const seg = this.get(id);
    if (seg.unlinked || seg.chunkCount >= seg.maxChunks) {
      throw new Error(`segment ${id} has no GC slot`);
    }
    const off = seg.usedBytes;
    seg.usedBytes += len;
    seg.chunkCount++;
    return { seg, off };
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
  async readAt(id: number, off: number, len: number): Promise<Buffer> {
    const seg = this.acquire(id);
    try {
      return await this.readHeld(seg, off, len);
    } finally {
      this.release(id);
    }
  }

  /** Read from a segment the caller already holds (e.g. an open download). */
  async readHeld(seg: OpenSeg, off: number, len: number): Promise<Buffer> {
    const buf = Buffer.allocUnsafe(len);
    let readOff = 0;
    while (readOff < len) {
      const { bytesRead } = await seg.handle.read(buf, readOff, len - readOff, off + readOff);
      if (bytesRead === 0) throw new Error(`unexpected EOF in segment ${seg.id} at offset ${off}`);
      readOff += bytesRead;
    }
    return buf;
  }

  /**
   * Write one chunk at its dense offset with fsync so a confirmed ref is always
   * backed by durable bytes. Writes are serialised by the store's write mutex.
   */
  async writeAt(id: number, off: number, data: Buffer): Promise<void> {
    const seg = this.acquire(id);
    try {
      let writeOff = 0;
      while (writeOff < data.length) {
        const { bytesWritten } = await seg.handle.write(data, writeOff, data.length - writeOff, off + writeOff);
        if (bytesWritten <= 0) throw new Error("short write");
        writeOff += bytesWritten;
      }
      await seg.handle.sync();
      seg.length = Math.max(seg.length, off + data.length);
    } finally {
      this.release(id);
    }
  }

  /** Space accounting: linked files at their real length, held-unlinked at full size. */
  spaceUsage(): { linked: Array<{ id: number; bytes: number }>; heldUnlinked: Array<{ id: number; bytes: number }> } {
    const linked: Array<{ id: number; bytes: number }> = [];
    const heldUnlinked: Array<{ id: number; bytes: number }> = [];
    for (const seg of this.segs.values()) {
      if (seg.unlinked) heldUnlinked.push({ id: seg.id, bytes: seg.length });
      else linked.push({ id: seg.id, bytes: seg.length });
    }
    linked.sort((a, b) => a.id - b.id);
    heldUnlinked.sort((a, b) => a.id - b.id);
    return { linked, heldUnlinked };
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
