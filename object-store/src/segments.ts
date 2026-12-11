import * as fs from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import * as fssync from "node:fs";
import path from "node:path";
import { CHUNK_SIZE, CHUNKS_PER_SEGMENT, GC_CHUNKS_PER_SEGMENT, type SegmentKind } from "./types.js";

interface OpenSeg {
  id: number;
  path: string;
  handle: FileHandle;
  /** next free slot index (chunk segments only) */
  allocCursor: number;
  /** number of slots this segment can hold (10 for normal, 8 for GC-built) */
  capacity: number;
  /** chunk-packed fixed slots or one arbitrary-length blob extent */
  kind: SegmentKind;
  /** current append offset for blob segments */
  blobCursor: number;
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
  async openExisting(
    id: number,
    options: { capacity?: number; kind?: SegmentKind } = {}
  ): Promise<void> {
    const kind = options.kind ?? "chunk";
    const p = this.segPath(id);
    const handle = await fs.open(p, "r+");
    const st = await handle.stat();
    this.segs.set(id, {
      id,
      path: p,
      handle,
      allocCursor: kind === "chunk" ? Math.floor(st.size / CHUNK_SIZE) : 0,
      capacity: options.capacity ?? CHUNKS_PER_SEGMENT,
      kind,
      blobCursor: st.size,
      unlinked: false,
      holders: 0,
      length: st.size
    });
  }

  /** Create a fresh segment. Chunk segments grow densely as slots are written. */
  async create(
    id: number,
    capacity = CHUNKS_PER_SEGMENT,
    kind: SegmentKind = "chunk"
  ): Promise<OpenSeg> {
    const p = this.segPath(id);
    const handle = await fs.open(p, "w+");
    const seg: OpenSeg = {
      id,
      path: p,
      handle,
      allocCursor: 0,
      capacity,
      kind,
      blobCursor: 0,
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

  /** Create a segment that holds one arbitrary-length byte-range extent. */
  async addBlobSegment(id: number): Promise<OpenSeg> {
    return this.create(id, Number.MAX_SAFE_INTEGER, "blob");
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

  /** Allocate a free slot from a linked, non-full chunk segment. */
  allocate(): { seg: OpenSeg; slot: number } {
    let seg: OpenSeg | undefined;
    for (const s of this.segs.values()) {
      if (s.kind === "chunk" && !s.unlinked && s.allocCursor < s.capacity) {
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
    return this.readAtOffset(seg, slot * CHUNK_SIZE, len);
  }

  /** Read an arbitrary byte range from a blob-backed byte-range request. */
  async readByteAt(id: number, offset: number, len: number): Promise<Buffer> {
    const seg = this.acquire(id);
    try {
      return await this.readAtOffset(seg, offset, len);
    } finally {
      this.release(id);
    }
  }

  private async readAtOffset(seg: OpenSeg, offset: number, len: number): Promise<Buffer> {
    const buf = Buffer.allocUnsafe(len);
    let off = 0;
    while (off < len) {
      const { bytesRead } = await seg.handle.read(buf, off, len - off, offset + off);
      if (bytesRead === 0) throw new Error(`unexpected EOF in segment ${seg.id} at offset ${offset + off}`);
      off += bytesRead;
    }
    return buf;
  }

  /**
   * Write one chunk with fsync so a confirmed ref is always backed by durable
   * bytes. Writes are serialised per segment by the store's write mutex.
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
      await seg.handle.sync();
      seg.length = Math.max(seg.length, offset + data.length);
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
