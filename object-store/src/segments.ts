import * as fs from "node:fs/promises";
import type { FileHandle } from "node:fs/promises";
import * as fssync from "node:fs";
import path from "node:path";
import { SEGMENT_MAX_BYTES, type SegmentKind } from "./types.js";

interface OpenSeg {
  id: number;
  path: string;
  handle: FileHandle;
  /** normal write pool or GC compact destination pool */
  kind: SegmentKind;
  /** maximum dense payload bytes the segment may hold */
  maxBytes: number;
  /** next dense byte offset; equals the current file length for appended data */
  used: number;
  /** true once the directory entry has been removed; bytes still count while held */
  unlinked: boolean;
  /** number of in-flight readers/writers keeping this file alive */
  holders: number;
  /** current logical file length in bytes (accounting metric) */
  length: number;
}

export interface SegmentCreateOptions {
  maxBytes?: number;
  kind?: SegmentKind;
}

/**
 * Owns every segment file descriptor. Segments are dense byte-packed files:
 * chunk records are appended back-to-back at real lengths, so variable-length
 * tails do not waste space. Reads/writes address an explicit byte offset.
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

  /** Open an existing segment (after restart); its size is the dense cursor. */
  async openExisting(id: number, opts: SegmentCreateOptions = {}): Promise<void> {
    const p = this.segPath(id);
    const handle = await fs.open(p, "r+");
    const st = await handle.stat();
    this.segs.set(id, {
      id,
      path: p,
      handle,
      kind: opts.kind ?? "normal",
      maxBytes: opts.maxBytes ?? SEGMENT_MAX_BYTES,
      used: st.size,
      length: st.size,
      unlinked: false,
      holders: 0
    });
  }

  /** Create a fresh dense segment. It grows as records are appended. */
  async create(id: number, opts: SegmentCreateOptions = {}): Promise<OpenSeg> {
    const p = this.segPath(id);
    const handle = await fs.open(p, "w+");
    const seg: OpenSeg = {
      id,
      path: p,
      handle,
      kind: opts.kind ?? "normal",
      maxBytes: opts.maxBytes ?? SEGMENT_MAX_BYTES,
      used: 0,
      length: 0,
      unlinked: false,
      holders: 0
    };
    this.segs.set(id, seg);
    return seg;
  }

  async addNewSegment(id: number): Promise<OpenSeg> {
    return this.create(id, { kind: "normal" });
  }

  /** Create a compacted segment used as a GC destination (separate pool). */
  async addGcSegment(id: number): Promise<OpenSeg> {
    return this.create(id, { kind: "gc" });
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

  /** Whether a segment of the given pool can accept `len` dense bytes. */
  hasRoom(len: number, kind: SegmentKind): boolean {
    for (const s of this.segs.values()) {
      if (s.kind === kind && !s.unlinked && s.used + len <= s.maxBytes) return true;
    }
    return false;
  }

  /** Whether one of `ids` (a specific reclamation cycle's destinations) fits. */
  hasRoomIn(ids: number[], len: number): boolean {
    for (const id of ids) {
      const s = this.segs.get(id);
      if (s && !s.unlinked && s.used + len <= s.maxBytes) return true;
    }
    return false;
  }

  /**
   * Reserve dense space for one record in the first fitting segment of the
   * requested pool. The cursor advances immediately; the caller writes at the
   * returned offset under the store's serialising lock.
   */
  allocate(len: number, kind: SegmentKind): { seg: OpenSeg; offset: number } {
    for (const s of this.segs.values()) {
      if (s.kind === kind && !s.unlinked && s.used + len <= s.maxBytes) {
        const offset = s.used;
        s.used = offset + len;
        s.length = s.used;
        return { seg: s, offset };
      }
    }
    throw new Error(`no writable ${kind} segment with room for ${len} bytes`);
  }

  /**
   * Allocate inside one reclamation cycle's OWN destination segments only.
   * A fresh cycle always starts with an empty id list and creates new files,
   * so it can never append compacted copies into segments that still hold the
   * previous cycle's live data (which would duplicate bytes and leak space).
   * A resumed crash cycle passes its persisted destSegs, so it correctly
   * continues at the dense cursor of its partially written destinations.
   */
  allocateFrom(ids: number[], len: number): { seg: OpenSeg; offset: number } {
    for (const id of ids) {
      const s = this.segs.get(id);
      if (s && !s.unlinked && s.used + len <= s.maxBytes) {
        const offset = s.used;
        s.used = offset + len;
        s.length = s.used;
        return { seg: s, offset };
      }
    }
    throw new Error(`no room in cycle destination segments for ${len} bytes`);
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

  /** Delete a segment file without opening it (startup orphan cleanup). */
  async deleteFileIfExists(id: number): Promise<void> {
    await fs.unlink(this.segPath(id)).catch((err: NodeJS.ErrnoException) => {
      if (err.code !== "ENOENT") throw err;
    });
  }

  private async closeAndForget(seg: OpenSeg): Promise<void> {
    this.segs.delete(seg.id);
    await seg.handle.close().catch(() => {});
  }

  /** Read one record's payload (used by GC copy). Acquires/releases its own hold. */
  async readAt(id: number, offset: number, len: number): Promise<Buffer> {
    const seg = this.acquire(id);
    try {
      return await this.readHeld(seg, offset, len);
    } finally {
      this.release(id);
    }
  }

  /** Read from a segment the caller already holds (e.g. an open download). */
  async readHeld(seg: OpenSeg, offset: number, len: number): Promise<Buffer> {
    const buf = Buffer.allocUnsafe(len);
    let off = 0;
    while (off < len) {
      const { bytesRead } = await seg.handle.read(buf, off, len - off, offset + off);
      if (bytesRead === 0) throw new Error(`unexpected EOF in segment ${seg.id} at offset ${offset}`);
      off += bytesRead;
    }
    return buf;
  }

  /**
   * Write one record with fsync so a confirmed ref is always backed by durable
   * bytes. Writes are serialised per store write mutex.
   */
  async writeAt(id: number, offset: number, data: Buffer): Promise<void> {
    const seg = this.acquire(id);
    try {
      let off = 0;
      while (off < data.length) {
        const { bytesWritten } = await seg.handle.write(data, off, data.length - off, offset + off);
        if (bytesWritten <= 0) throw new Error("short write");
        off += bytesWritten;
      }
      await seg.handle.sync();
      const end = offset + data.length;
      if (end > seg.length) seg.length = end;
      if (end > seg.used) seg.used = end;
    } finally {
      this.release(id);
    }
  }

  /** Space accounting: linked files at real length, held-unlinked at full size. */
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

  /** Reconcile after restart: remove segment files that are not in the keep set. */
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
