import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import path from "node:path";
import { Manifest } from "./manifest.js";
import { SegmentManager } from "./segments.js";
import {
  BYTE_SEGMENT_CAPACITY,
  CHUNK_SIZE,
  CHUNKS_PER_SEGMENT,
  GC_CHUNKS_PER_SEGMENT,
  intervalKey,
  type ChunkRef,
  type GcState,
  type IntervalRef,
  type StoreStats,
  type UploadRec,
  type VersionRec
} from "./types.js";

export class ConflictError extends Error {
  status = 409;
}
export class NotFoundError extends Error {
  status = 404;
}
export class BadRequestError extends Error {
  status = 400;
}

export interface IntervalInfo {
  offset: number;
  len: number;
  sha: string;
}

export interface UploadStatus {
  uploadId: string;
  objectId: string;
  version: number;
  size: number;
  chunkSize: number;
  totalChunks: number;
  /** number of leading chunks confirmed without gaps (0..totalChunks) */
  contiguousChunks: number;
  /** bytes that can be relied on for resume: contiguousChunks*CHUNK_SIZE (capped at size) */
  confirmedBytes: number;
  confirmedIndices: number[];
  complete: boolean;
  /** true for a derived interval-overlay upload */
  derived?: boolean;
  /** base published version a derived upload inherits */
  baseVersion?: number;
  /** confirmed interval overrides (derived uploads) */
  intervals?: IntervalInfo[];
  /** total bytes covered by confirmed intervals */
  confirmedIntervalBytes?: number;
}

export interface DownloadHandle {
  objectId: string;
  version: number;
  size: number;
  refs: ChunkRef[];
  /** ordered interval overlays assembled on top of refs */
  overlays: IntervalRef[];
  /** chunk indices whose refs are already final full chunks */
  replacedChunks: Set<number>;
  readChunk(index: number): Promise<Buffer>;
  close(): void;
}

const locKey = (r: ChunkRef): string => `${r.seg}:${r.slot}`;
const intervalLocKey = (r: IntervalRef): string => `b${r.seg}:${r.pos}`;

function rangesOverlap(aStart: number, aLen: number, bStart: number, bLen: number): boolean {
  return aStart < bStart + bLen && bStart < aStart + aLen;
}

export class ObjectStore {
  readonly dataDir: string;
  private readonly segDir: string;
  private readonly manifest: Manifest;
  private readonly segments: SegmentManager;

  private uploads = new Map<string, UploadRec>();
  private versions = new Map<string, VersionRec>();
  private deletions = new Map<string, number>();
  private byUploadId = new Map<string, string>(); // uploadId -> version key

  private nextUploadSeq = 1;
  private nextVersionSeq = 1;
  private nextSegmentId = 1;

  private chain: Promise<unknown> = Promise.resolve();
  private gcRunning = false;

  constructor(dataDir: string) {
    this.dataDir = path.resolve(dataDir);
    this.segDir = path.join(this.dataDir, "segments");
    this.manifest = new Manifest(this.dataDir);
    this.segments = new SegmentManager(this.segDir);
  }

  // ---- concurrency -------------------------------------------------------

  /** Serialise every state-changing critical section (one writer at a time). */
  withLock<T>(fn: () => Promise<T>): Promise<T> {
    const run = this.chain.then(fn, fn);
    this.chain = run.catch(() => {});
    return run;
  }

  // ---- lifecycle / recovery ----------------------------------------------

  async open(): Promise<void> {
    await fs.mkdir(this.segDir, { recursive: true });
    const loaded = await this.manifest.load();
    if (loaded) {
      const restored = Manifest.fromData(loaded);
      this.uploads = restored.uploads;
      this.versions = restored.versions;
      this.deletions = restored.deletions;
      this.nextUploadSeq = loaded.nextUploadSeq;
      this.nextVersionSeq = loaded.nextVersionSeq;
      this.nextSegmentId = loaded.nextSegmentId;
      for (const v of this.versions.values()) this.byUploadId.set(v.uploadId, Manifest.vkey(v.objectId, v.version));

      // A GC cycle interrupted by a hard kill never switched the manifest:
      // its destination segments are unknown to liveSegments and get reaped.
      const staleGc: GcState | null = loaded.gc;
      if (staleGc) {
        for (const id of staleGc.tempSegments) {
          await fs.unlink(this.segments.segPath(id)).catch(() => {});
        }
      }

      const known = new Set(loaded.liveSegments);
      const byteIds = new Set(loaded.byteSegments ?? []);
      for (const id of [...known].sort((a, b) => a - b)) {
        try {
          if (byteIds.has(id)) await this.segments.openExistingByte(id, BYTE_SEGMENT_CAPACITY);
          else await this.segments.openExisting(id);
        } catch (err) {
          // A listed segment file may already have been unlinked by a GC cycle
          // whose final manifest rewrite raced a hard kill. Post-switch refs
          // point at the compact destination segments, so such a stale id is
          // unreferenced; skip it and let the ref validation below reconcile.
          if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
        }
      }
      // Defensive: drop confirmed refs whose bytes cannot possibly be on disk
      // (a torn tail beyond the segment length). Normal fsync ordering prevents
      // this; the check makes recovery self-healing regardless.
      for (const u of this.uploads.values()) {
        for (const [idx, ref] of [...u.chunks]) {
          const seg = this.segments.has(ref.seg) ? this.segments.get(ref.seg) : undefined;
          if (!seg || (ref.slot + 1) * CHUNK_SIZE > seg.length) u.chunks.delete(idx);
        }
        for (const ref of [...(u.baseChunks ?? [])]) {
          const seg = this.segments.has(ref.seg) ? this.segments.get(ref.seg) : undefined;
          if (!seg || (ref.slot + 1) * CHUNK_SIZE > seg.length) {
            u.baseChunks = (u.baseChunks ?? []).filter((r) => r !== ref);
          }
        }
        for (const ref of [...(u.baseOverlays ?? [])]) {
          const seg = this.segments.has(ref.seg) ? this.segments.get(ref.seg) : undefined;
          if (!seg || ref.pos + ref.len > seg.length) {
            u.baseOverlays = (u.baseOverlays ?? []).filter((r) => r !== ref);
          }
        }
        for (const [key, ref] of [...u.intervals]) {
          const seg = this.segments.has(ref.seg) ? this.segments.get(ref.seg) : undefined;
          if (!seg || ref.pos + ref.len > seg.length) u.intervals.delete(key);
        }
      }
      await this.segments.removeUnknownFiles(known);
      if (staleGc) await this.persist(null);
    }
  }

  async close(): Promise<void> {
    await this.segments.closeAll();
  }

  /**
   * Segment ids that carry bytes reachable from the durable manifest state:
   * every upload chunk / derived inheritance snapshot / interval and every
   * published version chunk / overlay. This is the set a restart must open.
   *
   * Using the *referenced* set (rather than every open fd) is what makes a GC
   * switch safe across restart: the switch persist remaps refs onto the compact
   * destination segments, so the old segment ids are no longer listed even
   * though their directory entries are unlinked a moment later. A crash between
   * that persist and the unlink leaves the old files on disk, and
   * `removeUnknownFiles` reaps them on the next open.
   */
  private referencedSegmentIds(): number[] {
    const set = new Set<number>();
    for (const u of this.uploads.values()) {
      for (const r of u.chunks.values()) set.add(r.seg);
      for (const r of u.baseChunks ?? []) set.add(r.seg);
      for (const r of u.baseOverlays ?? []) set.add(r.seg);
      for (const r of u.intervals.values()) set.add(r.seg);
    }
    for (const v of this.versions.values()) {
      for (const r of v.chunks) set.add(r.seg);
      for (const r of v.overlays ?? []) set.add(r.seg);
    }
    return [...set].sort((a, b) => a - b);
  }

  private persist(gc: GcState | null): Promise<void> {
    const liveSegments = this.referencedSegmentIds();
    const byteSegments = liveSegments.filter((id) => this.segments.has(id) && this.segments.get(id).kind === "bytes");
    const data = Manifest.toData(
      this.uploads,
      this.versions,
      this.deletions,
      liveSegments,
      byteSegments,
      this.nextUploadSeq,
      this.nextVersionSeq,
      this.nextSegmentId,
      gc
    );
    return this.manifest.persist(data);
  }

  // ---- uploads -----------------------------------------------------------

  async createUpload(objectId: string, size: number): Promise<{ uploadId: string; version: number; totalChunks: number }> {
    assertObjectId(objectId);
    if (!Number.isInteger(size) || size < 0) throw new BadRequestError("size must be a non-negative integer");
    return this.withLock(async () => {
      const uploadId = `u${this.nextUploadSeq++}`;
      const version = this.nextVersionSeq++;
      const totalChunks = Math.max(1, Math.ceil(size / CHUNK_SIZE));
      const rec: UploadRec = {
        uploadId,
        objectId,
        version,
        size,
        totalChunks,
        chunks: new Map(),
        createdAt: Date.now(),
        derived: false,
        intervals: new Map()
      };
      this.uploads.set(uploadId, rec);
      await this.persist(null);
      return { uploadId, version, totalChunks };
    });
  }

  /**
   * Start a derived upload anchored at a PUBLISHED version. The new session
   * inherits the base image geometry and a frozen snapshot of the base chunk
   * refs (plus any overlay chain). The client then submits only the byte
   * intervals it wants to overwrite; everything else is inherited at publish
   * and read time. The snapshot is what keeps the derivation usable after the
   * base version is deleted and across reclaim / hard-kill restart.
   */
  async createDerivedUpload(
    objectId: string,
    baseVersion: number
  ): Promise<{
    uploadId: string;
    version: number;
    baseVersion: number;
    objectId: string;
    size: number;
    totalChunks: number;
    chunkSize: number;
    derived: true;
  }> {
    assertObjectId(objectId);
    if (!Number.isInteger(baseVersion) || baseVersion < 1) {
      throw new BadRequestError("baseVersion must be a positive integer");
    }
    return this.withLock(async () => {
      const baseKey = Manifest.vkey(objectId, baseVersion);
      if (this.deletions.has(baseKey)) {
        throw new NotFoundError(`base version ${baseVersion} of ${objectId} was deleted`);
      }
      const base = this.versions.get(baseKey);
      if (!base) throw new NotFoundError(`base version ${baseVersion} of ${objectId} not found`);
      const uploadId = `u${this.nextUploadSeq++}`;
      const version = this.nextVersionSeq++;
      const rec: UploadRec = {
        uploadId,
        objectId,
        version,
        size: base.size,
        totalChunks: base.chunks.length,
        createdAt: Date.now(),
        chunks: new Map(),
        derived: true,
        baseVersion,
        baseChunks: base.chunks.map((r) => ({ ...r })),
        baseOverlays: (base.overlays ?? []).map((r) => ({ ...r })),
        intervals: new Map()
      };
      this.uploads.set(uploadId, rec);
      await this.persist(null);
      return {
        uploadId,
        version,
        baseVersion,
        objectId,
        size: base.size,
        totalChunks: base.chunks.length,
        chunkSize: CHUNK_SIZE,
        derived: true
      };
    });
  }

  getUploadStatus(uploadId: string): UploadStatus {
    const u = this.uploads.get(uploadId);
    if (!u) {
      // Already completed: report a fully confirmed, complete upload.
      const vkey = this.byUploadId.get(uploadId);
      if (vkey) {
        const v = this.versions.get(vkey);
        if (v) {
          return {
            uploadId,
            objectId: v.objectId,
            version: v.version,
            size: v.size,
            chunkSize: CHUNK_SIZE,
            totalChunks: v.chunks.length,
            contiguousChunks: v.chunks.length,
            confirmedBytes: v.size,
            confirmedIndices: v.chunks.map((_, i) => i),
            complete: true,
            derived: v.derived ?? false,
            baseVersion: v.baseVersion,
            intervals: (v.overlays ?? []).map((r) => ({ offset: r.offset, len: r.len, sha: r.sha })),
            confirmedIntervalBytes: (v.overlays ?? []).reduce((a, r) => a + r.len, 0)
          };
        }
      }
      throw new NotFoundError(`unknown upload ${uploadId}`);
    }
    let contiguous = 0;
    while (u.chunks.has(contiguous)) contiguous++;
    const confirmedBytes = contiguous === u.totalChunks ? u.size : contiguous * CHUNK_SIZE;
    const intervals = u.derived
      ? [...u.intervals.values()]
          .sort((a, b) => a.offset - b.offset)
          .map((r) => ({ offset: r.offset, len: r.len, sha: r.sha }))
      : undefined;
    return {
      uploadId,
      objectId: u.objectId,
      version: u.version,
      size: u.size,
      chunkSize: CHUNK_SIZE,
      totalChunks: u.totalChunks,
      contiguousChunks: contiguous,
      confirmedBytes,
      confirmedIndices: [...u.chunks.keys()].sort((a, b) => a - b),
      complete: false,
      derived: u.derived ?? false,
      baseVersion: u.baseVersion,
      intervals,
      confirmedIntervalBytes: intervals ? intervals.reduce((a, x) => a + x.len, 0) : undefined
    };
  }

  /**
   * Put one chunk. A retried request carrying byte-identical payload succeeds
   * without changing anything; a payload that disagrees with confirmed bytes
   * fails the whole request with 409 and leaves progress and content untouched.
   */
  async putChunk(uploadId: string, index: number, data: Buffer): Promise<{ index: number; sha: string; duplicated: boolean }> {
    if (!Number.isInteger(index) || index < 0) throw new BadRequestError("invalid chunk index");
    const sha = sha256(data);
    return this.withLock(async () => {
      const u = this.uploads.get(uploadId);
      if (!u) {
        if (this.byUploadId.has(uploadId)) throw new BadRequestError("upload already completed");
        throw new NotFoundError(`unknown upload ${uploadId}`);
      }
      if (index >= u.totalChunks) throw new BadRequestError(`chunk index ${index} exceeds total ${u.totalChunks}`);
      const expectedLen = index === u.totalChunks - 1 ? u.size - (u.totalChunks - 1) * CHUNK_SIZE : CHUNK_SIZE;
      if (data.length !== expectedLen) {
        throw new BadRequestError(`chunk ${index} must be ${expectedLen} bytes, got ${data.length}`);
      }
      const existing = u.chunks.get(index);
      if (existing) {
        if (existing.sha === sha && existing.len === data.length) {
          return { index, sha, duplicated: true }; // idempotent retry
        }
        throw new ConflictError(`chunk ${index} already confirmed with different content`);
      }
      await this.ensureWritableSegment();
      const { seg, slot } = this.segments.allocate();
      const ref: ChunkRef = { state: "upload", seg: seg.id, slot, sha, len: data.length };
      await this.segments.writeAt(seg.id, slot, data);
      u.chunks.set(index, ref);
      await this.persist(null);
      return { index, sha, duplicated: false };
    });
  }

  /**
   * Confirm one byte interval of a derived upload. The client submits only the
   * ranges it overwrites; payloads are packed densely into byte segments.
   * Byte-identical retries are idempotent; the same range with different bytes
   * conflicts (409), and intervals within one session must be disjoint.
   */
  async putInterval(
    uploadId: string,
    offset: number,
    data: Buffer
  ): Promise<{ offset: number; len: number; sha: string; duplicated: boolean }> {
    if (!Number.isInteger(offset) || offset < 0) throw new BadRequestError("invalid interval offset");
    if (!Buffer.isBuffer(data) || data.length === 0) {
      throw new BadRequestError("interval body must be non-empty bytes");
    }
    const len = data.length;
    const sha = sha256(data);
    return this.withLock(async () => {
      const u = this.uploads.get(uploadId);
      if (!u) {
        if (this.byUploadId.has(uploadId)) throw new BadRequestError("upload already completed");
        throw new NotFoundError(`unknown upload ${uploadId}`);
      }
      if (!u.derived) {
        throw new BadRequestError("interval uploads are only supported for derived uploads");
      }
      if (offset + len > u.size) {
        throw new BadRequestError(`interval [${offset}, ${offset + len}) exceeds object size ${u.size}`);
      }
      const key = intervalKey(offset, len);
      const existing = u.intervals.get(key);
      if (existing) {
        if (existing.sha === sha && existing.len === len) {
          return { offset, len, sha, duplicated: true }; // idempotent retry
        }
        throw new ConflictError(`interval [${offset}, ${offset + len}) already confirmed with different content`);
      }
      for (const ref of u.intervals.values()) {
        if (rangesOverlap(offset, len, ref.offset, ref.len)) {
          throw new ConflictError(
            `interval [${offset}, ${offset + len}) overlaps confirmed interval [${ref.offset}, ${ref.offset + ref.len})`
          );
        }
      }
      let allocated = this.segments.allocateBytes(len);
      if (!allocated) {
        const id = this.nextSegmentId++;
        await this.segments.addByteSegment(id, BYTE_SEGMENT_CAPACITY);
        allocated = this.segments.allocateBytes(len);
        if (!allocated) throw new Error("failed to allocate interval extent");
      }
      const ref: IntervalRef = { offset, len, seg: allocated.seg.id, pos: allocated.pos, sha };
      await this.segments.writeBytesAt(ref.seg, ref.pos, data);
      u.intervals.set(key, ref);
      await this.persist(null);
      return { offset, len, sha, duplicated: false };
    });
  }

  private async ensureWritableSegment(): Promise<void> {
    for (const id of this.segments.liveIds()) {
      const s = this.segments.get(id);
      if (!s.unlinked && !s.gcOwned && s.allocCursor < s.capacity) return;
    }
    const id = this.nextSegmentId++;
    await this.segments.addNewSegment(id);
  }

  /** Publish. Retried after a lost response (or a restart) returns the same version. */
  async completeUpload(uploadId: string): Promise<{ objectId: string; version: number; size: number }> {
    return this.withLock(async () => {
      const existingVkey = this.byUploadId.get(uploadId);
      if (existingVkey) {
        const v = this.versions.get(existingVkey);
        if (v) return { objectId: v.objectId, version: v.version, size: v.size };
        throw new NotFoundError("version was deleted");
      }
      const u = this.uploads.get(uploadId);
      if (!u) throw new NotFoundError(`unknown upload ${uploadId}`);
      let v: VersionRec;
      if (u.derived) {
        v = await this.buildDerivedVersion(u);
      } else {
        for (let i = 0; i < u.totalChunks; i++) {
          if (!u.chunks.has(i)) throw new BadRequestError(`chunk ${i} not confirmed`);
        }
        const chunks: ChunkRef[] = [];
        for (let i = 0; i < u.totalChunks; i++) {
          const ref = u.chunks.get(i)!;
          chunks.push({ ...ref, state: "version" });
        }
        v = {
          objectId: u.objectId,
          version: u.version,
          size: u.size,
          chunks,
          publishedAt: Date.now(),
          uploadId: u.uploadId
        };
      }
      const vkey = Manifest.vkey(v.objectId, v.version);
      this.versions.set(vkey, v);
      this.byUploadId.set(u.uploadId, vkey);
      this.uploads.delete(uploadId);
      await this.persist(null);
      return { objectId: v.objectId, version: v.version, size: v.size };
    });
  }

  /**
   * Compile a derived upload into a published version record:
   *  - `chunks` starts as the frozen base snapshot (uncovered inheritance);
   *  - own intervals that cover a whole logical chunk are assembled into a
   *    fresh authoritative chunk ref (materialisation), making the superseded
   *    base block unreachable so reclaim can drop it;
   *  - every remaining interval (inherited overlay chain plus partial /
   *    cross-chunk own ranges) becomes an ordered overlay applied at read time.
   */
  private async buildDerivedVersion(u: UploadRec): Promise<VersionRec> {
    const baseChunks = u.baseChunks ?? [];
    if (baseChunks.length !== u.totalChunks) {
      throw new BadRequestError("derived upload base snapshot is inconsistent with its size");
    }
    const chunks: ChunkRef[] = baseChunks.map((r) => ({ ...r, state: "version" as const }));
    const own = [...u.intervals.values()].sort((a, b) => a.offset - b.offset);

    const replaced = new Set<number>();
    const materialized = new Map<number, Buffer>();
    for (let i = 0; i < chunks.length; i++) {
      const cs = i * CHUNK_SIZE;
      const clen = chunks[i]!.len; // logical length of this chunk (short last chunk)
      const ce = cs + clen;
      const hits = own.filter((r) => r.offset < ce && r.offset + r.len > cs);
      // Session intervals are pairwise disjoint, so intersection lengths sum
      // to the covered byte count within the chunk.
      let covered = 0;
      for (const r of hits) {
        const gs = Math.max(r.offset, cs);
        const ge = Math.min(r.offset + r.len, ce);
        covered += ge - gs;
      }
      if (covered >= clen) {
        const buf = Buffer.allocUnsafe(clen);
        for (const r of hits) {
          const data = await this.segments.readBytesAt(r.seg, r.pos, r.len);
          const gs = Math.max(r.offset, cs);
          const ge = Math.min(r.offset + r.len, ce);
          data.copy(buf, gs - cs, gs - r.offset, ge - r.offset);
        }
        materialized.set(i, buf);
        replaced.add(i);
      }
    }

    const replacedChunks: number[] = [];
    for (const [i, buf] of [...materialized.entries()].sort((a, b) => a[0] - b[0])) {
      await this.ensureWritableSegment();
      const { seg, slot } = this.segments.allocate();
      const ref: ChunkRef = { state: "version", seg: seg.id, slot, sha: sha256(buf), len: buf.length, full: true };
      await this.segments.writeAt(seg.id, slot, buf);
      chunks[i] = ref;
      replacedChunks.push(i);
    }

    const overlays: IntervalRef[] = [
      ...(u.baseOverlays ?? []).map((r) => ({ ...r })),
      ...own.filter((r) => !this.intervalFullyWithinReplaced(r, replaced)).map((r) => ({ ...r }))
    ];

    return {
      objectId: u.objectId,
      version: u.version,
      size: u.size,
      chunks,
      publishedAt: Date.now(),
      uploadId: u.uploadId,
      derived: true,
      baseVersion: u.baseVersion,
      overlays,
      replacedChunks: replacedChunks.length > 0 ? replacedChunks : undefined
    };
  }

  private intervalFullyWithinReplaced(r: IntervalRef, replaced: Set<number>): boolean {
    const first = Math.floor(r.offset / CHUNK_SIZE);
    const last = Math.floor((r.offset + r.len - 1) / CHUNK_SIZE);
    for (let i = first; i <= last; i++) {
      if (!replaced.has(i)) return false;
    }
    return true;
  }

  // ---- reads -------------------------------------------------------------

  listVersions(objectId: string): Array<{ version: number; size: number; publishedAt: number; deleted: boolean }> {
    assertObjectId(objectId);
    const out: Array<{ version: number; size: number; publishedAt: number; deleted: boolean }> = [];
    for (const v of this.versions.values()) {
      if (v.objectId === objectId) out.push({ version: v.version, size: v.size, publishedAt: v.publishedAt, deleted: false });
    }
    for (const [key, deletedAt] of this.deletions) {
      const [id, vs] = key.split("@");
      if (id === objectId) out.push({ version: Number(vs), size: 0, publishedAt: deletedAt, deleted: true });
    }
    return out.sort((a, b) => a.version - b.version);
  }

  /**
   * Snapshot a version for download. Every segment backing the snapshot (chunk
   * slots AND interval overlay extents) is held open for the whole download, so
   * a concurrent delete + reclaim that unlinks the files cannot interrupt a
   * download already in progress. Starting a new download of a deleted version
   * is refused.
   *
   * Each logical chunk is reconstructed as the inherited/base chunk bytes with
   * the version's ordered interval overlays applied; chunks listed in
   * `replacedChunks` are already authoritative full chunks.
   */
  openDownload(objectId: string, version: number): DownloadHandle {
    const vkey = Manifest.vkey(objectId, version);
    if (this.deletions.has(vkey)) throw new NotFoundError(`version ${version} of ${objectId} was deleted`);
    const v = this.versions.get(vkey);
    if (!v) throw new NotFoundError(`version ${version} of ${objectId} not found`);
    const refs = v.chunks.map((r) => ({ ...r }));
    const overlays = (v.overlays ?? []).map((r) => ({ ...r }));
    const replacedChunks = new Set(v.replacedChunks ?? []);
    const heldSegs: number[] = [];
    const held = new Set<number>();
    const holdSeg = (id: number): void => {
      if (!held.has(id)) {
        this.segments.acquire(id);
        held.add(id);
        heldSegs.push(id);
      }
    };
    for (const r of refs) holdSeg(r.seg);
    for (const o of overlays) holdSeg(o.seg);
    let closed = false;
    return {
      objectId,
      version,
      size: v.size,
      refs,
      overlays,
      replacedChunks,
      readChunk: async (index: number) => {
        if (closed) throw new Error("download closed");
        const ref = refs[index]!;
        // The download already holds this segment open for its whole lifetime.
        const chunk = await this.segments.readHeld(this.segments.get(ref.seg), ref.slot, ref.len);
        if (replacedChunks.has(index)) return chunk; // authoritative materialised chunk
        const chunkStart = index * CHUNK_SIZE;
        const chunkEnd = chunkStart + ref.len;
        for (const o of overlays) {
          const oEnd = o.offset + o.len;
          if (oEnd <= chunkStart || o.offset >= chunkEnd) continue;
          const data = await this.segments.readHeldBytes(this.segments.get(o.seg), o.pos, o.len);
          const gs = Math.max(o.offset, chunkStart);
          const ge = Math.min(oEnd, chunkEnd);
          data.copy(chunk, gs - chunkStart, gs - o.offset, ge - o.offset);
        }
        return chunk;
      },
      close: () => {
        if (closed) return;
        closed = true;
        for (const id of heldSegs) this.segments.release(id);
      }
    };
  }

  // ---- deletion ----------------------------------------------------------

  async deleteVersion(objectId: string, version: number): Promise<{ deleted: boolean }> {
    return this.withLock(async () => {
      const vkey = Manifest.vkey(objectId, version);
      if (this.deletions.has(vkey)) return { deleted: true };
      const v = this.versions.get(vkey);
      if (!v) throw new NotFoundError(`version ${version} of ${objectId} not found`);
      this.versions.delete(vkey);
      this.byUploadId.delete(v.uploadId);
      this.deletions.set(vkey, Date.now());
      await this.persist(null);
      return { deleted: true };
    });
  }

  isDeleted(objectId: string, version: number): boolean {
    return this.deletions.has(Manifest.vkey(objectId, version));
  }

  // ---- online space reclamation ------------------------------------------

  isGcRunning(): boolean {
    return this.gcRunning;
  }

  /**
   * Online compaction.
   *  Phase 1 (no global lock): snapshot every live reference — whole chunk
   *    refs (published versions, ordinary upload chunks, and the frozen
   *    `baseChunks` inheritance of derived uploads) and dense interval extents
   *    (derived upload patches and version overlays) — and copy the reachable
   *    bytes into fresh densely packed segments. Concurrent uploads and
   *    downloads keep working; references confirmed after the snapshot stay
   *    where they are and are kept alive by the phase-2 live set.
   *  Phase 2 (short critical section): remap all references through the copy
   *    maps, persist the manifest atomically, then unlink the old segment files.
   *    Files still held by in-flight downloads remain open and byte-identical
   *    until those downloads finish; their length still counts against quota.
   *
   * Any old block reachable from neither a live version nor an unfinished
   * derived upload (including base chunks fully replaced by a materialised
   * whole-chunk override) is absent from the snapshot and gets reclaimed.
   */
  async reclaim(
    onPhase?: (phase: string) => void
  ): Promise<{ movedChunks: number; movedIntervals: number; unlinkedSegments: number[] }> {
    if (this.gcRunning) throw new ConflictError("reclaim already running");
    this.gcRunning = true;
    const chunkDestSegs: number[] = [];
    const byteDestSegs: number[] = [];
    try {
      // ---- phase 1: snapshot + copy -------------------------------------
      onPhase?.("snapshot");
      type ChunkEntry = {
        kind: "chunk";
        ref: ChunkRef;
        locate: () => ChunkRef | undefined;
        apply: (newRef: ChunkRef) => void;
      };
      type IntervalEntry = {
        kind: "interval";
        ref: IntervalRef;
        locate: () => IntervalRef | undefined;
        apply: (newRef: IntervalRef) => void;
      };
      type SnapshotEntry = ChunkEntry | IntervalEntry;
      const entries: SnapshotEntry[] = [];
      const oldSegIds = new Set<number>();
      for (const id of this.segments.liveIds()) {
        if (!this.segments.get(id).unlinked) oldSegIds.add(id);
      }
      for (const u of this.uploads.values()) {
        const uid = u.uploadId;
        for (const [index, ref] of u.chunks) {
          entries.push({
            kind: "chunk",
            ref,
            locate: () => this.uploads.get(uid)?.chunks.get(index),
            apply: (newRef) => {
              const cur = this.uploads.get(uid)?.chunks.get(index);
              if (cur && cur.seg === ref.seg && cur.slot === ref.slot) {
                this.uploads.get(uid)!.chunks.set(index, newRef);
              }
            }
          });
        }
        if (u.derived) {
          // Frozen inheritance map: unfinished derivations pin their base blocks
          // even after the base version record (and its deletion) is gone.
          (u.baseChunks ?? []).forEach((ref, index) => {
            entries.push({
              kind: "chunk",
              ref,
              locate: () => this.uploads.get(uid)?.baseChunks?.[index],
              apply: (newRef) => {
                const arr = this.uploads.get(uid)?.baseChunks;
                const cur = arr?.[index];
                if (arr && cur && cur.seg === ref.seg && cur.slot === ref.slot) arr[index] = newRef;
              }
            });
          });
          (u.baseOverlays ?? []).forEach((ref, index) => {
            entries.push({
              kind: "interval",
              ref,
              locate: () => this.uploads.get(uid)?.baseOverlays?.[index],
              apply: (newRef) => {
                const arr = this.uploads.get(uid)?.baseOverlays;
                const cur = arr?.[index];
                if (arr && cur && cur.seg === ref.seg && cur.pos === ref.pos) arr[index] = newRef;
              }
            });
          });
          for (const ref of u.intervals.values()) {
            const key = intervalKey(ref.offset, ref.len);
            entries.push({
              kind: "interval",
              ref,
              locate: () => this.uploads.get(uid)?.intervals.get(key),
              apply: (newRef) => {
                const cur = this.uploads.get(uid)?.intervals.get(key);
                if (cur && cur.seg === ref.seg && cur.pos === ref.pos) {
                  this.uploads.get(uid)!.intervals.set(key, newRef);
                }
              }
            });
          }
        }
      }
      for (const v of this.versions.values()) {
        const vkey = Manifest.vkey(v.objectId, v.version);
        v.chunks.forEach((ref, index) => {
          entries.push({
            kind: "chunk",
            ref,
            locate: () => this.versions.get(vkey)?.chunks[index],
            apply: (newRef) => {
              const cur = this.versions.get(vkey)?.chunks[index];
              if (cur && cur.seg === ref.seg && cur.slot === ref.slot) {
                this.versions.get(vkey)!.chunks[index] = newRef;
              }
            }
          });
        });
        (v.overlays ?? []).forEach((ref, index) => {
          entries.push({
            kind: "interval",
            ref,
            locate: () => this.versions.get(vkey)?.overlays?.[index],
            apply: (newRef) => {
              const arr = this.versions.get(vkey)?.overlays;
              const cur = arr?.[index];
              if (arr && cur && cur.seg === ref.seg && cur.pos === ref.pos) arr[index] = newRef;
            }
          });
        });
      }

      const chunkCopy = new Map<string, ChunkRef>();
      const intervalCopy = new Map<string, IntervalRef>();
      onPhase?.("copy");
      let movedChunks = 0;
      let movedIntervals = 0;
      let chunkCursor = { seg: -1, slot: 0 };
      let byteCursor = { seg: -1, pos: 0 };
      const gcDelayMs = Number(process.env.GC_COPY_DELAY_MS ?? 0);
      for (const entry of entries) {
        if (entry.kind === "chunk") {
          const key = locKey(entry.ref);
          let newRef = chunkCopy.get(key);
          if (!newRef) {
            // Read source bytes OUTSIDE the global lock: readAt only takes a
            // segment hold and never touches shared state. Keeping it outside the
            // lock prevents a deadlock when a concurrent download is suspended
            // inside its request while holding segments.
            const data = await this.segments.readAt(entry.ref.seg, entry.ref.slot, entry.ref.len);

            // Claim destination space and write under the lock so concurrent
            // chunk puts never race on the same slot.
            const claimed = await this.withLock(async () => {
              if (chunkCursor.seg < 0 || chunkCursor.slot >= GC_CHUNKS_PER_SEGMENT) {
                await this.ensureWritableSegmentGc(chunkDestSegs);
                chunkCursor = { seg: chunkDestSegs[chunkDestSegs.length - 1]!, slot: 0 };
              }
              const segId = chunkCursor.seg;
              const slot = chunkCursor.slot;
              await this.segments.writeAt(segId, slot, data);
              this.segments.markUsed(segId, slot);
              chunkCursor.slot++;
              if (gcDelayMs > 0) await new Promise((r) => setTimeout(r, gcDelayMs));
              return { segId, slot };
            });
            newRef = { ...entry.ref, state: "version", seg: claimed.segId, slot: claimed.slot };
            chunkCopy.set(key, newRef);
            movedChunks++;
          }
        } else {
          const key = intervalLocKey(entry.ref);
          let newRef = intervalCopy.get(key);
          if (!newRef) {
            const data = await this.segments.readBytesAt(entry.ref.seg, entry.ref.pos, entry.ref.len);
            const claimed = await this.withLock(async () => {
              if (byteCursor.seg < 0 || byteCursor.pos + entry.ref.len > BYTE_SEGMENT_CAPACITY) {
                const id = this.nextSegmentId++;
                await this.segments.addGcByteSegment(id, BYTE_SEGMENT_CAPACITY);
                byteDestSegs.push(id);
                byteCursor = { seg: id, pos: 0 };
              }
              const segId = byteCursor.seg;
              const pos = byteCursor.pos;
              await this.segments.writeBytesAt(segId, pos, data);
              this.segments.markByteUsed(segId, pos + data.length);
              byteCursor.pos += data.length;
              if (gcDelayMs > 0) await new Promise((r) => setTimeout(r, gcDelayMs));
              return { segId, pos };
            });
            newRef = { ...entry.ref, seg: claimed.segId, pos: claimed.pos };
            intervalCopy.set(key, newRef);
            movedIntervals++;
          }
        }
      }

      // ---- phase 2: atomic switch ---------------------------------------
      onPhase?.("switch");
      const unlinked: number[] = [];
      await this.withLock(async () => {
        for (const entry of entries) {
          // Only remap references that still point at the exact snapshot loc.
          if (entry.kind === "chunk") {
            const cur = entry.locate();
            const ref = entry.ref;
            if (cur && cur.seg === ref.seg && cur.slot === ref.slot) {
              const mapped = chunkCopy.get(locKey(ref));
              if (mapped) entry.apply(mapped);
            }
          } else {
            const cur = entry.locate();
            const ref = entry.ref;
            if (cur && cur.seg === ref.seg && cur.pos === ref.pos) {
              const mapped = intervalCopy.get(intervalLocKey(ref));
              if (mapped) entry.apply(mapped);
            }
          }
        }
        const liveSegSet = new Set<number>();
        for (const u of this.uploads.values()) {
          for (const r of u.chunks.values()) liveSegSet.add(r.seg);
          for (const r of u.baseChunks ?? []) liveSegSet.add(r.seg);
          for (const r of u.baseOverlays ?? []) liveSegSet.add(r.seg);
          for (const r of u.intervals.values()) liveSegSet.add(r.seg);
        }
        for (const v of this.versions.values()) {
          for (const r of v.chunks) liveSegSet.add(r.seg);
          for (const r of v.overlays ?? []) liveSegSet.add(r.seg);
        }
        // GC destination segments stay (they hold the compacted live data and
        // the last one is the future write target). Every other linked segment
        // is an old one and gets unlinked — even if an in-flight download still
        // holds it open (its bytes remain counted until that download ends).
        for (const id of chunkDestSegs) liveSegSet.add(id);
        for (const id of byteDestSegs) liveSegSet.add(id);
        // Bytes confirmed during GC may also have landed in a brand-new
        // non-destination segment; anything actually referenced is already in
        // the set above, so no extra keep rule is needed.
        await this.persist(null);
        for (const id of [...oldSegIds].sort((a, b) => a - b)) {
          if (!liveSegSet.has(id)) {
            await this.segments.unlink(id);
            unlinked.push(id);
          }
        }
      });
      onPhase?.("done");
      return { movedChunks, movedIntervals, unlinkedSegments: unlinked };
    } finally {
      for (const id of [...chunkDestSegs, ...byteDestSegs]) this.segments.clearGcOwnership(id);
      this.gcRunning = false;
    }
  }

  /** GC creates its own compact destination segments, never sharing slots with writers. */
  private async ensureWritableSegmentGc(destSegs: number[]): Promise<void> {
    const id = this.nextSegmentId++;
    await this.segments.addGcSegment(id);
    destSegs.push(id);
  }

  // ---- accounting --------------------------------------------------------

  async stats(): Promise<StoreStats> {
    const { linked, heldUnlinked } = this.segments.spaceUsage();
    let manifestBytes = 0;
    let extraFiles = 0;
    const walk = async (dir: string): Promise<void> => {
      const names = await fs.readdir(dir).catch((err: NodeJS.ErrnoException) => {
        if (err.code === "ENOENT") return [] as string[];
        throw err;
      });
      for (const name of names) {
        const full = path.join(dir, name);
        const st = await fs.stat(full);
        if (st.isDirectory()) await walk(full);
        else {
          extraFiles++;
          if (name.startsWith("manifest")) manifestBytes += st.size;
        }
      }
    };
    await walk(this.dataDir);
    const segmentBytes = linked.reduce((a, x) => a + x.bytes, 0);
    const heldBytes = heldUnlinked.reduce((a, x) => a + x.bytes, 0);
    return {
      fileCount: extraFiles + heldUnlinked.length,
      totalBytes: segmentBytes + heldBytes + manifestBytes,
      segmentBytes: segmentBytes + heldBytes,
      manifestBytes,
      heldUnlinkedFiles: heldUnlinked.length
    };
  }
}

export function sha256(data: Buffer): string {
  return createHash("sha256").update(data).digest("hex");
}

function assertObjectId(objectId: string): void {
  if (typeof objectId !== "string" || !/^[A-Za-z0-9._-]{1,128}$/.test(objectId)) {
    throw new BadRequestError("invalid objectId");
  }
}
