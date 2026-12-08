import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import path from "node:path";
import { Manifest } from "./manifest.js";
import { SegmentManager } from "./segments.js";
import {
  CHUNK_SIZE,
  CHUNKS_PER_SEGMENT,
  GC_CHUNKS_PER_SEGMENT,
  type ChunkRef,
  type GcState,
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
}

export interface DownloadHandle {
  objectId: string;
  version: number;
  size: number;
  refs: ChunkRef[];
  readChunk(index: number): Promise<Buffer>;
  close(): void;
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
      for (const id of [...known].sort((a, b) => a - b)) {
        try {
          await this.segments.openExisting(id);
        } catch (err) {
          if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
          // The segment was unlinked after the last manifest commit (a hard
          // kill in that window). The commit removed every reference to it
          // before the unlink, so nothing persisted can point at it: skip.
          known.delete(id);
        }
      }
      // Defensive: drop confirmed refs whose bytes cannot possibly be on disk
      // (a torn tail beyond the segment length). Normal fsync ordering prevents
      // this; the check makes recovery self-healing regardless.
      for (const u of this.uploads.values()) {
        for (const [idx, ref] of [...u.chunks]) {
          const seg = this.segments.has(ref.seg) ? this.segments.get(ref.seg) : undefined;
          if (!seg || ref.slot * CHUNK_SIZE + ref.len > seg.length) u.chunks.delete(idx);
        }
      }
      await this.segments.removeUnknownFiles(known);
      if (staleGc) await this.persist(null);
    }
  }

  async close(): Promise<void> {
    await this.segments.closeAll();
  }

  private persist(gc: GcState | null): Promise<void> {
    const data = Manifest.toData(
      this.uploads,
      this.versions,
      this.deletions,
      this.segments.liveIds().filter((id) => !this.segments.get(id).unlinked),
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
        createdAt: Date.now()
      };
      this.uploads.set(uploadId, rec);
      await this.persist(null);
      return { uploadId, version, totalChunks };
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
            complete: true
          };
        }
      }
      throw new NotFoundError(`unknown upload ${uploadId}`);
    }
    let contiguous = 0;
    while (u.chunks.has(contiguous)) contiguous++;
    const confirmedBytes = contiguous === u.totalChunks ? u.size : contiguous * CHUNK_SIZE;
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
      complete: false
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

  private async ensureWritableSegment(): Promise<void> {
    for (const id of this.segments.liveIds()) {
      const s = this.segments.get(id);
      if (s.allocatable && !s.unlinked && s.allocCursor < s.capacity) return;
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
      for (let i = 0; i < u.totalChunks; i++) {
        if (!u.chunks.has(i)) throw new BadRequestError(`chunk ${i} not confirmed`);
      }
      const chunks: ChunkRef[] = [];
      for (let i = 0; i < u.totalChunks; i++) {
        const ref = u.chunks.get(i)!;
        chunks.push({ ...ref, state: "version" });
      }
      const v: VersionRec = {
        objectId: u.objectId,
        version: u.version,
        size: u.size,
        chunks,
        publishedAt: Date.now(),
        uploadId: u.uploadId
      };
      const vkey = Manifest.vkey(v.objectId, v.version);
      this.versions.set(vkey, v);
      this.byUploadId.set(u.uploadId, vkey);
      this.uploads.delete(uploadId);
      await this.persist(null);
      return { objectId: v.objectId, version: v.version, size: v.size };
    });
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
   * Snapshot a version for download. Every segment backing the snapshot is held
   * open for the whole download, so a concurrent delete + reclaim that unlinks
   * the files cannot interrupt a download already in progress. Starting a new
   * download of a deleted version is refused.
   */
  openDownload(objectId: string, version: number): DownloadHandle {
    const vkey = Manifest.vkey(objectId, version);
    if (this.deletions.has(vkey)) throw new NotFoundError(`version ${version} of ${objectId} was deleted`);
    const v = this.versions.get(vkey);
    if (!v) throw new NotFoundError(`version ${version} of ${objectId} not found`);
    const refs = v.chunks.map((r) => ({ ...r }));
    const heldSegs: number[] = [];
    const held = new Set<number>();
    for (const r of refs) {
      if (!held.has(r.seg)) {
        this.segments.acquire(r.seg);
        held.add(r.seg);
        heldSegs.push(r.seg);
      }
    }
    let closed = false;
    return {
      objectId,
      version,
      size: v.size,
      refs,
      readChunk: async (index: number) => {
        if (closed) throw new Error("download closed");
        const ref = refs[index]!;
        // The download already holds this segment open for its whole lifetime.
        return this.segments.readHeld(this.segments.get(ref.seg), ref.slot, ref.len);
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
   * Online compaction, committed source segment by source segment so the whole
   * cycle never needs more than one destination segment of headroom (the
   * 72 MiB / 32-file ceiling holds at every moment, not just at the end):
   *
   *  Snapshot (synchronous, hence atomic): group every live chunk reference by
   *    its segment and pin any segment that has dead slots, so no new chunk is
   *    allocated into a segment that is about to be reclaimed. GC destination
   *    segments are never allocatable, so concurrent uploads can never collide
   *    with the reclaimer's private write cursor.
   *  Per segment: copy its still-live slots into fresh densely packed GC
   *    segments (reads happen outside the lock; bytes at a confirmed location
   *    are immutable), then in one critical section remap EVERY current
   *    reference that points at a copied slot — including versions published
   *    after the snapshot — persist the manifest, and only then unlink the old
   *    file. A hard kill therefore always recovers to a consistent manifest:
   *    references point either at the old file (still fully written) or at the
   *    new one (bytes fsynced before the manifest commit).
   *  Files still held by in-flight downloads stay open and byte-identical
   *  until those downloads finish; their length keeps counting against quota.
   */
  async reclaim(onPhase?: (phase: string) => void): Promise<{ movedChunks: number; unlinkedSegments: number[] }> {
    if (this.gcRunning) throw new ConflictError("reclaim already running");
    this.gcRunning = true;
    try {
      // ---- snapshot (synchronous: no request can interleave) --------------
      onPhase?.("snapshot");
      const liveBySeg = new Map<number, Array<{ slot: number; ref: ChunkRef }>>();
      const note = (ref: ChunkRef): void => {
        let arr = liveBySeg.get(ref.seg);
        if (!arr) liveBySeg.set(ref.seg, (arr = []));
        arr.push({ slot: ref.slot, ref });
      };
      for (const u of this.uploads.values()) for (const ref of u.chunks.values()) note(ref);
      for (const v of this.versions.values()) for (const ref of v.chunks) note(ref);

      // Only segments with dead slots are worth rewriting; a dense, fully
      // referenced segment would occupy the same space after compaction.
      const candidates: number[] = [];
      for (const id of this.segments.liveIds()) {
        const seg = this.segments.get(id);
        if (seg.unlinked || !seg.allocatable) continue;
        const live = liveBySeg.get(id)?.length ?? 0;
        if (seg.allocCursor - live > 0) {
          candidates.push(id);
          this.segments.setAllocatable(id, false);
        }
      }

      // ---- per-segment copy + commit --------------------------------------
      onPhase?.("copy");
      const destSegs: number[] = [];
      const unlinked: number[] = [];
      let moved = 0;
      let cursor = { seg: -1, slot: 0 };
      const gcDelayMs = Number(process.env.GC_COPY_DELAY_MS ?? 0);

      for (const segId of candidates) {
        const segCopyMap = new Map<number, ChunkRef>(); // old slot -> new ref
        for (const { slot, ref } of liveBySeg.get(segId) ?? []) {
          // Read outside the lock: confirmed bytes are immutable, and a slow
          // read must not serialise concurrent uploads/downloads.
          const data = await this.segments.readAt(segId, slot, ref.len);
          const claimed = await this.withLock(async () => {
            if (!this.isLocationLive(segId, slot)) return null; // deleted since snapshot
            if (cursor.seg < 0 || cursor.slot >= GC_CHUNKS_PER_SEGMENT) {
              await this.ensureWritableSegmentGc(destSegs);
              cursor = { seg: destSegs[destSegs.length - 1]!, slot: 0 };
            }
            const dest = { seg: cursor.seg, slot: cursor.slot };
            await this.segments.writeAt(dest.seg, dest.slot, data);
            this.segments.markUsed(dest.seg, dest.slot);
            cursor.slot++;
            if (gcDelayMs > 0) await new Promise((r) => setTimeout(r, gcDelayMs));
            return dest;
          });
          if (claimed) {
            segCopyMap.set(slot, { state: ref.state, seg: claimed.seg, slot: claimed.slot, sha: ref.sha, len: ref.len });
            moved++;
          }
        }
        // Commit this segment: remap every reference, persist, THEN unlink.
        await this.withLock(async () => {
          if (segCopyMap.size > 0) {
            this.remapSegmentRefs(segId, segCopyMap);
            await this.persist(null);
          }
          // Unlink only when nothing live points at the segment any more. A
          // chunk confirmed just before the snapshot (or a version published
          // from it) can keep a segment alive; it is reclaimed next cycle.
          if (!this.isSegReferenced(segId)) {
            await this.segments.unlink(segId);
            unlinked.push(segId);
          }
        });
      }

      // Candidates that survived (a chunk raced the snapshot into them) stay
      // linked; unpin them so they can take writes and be reclaimed next cycle.
      for (const id of candidates) {
        if (this.segments.has(id) && !this.segments.get(id).unlinked) {
          this.segments.setAllocatable(id, true);
        }
      }

      // Record the final segment set so a restart opens exactly the files
      // that still exist.
      await this.withLock(() => this.persist(null));
      onPhase?.("done");
      return { movedChunks: moved, unlinkedSegments: unlinked };
    } finally {
      this.gcRunning = false;
    }
  }

  /** Any live reference still pointing at this exact location? */
  private isLocationLive(seg: number, slot: number): boolean {
    for (const u of this.uploads.values()) {
      for (const r of u.chunks.values()) if (r.seg === seg && r.slot === slot) return true;
    }
    for (const v of this.versions.values()) {
      for (const r of v.chunks) if (r.seg === seg && r.slot === slot) return true;
    }
    return false;
  }

  /** Any live reference still pointing anywhere inside this segment? */
  private isSegReferenced(seg: number): boolean {
    for (const u of this.uploads.values()) {
      for (const r of u.chunks.values()) if (r.seg === seg) return true;
    }
    for (const v of this.versions.values()) {
      for (const r of v.chunks) if (r.seg === seg) return true;
    }
    return false;
  }

  /**
   * Repoint every reference that still addresses a copied slot of `segId`.
   * Locations are immutable and content-identical, so only seg/slot change;
   * this also remaps versions that were published after the snapshot.
   */
  private remapSegmentRefs(segId: number, segCopyMap: Map<number, ChunkRef>): void {
    const remap = (r: ChunkRef): ChunkRef => {
      if (r.seg !== segId) return r;
      const nr = segCopyMap.get(r.slot);
      return nr ? { ...r, seg: nr.seg, slot: nr.slot } : r;
    };
    for (const u of this.uploads.values()) {
      for (const [idx, r] of u.chunks) u.chunks.set(idx, remap(r));
    }
    for (const v of this.versions.values()) {
      v.chunks = v.chunks.map(remap);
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
        // Files may vanish mid-walk: reclaim unlinks segments and the manifest
        // temp file is renamed away on every commit. That is not an error.
        const st = await fs.stat(full).catch((err: NodeJS.ErrnoException) => {
          if (err.code === "ENOENT") return null;
          throw err;
        });
        if (!st) continue;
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
