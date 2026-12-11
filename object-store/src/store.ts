import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import path from "node:path";
import { Manifest } from "./manifest.js";
import { SegmentManager, type OpenSeg } from "./segments.js";
import { CHUNK_SIZE, type ChunkRef, type GcState, type StoreStats, type UploadRec, type VersionRec } from "./types.js";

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

const locKey = (r: ChunkRef): string => `${r.seg}:${r.off}`;

function isEnoent(err: unknown): boolean {
  return (err as NodeJS.ErrnoException | null)?.code === "ENOENT";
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
    // A hard kill inside manifest persistence can leave the fixed-name temp
    // file behind; the atomic rename means it is never part of committed state.
    await fs.unlink(path.join(this.dataDir, "manifest.json.tmp")).catch(() => {});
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
      let missingListed = 0;
      for (const id of [...known].sort((a, b) => a - b)) {
        try {
          await this.segments.openExisting(id);
        } catch (err) {
          // A committed switch followed by unlink (with a kill in the reap /
          // prune window) can list segment paths that no longer exist. The
          // switched refs already point at the compact destinations, so the
          // stale ids are unreferenced and safe to skip.
          if (isEnoent(err)) {
            missingListed++;
            continue;
          }
          throw err;
        }
      }
      // Reconstruct dense packing cursor state from the committed references.
      for (const u of this.uploads.values()) {
        for (const r of u.chunks.values()) this.segments.adoptChunkCount(r.seg, 1);
      }
      for (const v of this.versions.values()) {
        for (const r of v.chunks) this.segments.adoptChunkCount(r.seg, 1);
      }
      // Defensive: drop confirmed refs whose bytes cannot possibly be on disk
      // (a torn tail beyond the segment length). Normal fsync ordering prevents
      // this; the check makes recovery self-healing regardless.
      for (const u of this.uploads.values()) {
        for (const [idx, ref] of [...u.chunks]) {
          const seg = this.segments.has(ref.seg) ? this.segments.get(ref.seg) : undefined;
          if (!seg || ref.off + ref.len > seg.length) u.chunks.delete(idx);
        }
      }
      await this.segments.removeUnknownFiles(known);
      if (staleGc || missingListed > 0) await this.persist(null);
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
      const { seg, off } = this.segments.allocate(data.length);
      const ref: ChunkRef = { state: "upload", seg: seg.id, off, sha, len: data.length };
      await this.segments.writeAt(seg.id, off, data);
      u.chunks.set(index, ref);
      await this.persist(null);
      return { index, sha, duplicated: false };
    });
  }

  private async ensureWritableSegment(): Promise<void> {
    if (this.segments.hasAllocatable()) return;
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
        return this.segments.readHeld(this.segments.get(ref.seg), ref.off, ref.len);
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

  /** Snapshot entry binding one live chunk reference to its mutable record. */
  private buildSnapshotEntries(): SnapshotEntry[] {
    const entries: SnapshotEntry[] = [];
    for (const u of this.uploads.values()) {
      for (const [index, ref] of u.chunks) {
        entries.push({
          ref,
          locate: () => this.uploads.get(u.uploadId)?.chunks.get(index),
          apply: (newRef) => {
            const cur = this.uploads.get(u.uploadId)?.chunks.get(index);
            if (cur && cur.seg === ref.seg && cur.off === ref.off) {
              this.uploads.get(u.uploadId)!.chunks.set(index, newRef);
            }
          }
        });
      }
    }
    for (const v of this.versions.values()) {
      v.chunks.forEach((ref, index) => {
        entries.push({
          ref,
          locate: () => this.versions.get(Manifest.vkey(v.objectId, v.version))?.chunks[index],
          apply: (newRef) => {
            const cur = this.versions.get(Manifest.vkey(v.objectId, v.version))?.chunks[index];
            if (cur && cur.seg === ref.seg && cur.off === ref.off) {
              this.versions.get(Manifest.vkey(v.objectId, v.version))!.chunks[index] = newRef;
            }
          }
        });
      });
    }
    return entries;
  }

  /**
   * Online compaction ("organize").
   *  Phase 1 (no global lock across copies): snapshot every live chunk reference
   *    and copy the reachable bytes into fresh densely-packed GC segments.
   *    Concurrent uploads and downloads keep working; chunks confirmed while
   *    copying are picked up by the drain loop below.
   *  Phase 1b (drain): re-scan for references that arrived after the snapshot
   *    (e.g. an out-of-order short tail of an upload with a middle hole) and
   *    copy them into the same compact destination set.
   *  Phase 2 (short critical section): remap all references through the copy
   *    map, persist the manifest atomically, unlink the old segment files, then
   *    persist once more so liveSegments matches the linked directory set.
   *    Files still held by in-flight downloads remain open and byte-identical
   *    until those downloads finish; their length still counts against quota.
   */
  async reclaim(onPhase?: (phase: string) => void): Promise<{ movedChunks: number; unlinkedSegments: number[] }> {
    if (this.gcRunning) throw new ConflictError("reclaim already running");
    this.gcRunning = true;
    try {
      // ---- phase 1: snapshot + copy -------------------------------------
      onPhase?.("snapshot");
      const entries = this.buildSnapshotEntries();

      const copyMap = new Map<string, ChunkRef>();
      const destSegs: number[] = [];
      const allEntries: SnapshotEntry[] = [...entries];
      let moved = 0;
      onPhase?.("copy");

      const copyEntry = async (entry: SnapshotEntry): Promise<void> => {
        const key = locKey(entry.ref);
        if (copyMap.has(key)) return;
        // Read source bytes OUTSIDE the global lock: readAt only takes a
        // segment hold and never touches shared state. Keeping it outside the
        // lock prevents a deadlock when a concurrent download is suspended
        // inside its request while holding segments.
        const data = await this.segments.readAt(entry.ref.seg, entry.ref.off, entry.ref.len);

        // Claim destination space and write under the lock so concurrent
        // chunk puts never race on the same dense offset.
        const claimed = await this.withLock(async () => {
          const { seg, off } = await this.claimGcSpace(data.length, destSegs);
          await this.segments.writeAt(seg.id, off, data);
          const gcDelayMs = Number(process.env.GC_COPY_DELAY_MS ?? 0);
          if (gcDelayMs > 0) await new Promise((r) => setTimeout(r, gcDelayMs));
          return { segId: seg.id, off, sha: entry.ref.sha, len: entry.ref.len };
        });
        copyMap.set(key, { state: entry.ref.state, seg: claimed.segId, off: claimed.off, sha: claimed.sha, len: claimed.len });
        moved++;
      };

      for (const entry of entries) {
        await copyEntry(entry);
      }

      // ---- phase 1b: converge chunks confirmed during the copy window ----
      // A PUT can land between per-chunk lock sections (the GC delay widens
      // this window for fault drills). Re-scan until every current reference
      // is represented in the copy map; each iteration copies newly seen refs.
      for (let guard = 0; guard < 16; guard++) {
        const fresh = this.buildSnapshotEntries();
        const late = fresh.filter((e) => !copyMap.has(locKey(e.ref)));
        if (late.length === 0) break;
        for (const entry of late) {
          allEntries.push(entry);
          await copyEntry(entry);
        }
      }

      // ---- phase 2: atomic switch + reap --------------------------------
      onPhase?.("switch");
      const unlinked: number[] = [];
      await this.withLock(async () => {
        for (const entry of allEntries) {
          const cur = entry.locate();
          // Only remap references that still point at the exact snapshot location.
          if (cur && cur.seg === entry.ref.seg && cur.off === entry.ref.off) {
            const newRef = copyMap.get(locKey(entry.ref));
            if (newRef) entry.apply(newRef);
          }
        }
        const liveSegSet = new Set<number>();
        for (const u of this.uploads.values()) for (const r of u.chunks.values()) liveSegSet.add(r.seg);
        for (const v of this.versions.values()) for (const r of v.chunks) liveSegSet.add(r.seg);
        // GC destination segments stay (they hold the compacted live data and
        // the last one is the future write target).
        for (const id of destSegs) liveSegSet.add(id);

        // Commit the remap first: after this point canonical refs only point at
        // compact destination segments.
        await this.persist(null);

        // Unlink every now-unreferenced linked segment. A segment still held by
        // an in-flight download keeps its inode/fd readable and stays counted
        // as held-unlinked until the download ends.
        for (const id of this.segments.liveIds()) {
          const seg = this.segments.get(id);
          if (seg.unlinked || liveSegSet.has(id)) continue;
          await this.segments.unlink(id);
          unlinked.push(id);
        }

        // Rewrite liveSegments without the just-unlinked ids so a restart in a
        // later crash window never opens a path whose directory entry is gone.
        await this.persist(null);
      });
      onPhase?.("done");
      return { movedChunks: moved, unlinkedSegments: unlinked.sort((a, b) => a - b) };
    } finally {
      this.gcRunning = false;
    }
  }

  /** Claim dense space in the active GC destination, rolling a new segment at its chunk cap. */
  private async claimGcSpace(len: number, destSegs: number[]): Promise<{ seg: OpenSeg; off: number }> {
    const lastId = destSegs[destSegs.length - 1];
    const last = lastId === undefined ? undefined : this.segments.get(lastId);
    if (!last || last.unlinked || last.chunkCount >= last.maxChunks) {
      const id = this.nextSegmentId++;
      await this.segments.addGcSegment(id);
      destSegs.push(id);
      return this.segments.allocateIn(id, len);
    }
    return this.segments.allocateIn(last.id, len);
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

interface SnapshotEntry {
  ref: ChunkRef;
  locate: () => ChunkRef | undefined;
  apply: (newRef: ChunkRef) => void;
}

export function sha256(data: Buffer): string {
  return createHash("sha256").update(data).digest("hex");
}

function assertObjectId(objectId: string): void {
  if (typeof objectId !== "string" || !/^[A-Za-z0-9._-]{1,128}$/.test(objectId)) {
    throw new BadRequestError("invalid objectId");
  }
}
