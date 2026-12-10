import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import path from "node:path";
import { Manifest } from "./manifest.js";
import { SegmentManager } from "./segments.js";
import {
  CHUNK_SIZE,
  SEGMENT_MAX_BYTES,
  type ChunkRef,
  type GcEntry,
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

export interface ReclaimResult {
  movedChunks: number;
  unlinkedSegments: number[];
  /** true when this call joined/finished a plan recovered after a crash */
  resumed?: boolean;
}

const locKey = (r: Pick<ChunkRef, "seg" | "offset">): string => `${r.seg}:${r.offset}`;

function isGcPlan(value: unknown): value is GcState {
  if (!value || typeof value !== "object") return false;
  const g = value as Partial<GcState>;
  return (
    typeof g.cycleId === "string" &&
    (g.phase === "copy" || g.phase === "switch") &&
    Array.isArray(g.destSegs) &&
    Array.isArray(g.entries)
  );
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
  /** Durable plan of the reorganisation cycle currently running (or resumed). */
  private gcPlan: GcState | null = null;
  /** In-flight cycle promise; concurrent POST /reclaim joins it. */
  private gcPromise: Promise<ReclaimResult> | null = null;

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
    // A SIGKILL between manifest temp write and rename can leave this behind.
    await fs.unlink(path.join(this.dataDir, "manifest.json.tmp")).catch(() => {});

    const loaded = await this.manifest.load();
    if (!loaded) return;

    const restored = Manifest.fromData(loaded);
    this.uploads = restored.uploads;
    this.versions = restored.versions;
    this.deletions = restored.deletions;
    this.nextUploadSeq = loaded.nextUploadSeq;
    this.nextVersionSeq = loaded.nextVersionSeq;
    this.nextSegmentId = loaded.nextSegmentId;
    for (const v of this.versions.values()) this.byUploadId.set(v.uploadId, Manifest.vkey(v.objectId, v.version));

    const plan = isGcPlan(loaded.gc) ? loaded.gc : null;
    this.gcPlan = plan;

    // Physical segment files currently on disk.
    const onDisk = new Set<number>();
    const dirEntries = await fs.readdir(this.segDir).catch((err: NodeJS.ErrnoException) => {
      if (err.code === "ENOENT") return [] as string[];
      throw err;
    });
    for (const name of dirEntries) {
      const m = /^seg-(\d+)\.dat$/.exec(name);
      if (m) onDisk.add(Number(m[1]));
    }

    // Everything reachable from confirmed upload chunks or published versions.
    const referenced = new Set<number>();
    for (const u of this.uploads.values()) for (const r of u.chunks.values()) referenced.add(r.seg);
    for (const v of this.versions.values()) for (const r of v.chunks) referenced.add(r.seg);

    // A crashed GC plan still needs its source segments (refs not switched)
    // and its destination segments (partially copied compact data).
    const keep = new Set<number>(referenced);
    const destSet = new Set<number>();
    if (plan) {
      for (const id of plan.destSegs) {
        keep.add(id);
        destSet.add(id);
      }
    }

    // Reap segment files that no reference and no resumable plan knows about:
    // junk from a killed cycle's unplanned destination, or old segments left
    // after a switch committed but the unlink loop was interrupted.
    for (const id of onDisk) {
      if (!keep.has(id)) await this.segments.deleteFileIfExists(id);
    }

    // Reopen kept segments. Recovered GC destinations join the GC pool so the
    // resumed copy loop appends at the real dense cursor (stat size).
    for (const id of [...keep].sort((a, b) => a - b)) {
      if (!onDisk.has(id)) continue; // a missing planned destination is remade by the cycle
      await this.segments
        .openExisting(id, { maxBytes: SEGMENT_MAX_BYTES, kind: destSet.has(id) ? "gc" : "normal" })
        .catch((err: NodeJS.ErrnoException) => {
          if (err.code !== "ENOENT") throw err;
        });
    }

    // Defensive self-heal: drop confirmed upload refs whose bytes cannot be on
    // disk (torn write beyond the segment length). fsync-before-manifest makes
    // this normally unreachable, but recovery stays correct regardless.
    for (const u of this.uploads.values()) {
      for (const [idx, ref] of [...u.chunks]) {
        const seg = this.segments.has(ref.seg) ? this.segments.get(ref.seg) : undefined;
        if (!seg || ref.offset < 0 || ref.offset + ref.len > seg.length) u.chunks.delete(idx);
      }
    }

    // Invalidate persisted GC destinations whose bytes are missing/torn so the
    // resume loop copies those entries again.
    if (plan) {
      for (const e of plan.entries) {
        if (!e.dst) continue;
        const seg = this.segments.has(e.dst.seg) ? this.segments.get(e.dst.seg) : undefined;
        if (!seg || e.dst.offset + e.dst.len > seg.length) delete e.dst;
      }
    }

    if (plan) {
      // Continue the interrupted reorganisation without blocking listen().
      // A client POST /reclaim joins this same promise instead of getting 409.
      this.gcRunning = true;
      this.gcPromise = this.runReclaimCycle(plan).finally(() => {
        this.gcRunning = false;
        this.gcPromise = null;
      });
      // The background cycle has no HTTP caller; never let a failure crash the
      // process. A later POST /reclaim starts a fresh cycle from current refs.
      this.gcPromise.catch((err) => {
        console.error("interrupted reorganisation resume failed:", err);
      });
    }
  }

  async close(): Promise<void> {
    await this.segments.closeAll();
  }

  /**
   * Persist state. The active GC plan is always carried along so chunk
   * confirmations / publishes arriving mid-cycle never wipe the resume log.
   * `liveOverride` lets the GC switch commit the exact reference-based set.
   */
  private persist(liveOverride?: number[]): Promise<void> {
    const live =
      liveOverride ?? this.segments.liveIds().filter((id) => !this.segments.get(id).unlinked);
    const data = Manifest.toData(
      this.uploads,
      this.versions,
      this.deletions,
      live,
      this.nextUploadSeq,
      this.nextVersionSeq,
      this.nextSegmentId,
      this.gcPlan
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
      await this.persist();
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
   * Chunks may arrive out of order (e.g. a short tail confirmed before the body).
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
      await this.ensureWritableNormalSegment(data.length);
      const { seg, offset } = this.segments.allocate(data.length, "normal");
      const ref: ChunkRef = { state: "upload", seg: seg.id, offset, sha, len: data.length };
      await this.segments.writeAt(seg.id, offset, data);
      u.chunks.set(index, ref);
      await this.persist();
      return { index, sha, duplicated: false };
    });
  }

  private async ensureWritableNormalSegment(len: number): Promise<void> {
    if (this.segments.hasRoom(len, "normal")) return;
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
      await this.persist();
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
        return this.segments.readHeld(this.segments.get(ref.seg), ref.offset, ref.len);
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
      await this.persist();
      return { deleted: true };
    });
  }

  isDeleted(objectId: string, version: number): boolean {
    return this.deletions.has(Manifest.vkey(objectId, version));
  }

  // ---- online, crash-resumable space reclamation --------------------------

  isGcRunning(): boolean {
    return this.gcRunning;
  }

  gcPhase(): string | null {
    return this.gcPlan?.phase ?? (this.gcRunning ? "finishing" : null);
  }

  /**
   * Run (or join the running) online compaction.
   *
   * A cycle snapshots every live chunk reference, copies reachable bytes into
   * fresh densely-packed GC segments, and persists a resumable plan after each
   * copied chunk. Phase 2 is one critical section that remaps references,
   * atomically commits the manifest (plan cleared) and unlinks superseded
   * segment files. A hard kill at any point leaves a state that `open()`
   * resumes automatically; calling POST /reclaim after restart joins it.
   *
   * Concurrent uploads and downloads keep working: source reads happen outside
   * the lock, and normal writes use a separate segment pool from GC destinations.
   */
  async reclaim(): Promise<ReclaimResult> {
    if (this.gcRunning && this.gcPromise) return this.gcPromise;
    if (this.gcRunning) throw new ConflictError("reclaim already running");
    this.gcRunning = true;
    const promise = this.runReclaimCycle(null).finally(() => {
      this.gcRunning = false;
      this.gcPromise = null;
    });
    this.gcPromise = promise;
    return promise;
  }

  private snapshotEntries(): GcEntry[] {
    const entries: GcEntry[] = [];
    for (const u of this.uploads.values()) {
      for (const [index, ref] of [...u.chunks.entries()].sort((a, b) => a[0] - b[0])) {
        entries.push({ kind: "upload", uploadId: u.uploadId, index, src: { ...ref } });
      }
    }
    for (const v of this.versions.values()) {
      v.chunks.forEach((ref, index) => {
        entries.push({ kind: "version", objectId: v.objectId, version: v.version, index, src: { ...ref } });
      });
    }
    return entries;
  }

  private locateEntry(e: GcEntry): ChunkRef | undefined {
    if (e.kind === "upload") {
      return this.uploads.get(e.uploadId!)?.chunks.get(e.index);
    }
    const v = this.versions.get(Manifest.vkey(e.objectId!, e.version!));
    return v?.chunks[e.index];
  }

  private applyEntry(e: GcEntry, dst: ChunkRef): void {
    if (e.kind === "upload") {
      const u = this.uploads.get(e.uploadId!);
      if (u) u.chunks.set(e.index, { ...dst });
      return;
    }
    const v = this.versions.get(Manifest.vkey(e.objectId!, e.version!));
    if (v) v.chunks[e.index] = { ...dst };
  }

  private async ensureGcSpace(len: number, plan: GcState): Promise<void> {
    // Only the cycle's own destination segments may absorb records; when none
    // fits, create a brand-new segment (never reuse live GC segments from a
    // previous/completed cycle).
    if (this.segments.hasRoomIn(plan.destSegs, len)) return;
    const id = this.nextSegmentId++;
    await this.segments.addGcSegment(id);
    plan.destSegs.push(id);
  }

  private async runReclaimCycle(resumePlan: GcState | null): Promise<ReclaimResult> {
    const plan: GcState = resumePlan ?? {
      cycleId: `gc-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
      phase: "copy",
      destSegs: [],
      entries: this.snapshotEntries(),
      startedAt: Date.now()
    };
    this.gcPlan = plan;
    if (!resumePlan) await this.persist(); // durable plan before any copy

    // Reuse destinations already copied by a pre-crash run.
    const copied = new Map<string, ChunkRef>();
    for (const e of plan.entries) if (e.dst) copied.set(locKey(e.src), e.dst);

    let moved = 0;
    for (const entry of plan.entries) {
      if (entry.dst) {
        const seg = this.segments.has(entry.dst.seg) ? this.segments.get(entry.dst.seg) : undefined;
        if (!seg || entry.dst.offset + entry.dst.len > seg.length) delete entry.dst;
      }
      if (!entry.dst) {
        const shared = copied.get(locKey(entry.src));
        if (shared) {
          // Two snapshot entries shared one physical source record.
          entry.dst = { ...shared };
          continue;
        }
        // Read source bytes OUTSIDE the global lock: readAt only takes a segment
        // hold and touches no shared state. This avoids deadlocking against a
        // concurrently suspended download holding segments.
        const data = await this.segments.readAt(entry.src.seg, entry.src.offset, entry.src.len);

        await this.withLock(async () => {
          await this.ensureGcSpace(entry.src.len, plan);
          const { seg, offset } = this.segments.allocateFrom(plan.destSegs, entry.src.len);
          await this.segments.writeAt(seg.id, offset, data);
          const dst: ChunkRef = {
            state: entry.src.state,
            seg: seg.id,
            offset,
            sha: entry.src.sha,
            len: entry.src.len
          };
          entry.dst = dst;
          if (!plan.destSegs.includes(seg.id)) plan.destSegs.push(seg.id);
          copied.set(locKey(entry.src), dst);
          // Durable progress: a kill here resumes from the next entry.
          await this.persist();
          const gcDelayMs = Number(process.env.GC_COPY_DELAY_MS ?? 0);
          if (gcDelayMs > 0) await new Promise((r) => setTimeout(r, gcDelayMs));
        });
        moved++;
      }
    }

    // ---- drain pass -------------------------------------------------------
    // Fold in every live reference that appeared AFTER the cycle snapshot
    // (chunks confirmed while copying — e.g. the tail-first concurrent upload
    // whose body is still pending). Without this, the segment holding such a
    // late chunk would be kept whole (with dead bytes from the old packing),
    // which can break the tight post-reorganisation byte budget.
    const current = this.snapshotEntries();
    for (const ce of current) {
      const key = locKey(ce.src);
      if (copied.has(key)) continue;
      const data = await this.segments.readAt(ce.src.seg, ce.src.offset, ce.src.len);
      await this.withLock(async () => {
        await this.ensureGcSpace(ce.src.len, plan);
        const { seg, offset } = this.segments.allocateFrom(plan.destSegs, ce.src.len);
        await this.segments.writeAt(seg.id, offset, data);
        const dst: ChunkRef = {
          state: ce.src.state,
          seg: seg.id,
          offset,
          sha: ce.src.sha,
          len: ce.src.len
        };
        if (!plan.destSegs.includes(seg.id)) plan.destSegs.push(seg.id);
        copied.set(key, dst);
        // Persist so newly created destination ids survive a kill in this window.
        await this.persist();
        const gcDelayMs = Number(process.env.GC_COPY_DELAY_MS ?? 0);
        if (gcDelayMs > 0) await new Promise((r) => setTimeout(r, gcDelayMs));
      });
      moved++;
    }

    // ---- phase 2: atomic switch -----------------------------------------
    const unlinked: number[] = [];
    await this.withLock(async () => {
      // Remap the CURRENT live references (snapshot + drained late chunks).
      for (const entry of current) {
        const cur = this.locateEntry(entry);
        const dst = copied.get(locKey(entry.src));
        // Only remap references that still point at the exact source record.
        if (cur && dst && cur.seg === entry.src.seg && cur.offset === entry.src.offset) {
          this.applyEntry(entry, dst);
        }
      }

      const liveSegSet = new Set<number>();
      for (const u of this.uploads.values()) for (const r of u.chunks.values()) liveSegSet.add(r.seg);
      for (const v of this.versions.values()) for (const r of v.chunks) liveSegSet.add(r.seg);
      for (const id of plan.destSegs) liveSegSet.add(id);

      // The manifest commit is the linearization point: refs now point at the
      // compact segments and the resume plan is cleared atomically.
      plan.phase = "switch";
      this.gcPlan = null;
      await this.persist([...liveSegSet].sort((a, b) => a - b));

      // Unlink every superseded segment. Files still held by an in-flight
      // download stay open and byte-counted until that download finishes.
      for (const id of this.segments.liveIds().sort((a, b) => a - b)) {
        if (!liveSegSet.has(id)) {
          await this.segments.unlink(id);
          unlinked.push(id);
        }
      }
    });

    return { movedChunks: moved, unlinkedSegments: unlinked, resumed: resumePlan !== null };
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
