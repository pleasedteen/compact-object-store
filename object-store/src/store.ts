import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import * as fssync from "node:fs";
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

const locKey = (r: ChunkRef): string => `${r.seg}:${r.slot}`;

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
        await this.segments.openExisting(id);
      }
      // Defensive: drop confirmed refs whose bytes cannot possibly be on disk
      // (a torn tail beyond the segment length). Normal fsync ordering prevents
      // this; the check makes recovery self-healing regardless.
      for (const u of this.uploads.values()) {
        for (const [idx, ref] of [...u.chunks]) {
          const seg = this.segments.has(ref.seg) ? this.segments.get(ref.seg) : undefined;
          if (!seg || (ref.slot + 1) * CHUNK_SIZE > seg.length) u.chunks.delete(idx);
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
      if (!s.unlinked && s.allocCursor < s.capacity) return;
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
   * Online compaction.
   *  Phase 1 (no global lock): snapshot every live chunk reference and copy the
   *    reachable bytes into fresh densely packed segments. Concurrent uploads
   *    and downloads keep working; newly confirmed chunks simply are not part
   *    of the snapshot and stay where they are.
   *  Phase 2 (short critical section): remap all references through the copy
   *    map, persist the manifest atomically, then unlink the old segment files.
   *    Files still held by in-flight downloads remain open and byte-identical
   *    until those downloads finish; their length still counts against quota.
   */
  async reclaim(onPhase?: (phase: string) => void): Promise<{ movedChunks: number; unlinkedSegments: number[] }> {
    if (this.gcRunning) throw new ConflictError("reclaim already running");
    this.gcRunning = true;
    try {
      // ---- phase 1: snapshot + copy -------------------------------------
      onPhase?.("snapshot");
      interface SnapshotEntry {
        ref: ChunkRef;
        locate: () => ChunkRef | undefined;
        apply: (newRef: ChunkRef) => void;
      }
      const entries: SnapshotEntry[] = [];
      const oldSegIds = new Set<number>();
      for (const id of this.segments.liveIds()) {
        if (!this.segments.get(id).unlinked) oldSegIds.add(id);
      }
      for (const u of this.uploads.values()) {
        for (const [index, ref] of u.chunks) {
          entries.push({
            ref,
            locate: () => this.uploads.get(u.uploadId)?.chunks.get(index),
            apply: (newRef) => {
              const cur = this.uploads.get(u.uploadId)?.chunks.get(index);
              if (cur && cur.seg === ref.seg && cur.slot === ref.slot) {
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
              if (cur && cur.seg === ref.seg && cur.slot === ref.slot) {
                this.versions.get(Manifest.vkey(v.objectId, v.version))!.chunks[index] = newRef;
              }
            }
          });
        });
      }

      const copyMap = new Map<string, ChunkRef>();
      const destSegs: number[] = [];
      onPhase?.("copy");
      let moved = 0;
      let cursor = { seg: -1, slot: 0 };
      for (const entry of entries) {
        const key = locKey(entry.ref);
        let newRef = copyMap.get(key);
        if (!newRef) {
          // Read source bytes OUTSIDE the global lock: readAt only takes a
          // segment hold and never touches shared state. Keeping it outside the
          // lock prevents a deadlock when a concurrent download is suspended
          // inside its request while holding segments.
          const data = await this.segments.readAt(entry.ref.seg, entry.ref.slot, entry.ref.len);

          // Claim destination space and write under the lock so concurrent
          // chunk puts never race on the same slot.
          const claimed = await this.withLock(async () => {
            if (cursor.seg < 0 || cursor.slot >= GC_CHUNKS_PER_SEGMENT) {
              await this.ensureWritableSegmentGc(destSegs);
              cursor = { seg: destSegs[destSegs.length - 1]!, slot: 0 };
            }
            const segId = cursor.seg;
            const slot = cursor.slot;
            await this.segments.writeAt(segId, slot, data);
            this.segments.markUsed(segId, slot);
            cursor.slot++;
            const gcDelayMs = Number(process.env.GC_COPY_DELAY_MS ?? 0);
            if (gcDelayMs > 0) await new Promise((r) => setTimeout(r, gcDelayMs));
            return { segId, slot, sha: entry.ref.sha, len: entry.ref.len };
          });
          newRef = { state: entry.ref.state, seg: claimed.segId, slot: claimed.slot, sha: claimed.sha, len: claimed.len };
          copyMap.set(key, newRef);
          moved++;
        }
      }

      // ---- phase 2: atomic switch ---------------------------------------
      onPhase?.("switch");
      const unlinked: number[] = [];
      await this.withLock(async () => {
        for (const entry of entries) {
          const cur = entry.locate();
          // Only remap references that still point at the exact snapshot slot.
          if (cur && cur.seg === entry.ref.seg && cur.slot === entry.ref.slot) {
            entry.apply(copyMap.get(locKey(entry.ref))!);
          }
        }
        const liveSegSet = new Set<number>();
        for (const u of this.uploads.values()) for (const r of u.chunks.values()) liveSegSet.add(r.seg);
        for (const v of this.versions.values()) for (const r of v.chunks) liveSegSet.add(r.seg);
        // GC destination segments stay (they hold the compacted live data and
        // the last one is the future write target). Every other linked segment
        // is an old one and gets unlinked — even if an in-flight download still
        // holds it open (its bytes remain counted until that download ends).
        for (const id of destSegs) liveSegSet.add(id);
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
      return { movedChunks: moved, unlinkedSegments: unlinked };
    } finally {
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

  /**
   * Space statistics for one instant.
   *
   * The whole measurement is a synchronous snapshot (recursive directory scan
   * plus fstat of every open segment handle), so no state transition that the
   * event loop can run (chunk extension, manifest temp->rename, segment
   * unlink) can interleave inside the scan. Lengths come from the kernel
   * (stat/fstat), never from cached cursors:
   *  - a segment extended by a completed write but not yet fsynced already has
   *    its grown st_size;
   *  - manifest.json.tmp counted while it coexists with manifest.json (both
   *    manifests);
   *  - a segment whose directory entry was unlinked but is still held open by
   *    a paused download is measured through its fd at its full length and is
   *    counted as heldUnlinkedFiles; once the handle closes it vanishes from
   *    the handle snapshot and from the totals.
   * Handles whose (dev, ino) is still present in the directory scan are
   * counted exactly once via the directory entry; inode identity makes the
   * reconciliation immune to the unlink flag/stat race.
   *
   * Entries that disappear between readdir and stat (a rename/unlink racing
   * the scan) are treated as absent at the snapshot instant instead of making
   * the request fail with 500.
   */
  async stats(): Promise<StoreStats> {
    const files = scanRegularFiles(this.dataDir);
    const handles = this.segments.snapshotHandles();

    const directoryInodes = new Set(files.map((f) => `${f.dev}:${f.ino}`));
    let manifestBytes = 0;
    let segmentDiskBytes = 0;
    for (const f of files) {
      if (f.name.startsWith("manifest")) {
        // manifest.json and the durable-but-not-yet-renamed manifest.json.tmp
        manifestBytes += f.size;
      } else {
        // Every other regular file in the layout is a dense segment file
        // (segments/seg-<id>.dat), measured at its real on-disk length.
        segmentDiskBytes += f.size;
      }
    }

    let heldUnlinkedFiles = 0;
    let heldBytes = 0;
    for (const h of handles) {
      if (!directoryInodes.has(`${h.dev}:${h.ino}`)) {
        heldUnlinkedFiles++;
        heldBytes += h.bytes;
      }
    }

    const segmentBytes = segmentDiskBytes + heldBytes;
    return {
      fileCount: files.length + heldUnlinkedFiles,
      totalBytes: segmentBytes + manifestBytes,
      segmentBytes,
      manifestBytes,
      heldUnlinkedFiles
    };
  }
}

interface DiskFileInfo {
  name: string;
  size: number;
  dev: number;
  ino: number;
}

/** Recursively list regular files with their real stat lengths (sync snapshot). */
function scanRegularFiles(root: string): DiskFileInfo[] {
  const out: DiskFileInfo[] = [];
  const walk = (dir: string): void => {
    let entries: fssync.Dirent[];
    try {
      entries = fssync.readdirSync(dir, { withFileTypes: true });
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "ENOENT") return;
      throw err;
    }
    for (const ent of entries) {
      const full = path.join(dir, ent.name);
      if (ent.isDirectory()) {
        walk(full);
        continue;
      }
      if (!ent.isFile()) continue; // no symlinks are ever created by this store
      try {
        const st = fssync.statSync(full);
        if (st.isFile()) out.push({ name: ent.name, size: st.size, dev: st.dev, ino: st.ino });
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code === "ENOENT" || (err as NodeJS.ErrnoException).code === "ENOTDIR") {
          // Renamed/unlinked between readdir and stat: gone at this instant.
          continue;
        }
        throw err;
      }
    }
  };
  walk(root);
  return out;
}

export function sha256(data: Buffer): string {
  return createHash("sha256").update(data).digest("hex");
}

function assertObjectId(objectId: string): void {
  if (typeof objectId !== "string" || !/^[A-Za-z0-9._-]{1,128}$/.test(objectId)) {
    throw new BadRequestError("invalid objectId");
  }
}
