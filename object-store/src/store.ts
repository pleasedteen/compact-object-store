import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import path from "node:path";
import { Manifest } from "./manifest.js";
import { SegmentManager, fsyncDir } from "./segments.js";
import type { SpooledBody } from "./spool.js";
import {
  CHUNK_SIZE,
  CHUNKS_PER_SEGMENT,
  GC_CHUNKS_PER_SEGMENT,
  type ByteRangeRec,
  type ByteRef,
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

export interface ByteInterval {
  start: number;
  end: number;
}

export interface UploadStatus {
  uploadId: string;
  objectId: string;
  version: number;
  size: number;
  chunkSize: number;
  totalChunks: number;
  /** number of leading fixed chunks confirmed through the chunk API */
  contiguousChunks: number;
  /** exact leading contiguous byte count across both chunk and byte-range writes */
  confirmedBytes: number;
  /** exact leading contiguous byte count (alias of confirmedBytes) */
  contiguousBytes: number;
  /** exact byte offset a byte-position client should resume from */
  confirmedOffset: number;
  /** all merged confirmed byte intervals, including out-of-order ranges */
  confirmedRanges: ByteInterval[];
  /** alias used by callers that prefer the byte-range terminology */
  confirmedByteRanges: ByteInterval[];
  /** union size of all confirmed intervals (may exceed contiguousBytes) */
  confirmedByteCount: number;
  confirmedIndices: number[];
  complete: boolean;
}

export interface ByteRangePutResult {
  uploadId: string;
  offset: number;
  start: number;
  end: number;
  length: number;
  bytes: number;
  sha: string;
  sha256: string;
  duplicated: boolean;
  confirmedBytes: number;
  confirmedOffset: number;
  confirmedRanges: ByteInterval[];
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

interface CoverageSource extends ByteInterval {
  kind: "chunk" | "byte";
  chunk?: ChunkRef;
  byteRange?: ByteRangeRec;
}

const COMPARE_BLOCK = 256 * 1024;

export class ObjectStore {
  readonly dataDir: string;
  private readonly segDir: string;
  readonly spoolDir: string;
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
    this.spoolDir = path.join(this.dataDir, "spool");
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
    // Any spool file belongs to a request whose full body had not committed
    // before the previous process exited. Remove it before recovery so a hard
    // kill can never expose an incomplete request as confirmed data.
    await fs.rm(this.spoolDir, { recursive: true, force: true });
    await fs.mkdir(this.spoolDir, { recursive: true });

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

      const blobSegmentIds = new Set<number>();
      for (const u of this.uploads.values()) {
        for (const r of u.byteRanges) blobSegmentIds.add(r.ref.seg);
      }

      const known = new Set(loaded.liveSegments);
      for (const id of [...known].sort((a, b) => a - b)) {
        await this.segments.openExisting(id, { kind: blobSegmentIds.has(id) ? "blob" : "chunk" });
      }
      // Defensive: drop confirmed refs whose bytes cannot possibly be on disk
      // (a torn tail beyond the segment length). Normal fsync ordering prevents
      // this; the check makes recovery self-healing regardless.
      let recoveryChanged = false;
      for (const u of this.uploads.values()) {
        for (const [idx, ref] of [...u.chunks]) {
          const seg = this.segments.has(ref.seg) ? this.segments.get(ref.seg) : undefined;
          const neededEnd = ref.slot * CHUNK_SIZE + ref.len;
          if (!seg || neededEnd > seg.length) {
            u.chunks.delete(idx);
            recoveryChanged = true;
          }
        }
        const validRanges: ByteRangeRec[] = [];
        for (const range of u.byteRanges) {
          const seg = this.segments.has(range.ref.seg) ? this.segments.get(range.ref.seg) : undefined;
          const neededEnd = range.ref.offset + range.ref.len;
          if (seg && range.ref.offset >= 0 && range.ref.len > 0 && neededEnd <= seg.length) {
            validRanges.push(range);
          } else {
            recoveryChanged = true;
          }
        }
        if (validRanges.length !== u.byteRanges.length) u.byteRanges = validRanges;
      }
      await this.segments.removeUnknownFiles(known);
      if (staleGc || recoveryChanged) await this.persist(null);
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
        byteRanges: [],
        createdAt: Date.now()
      };
      this.uploads.set(uploadId, rec);
      await this.persist(null);
      return { uploadId, version, totalChunks };
    });
  }

  getUploadStatus(uploadId: string): UploadStatus {
    const completedStatus = (v: VersionRec): UploadStatus => ({
      uploadId,
      objectId: v.objectId,
      version: v.version,
      size: v.size,
      chunkSize: CHUNK_SIZE,
      totalChunks: v.chunks.length,
      contiguousChunks: v.chunks.length,
      confirmedBytes: v.size,
      contiguousBytes: v.size,
      confirmedOffset: v.size,
      confirmedRanges: [{ start: 0, end: v.size }],
      confirmedByteRanges: [{ start: 0, end: v.size }],
      confirmedByteCount: v.size,
      confirmedIndices: v.chunks.map((_, i) => i),
      complete: true
    });

    const u = this.uploads.get(uploadId);
    if (!u) {
      // Already completed: report a fully confirmed, complete upload.
      const vkey = this.byUploadId.get(uploadId);
      if (vkey) {
        const v = this.versions.get(vkey);
        if (v) return completedStatus(v);
      }
      throw new NotFoundError(`unknown upload ${uploadId}`);
    }

    const sources = this.coverageSources(u);
    const ranges = this.mergeCoverage(sources);
    const confirmedByteCount = ranges.reduce((sum, [start, end]) => sum + (end - start), 0);
    let contiguousBytes = 0;
    if (ranges.length > 0 && ranges[0]![0] === 0) contiguousBytes = ranges[0]![1];

    let contiguousChunks = 0;
    while (u.chunks.has(contiguousChunks)) contiguousChunks++;

    return {
      uploadId,
      objectId: u.objectId,
      version: u.version,
      size: u.size,
      chunkSize: CHUNK_SIZE,
      totalChunks: u.totalChunks,
      contiguousChunks,
      confirmedBytes: contiguousBytes,
      contiguousBytes,
      confirmedOffset: contiguousBytes,
      confirmedRanges: ranges.map(([start, end]) => ({ start, end })),
      confirmedByteRanges: ranges.map(([start, end]) => ({ start, end })),
      confirmedByteCount,
      confirmedIndices: [...u.chunks.keys()].sort((a, b) => a - b),
      complete: false
    };
  }

  // ---- byte-position ranges ----------------------------------------------

  private coverageSources(u: UploadRec): CoverageSource[] {
    const sources: CoverageSource[] = [];
    for (const [index, ref] of u.chunks) {
      const start = index * CHUNK_SIZE;
      sources.push({ kind: "chunk", start, end: start + ref.len, chunk: ref });
    }
    for (const range of u.byteRanges) {
      sources.push({ kind: "byte", start: range.start, end: range.end, byteRange: range });
    }
    return sources.sort((a, b) => a.start - b.start || a.end - b.end);
  }

  /** Merge overlapping and adjacent confirmed intervals into disjoint ranges. */
  private mergeCoverage(sources: CoverageSource[]): Array<[number, number]> {
    const intervals = sources
      .map((s) => [s.start, s.end] as [number, number])
      .filter(([start, end]) => Number.isInteger(start) && Number.isInteger(end) && end > start)
      .sort((a, b) => a[0] - b[0] || a[1] - b[1]);
    const merged: Array<[number, number]> = [];
    for (const interval of intervals) {
      const last = merged[merged.length - 1];
      if (last && interval[0] <= last[1]) {
        if (interval[1] > last[1]) last[1] = interval[1];
      } else {
        merged.push([interval[0], interval[1]]);
      }
    }
    return merged;
  }

  private async readConfirmedSlice(
    u: UploadRec,
    start: number,
    len: number,
    sources: CoverageSource[] = this.coverageSources(u)
  ): Promise<Buffer> {
    const out = Buffer.allocUnsafe(len);
    let done = 0;
    let pos = start;
    while (done < len) {
      const source = sources.find((s) => s.start <= pos && pos < s.end);
      if (!source) throw new Error(`internal error: no confirmed bytes at offset ${pos}`);
      const take = Math.min(len - done, source.end - pos);
      let part: Buffer;
      if (source.kind === "chunk" && source.chunk) {
        const whole = await this.segments.readAt(source.chunk.seg, source.chunk.slot, source.chunk.len);
        const local = pos - source.start;
        part = whole.subarray(local, local + take);
      } else if (source.byteRange) {
        const ref = source.byteRange.ref;
        part = await this.segments.readByteAt(ref.seg, ref.offset + (pos - source.start), take);
      } else {
        throw new Error("internal error: invalid coverage source");
      }
      part.copy(out, done);
      done += take;
      pos += take;
    }
    return out;
  }

  /**
   * Compare a complete in-memory chunk against every byte already confirmed by
   * byte-range writes. This keeps the legacy chunk client and the byte-position
   * client mutually conflict-aware on the same upload.
   */
  private async assertBufferMatchesCoverage(u: UploadRec, start: number, data: Buffer): Promise<void> {
    const sources = this.coverageSources(u);
    for (const [rangeStart, rangeEnd] of this.mergeCoverage(sources)) {
      const overlapStart = Math.max(start, rangeStart);
      const overlapEnd = Math.min(start + data.length, rangeEnd);
      if (overlapStart >= overlapEnd) continue;
      const expected = await this.readConfirmedSlice(u, overlapStart, overlapEnd - overlapStart, sources);
      const actual = data.subarray(overlapStart - start, overlapEnd - start);
      if (!expected.equals(actual)) {
        throw new ConflictError(`chunk at byte offset ${start} conflicts with confirmed bytes at ${overlapStart}`);
      }
    }
  }

  /**
   * Validate a fully spooled byte-range request against confirmed coverage.
   * Overlapping bytes must be identical; one conflicting final byte fails the
   * entire request before any new range or manifest state is committed.
   */
  private async validateSpooledRange(
    u: UploadRec,
    start: number,
    spoolPath: string,
    length: number
  ): Promise<{ fullyCovered: boolean }> {
    const sources = this.coverageSources(u);
    const merged = this.mergeCoverage(sources);
    const spool = await fs.open(spoolPath, "r");
    let coveredBytes = 0;
    try {
      for (const [rangeStart, rangeEnd] of merged) {
        const overlapStart = Math.max(start, rangeStart);
        const overlapEnd = Math.min(start + length, rangeEnd);
        if (overlapStart >= overlapEnd) continue;
        coveredBytes += overlapEnd - overlapStart;

        for (let pos = overlapStart; pos < overlapEnd; ) {
          const blockLen = Math.min(COMPARE_BLOCK, overlapEnd - pos);
          const expected = await this.readConfirmedSlice(u, pos, blockLen, sources);
          const actual = Buffer.allocUnsafe(blockLen);
          let readOffset = 0;
          const fileOffset = pos - start;
          while (readOffset < blockLen) {
            const { bytesRead } = await spool.read(
              actual,
              readOffset,
              blockLen - readOffset,
              fileOffset + readOffset
            );
            if (bytesRead === 0) throw new Error("unexpected EOF while validating spooled byte range");
            readOffset += bytesRead;
          }
          if (!expected.equals(actual)) {
            throw new ConflictError(
              `byte range [${start}, ${start + length}) conflicts with confirmed bytes at offset ${pos}`
            );
          }
          pos += blockLen;
        }
      }
    } finally {
      await spool.close();
    }
    return { fullyCovered: coveredBytes === length };
  }

  /**
   * Commit one arbitrary byte-position range. The request body has already been
   * streamed to a spool file so concurrent large requests do not consume RSS.
   * Validation and commit happen in the global write critical section.
   */
  async putByteRange(
    uploadId: string,
    offset: number,
    body: SpooledBody
  ): Promise<ByteRangePutResult> {
    if (!Number.isSafeInteger(offset) || offset < 0) throw new BadRequestError("invalid byte offset");
    if (!Number.isSafeInteger(body.size) || body.size <= 0) throw new BadRequestError("byte range body must not be empty");
    const length = body.size;
    const end = offset + length;
    if (!Number.isSafeInteger(end)) throw new BadRequestError("byte offset overflow");

    return this.withLock(async () => {
      const u = this.uploads.get(uploadId);
      if (!u) {
        if (this.byUploadId.has(uploadId)) throw new BadRequestError("upload already completed");
        throw new NotFoundError(`unknown upload ${uploadId}`);
      }
      if (end > u.size) {
        throw new BadRequestError(`byte range [${offset}, ${end}) exceeds upload size ${u.size}`);
      }

      let renamed = false;
      let destination = "";
      try {
        const { fullyCovered } = await this.validateSpooledRange(u, offset, body.path, length);
        if (fullyCovered) {
          // A retry of bytes already present (possibly assembled from several
          // earlier ranges) is idempotent and adds no duplicate extent.
          await fs.unlink(body.path).catch(() => {});
          const status = this.getUploadStatus(uploadId);
          return {
            uploadId,
            offset,
            start: offset,
            end,
            length,
            bytes: length,
            sha: body.sha,
            sha256: body.sha,
            duplicated: true,
            confirmedBytes: status.confirmedBytes,
            confirmedOffset: status.confirmedOffset,
            confirmedRanges: status.confirmedRanges
          };
        }

        const segId = this.nextSegmentId++;
        destination = this.segments.segPath(segId);
        await fs.rename(body.path, destination);
        renamed = true;
        await fsyncDir(this.segDir);
        await fsyncDir(this.spoolDir);
        await this.segments.openExisting(segId, { kind: "blob" });

        const ref: ByteRef = { state: "upload", seg: segId, offset: 0, len: length, sha: body.sha };
        const range: ByteRangeRec = { start: offset, end, sha: body.sha, ref };
        u.byteRanges.push(range);
        await this.persist(null);

        const status = this.getUploadStatus(uploadId);
        return {
          uploadId,
          offset,
          start: offset,
          end,
          length,
          bytes: length,
          sha: body.sha,
          sha256: body.sha,
          duplicated: false,
          confirmedBytes: status.confirmedBytes,
          confirmedOffset: status.confirmedOffset,
          confirmedRanges: status.confirmedRanges
        };
      } catch (err) {
        if (!renamed) {
          await fs.unlink(body.path).catch(() => {});
        } else if (destination) {
          // The extent was renamed but the manifest transition did not happen.
          // Remove the unreferenced file to keep the data directory self-healing.
          await fs.unlink(destination).catch(() => {});
        }
        throw err;
      }
    });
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
      // A byte-range client may already have confirmed part or all of this
      // fixed chunk. Verify the whole chunk against those bytes before writing.
      await this.assertBufferMatchesCoverage(u, index * CHUNK_SIZE, data);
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
      if (s.kind === "chunk" && !s.unlinked && s.allocCursor < s.capacity) return;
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

      // Completion requires every logical byte to be confirmed by either the
      // legacy fixed-chunk map or arbitrary byte-range records. Byte-only
      // regions are materialized into the same densely packed chunk layout so
      // publication, downloads, GC and crash recovery remain unchanged.
      const coverageSources = this.coverageSources(u);
      const coverage = this.mergeCoverage(coverageSources);
      const fullyCovered =
        u.size === 0 ||
        (coverage.length === 1 && coverage[0]![0] === 0 && coverage[0]![1] === u.size);
      if (!fullyCovered) {
        const missing: number[] = [];
        let cursor = 0;
        for (const [start, end] of coverage) {
          if (start > cursor) missing.push(cursor);
          cursor = Math.max(cursor, end);
        }
        if (cursor < u.size) missing.push(cursor);
        throw new BadRequestError(`upload has unconfirmed bytes near offset ${missing[0] ?? 0}`);
      }

      const chunks: ChunkRef[] = [];
      for (let i = 0; i < u.totalChunks; i++) {
        const existing = u.chunks.get(i);
        if (existing) {
          chunks.push({ ...existing, state: "version" });
          continue;
        }

        const chunkStart = i * CHUNK_SIZE;
        const chunkLen = Math.min(CHUNK_SIZE, u.size - chunkStart);
        const chunk = await this.readConfirmedSlice(u, chunkStart, chunkLen, coverageSources);
        await this.ensureWritableSegment();
        const { seg, slot } = this.segments.allocate();
        const ref: ChunkRef = {
          state: "upload",
          seg: seg.id,
          slot,
          sha: sha256(chunk),
          len: chunkLen
        };
        await this.segments.writeAt(seg.id, slot, chunk);
        u.chunks.set(i, ref);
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
        for (const u of this.uploads.values()) {
          for (const r of u.chunks.values()) liveSegSet.add(r.seg);
          for (const r of u.byteRanges) liveSegSet.add(r.ref.seg);
        }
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

  async stats(): Promise<StoreStats> {
    const { linked, heldUnlinked } = this.segments.spaceUsage();
    let manifestBytes = 0;
    let otherBytes = 0;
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
          const relative = path.relative(this.dataDir, full).split(path.sep).join("/");
          if (name.startsWith("manifest")) {
            manifestBytes += st.size;
          } else if (!/^segments\/seg-\d+\.dat$/.test(relative)) {
            // Segment file bytes are authoritative from SegmentManager, including
            // held-unlinked files. This covers spool files and any other data.
            otherBytes += st.size;
          }
        }
      }
    };
    await walk(this.dataDir);
    const segmentBytes = linked.reduce((a, x) => a + x.bytes, 0);
    const heldBytes = heldUnlinked.reduce((a, x) => a + x.bytes, 0);
    return {
      fileCount: extraFiles + heldUnlinked.length,
      totalBytes: segmentBytes + heldBytes + manifestBytes + otherBytes,
      segmentBytes: segmentBytes + heldBytes,
      manifestBytes,
      otherBytes,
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
