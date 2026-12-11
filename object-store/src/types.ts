// Shared on-disk and in-memory data model.

export const CHUNK_SIZE = 256 * 1024; // 256 KiB
// Normal write segments hold 10 chunks (2.5 MiB). The initial 64 MiB
// acceptance data set then uses 26 segment files (+ manifest), inside the
// 32-file ceiling, while a paused download pins at most a few small segments.
export const SEGMENT_CAPACITY = 10 * CHUNK_SIZE; // 2.5 MiB = 10 chunks
export const CHUNKS_PER_SEGMENT = SEGMENT_CAPACITY / CHUNK_SIZE; // 10
// Reclamation compacts live data into smaller, densely-grown segments so that
// bytes temporarily pinned by a paused download stay within the 24 MiB budget.
export const GC_SEGMENT_CAPACITY = 2 * 1024 * 1024; // 2 MiB = 8 chunks
export const GC_CHUNKS_PER_SEGMENT = GC_SEGMENT_CAPACITY / CHUNK_SIZE; // 8

export type RefState = "upload" | "version";

/** A physical location of one chunk inside a segment file. */
export interface ChunkRef {
  state: RefState;
  /** segment file id (filename is seg-<id>.dat) */
  seg: number;
  /** chunk index inside the segment (0..CHUNKS_PER_SEGMENT-1) */
  slot: number;
  /** sha256 hex of the chunk payload */
  sha: string;
  /** payload length in bytes (<= CHUNK_SIZE) */
  len: number;
}

/**
 * A physical location of an arbitrary byte-range request payload. Unlike a
 * ChunkRef, it is addressed by a byte offset inside a segment file and may be
 * any length. A byte-range request is spooled to disk and only renamed into a
 * segment after the complete request has passed conflict validation.
 */
export interface ByteRef {
  state: RefState;
  seg: number;
  /** byte offset inside seg-<id>.dat */
  offset: number;
  /** payload length in bytes */
  len: number;
  /** sha256 hex of the request payload */
  sha: string;
}

/** One confirmed byte interval and the immutable request payload backing it. */
export interface ByteRangeRec {
  /** inclusive start offset in the logical object */
  start: number;
  /** exclusive end offset in the logical object */
  end: number;
  /** sha256 hex of the request payload */
  sha: string;
  ref: ByteRef;
}

export type SegmentKind = "chunk" | "blob";

export interface UploadRec {
  uploadId: string;
  objectId: string;
  version: number;
  /** map: chunk index -> physical ref. Presence of an index means confirmed. */
  chunks: Map<number, ChunkRef>;
  /** arbitrary byte-position writes confirmed by the byte-range API */
  byteRanges: ByteRangeRec[];
  /** total object size in bytes, fixed when the upload is created */
  size: number;
  /** total chunk count for this object (ceil(size / CHUNK_SIZE)) */
  totalChunks: number;
  createdAt: number;
}

export interface VersionRec {
  objectId: string;
  version: number;
  size: number;
  chunks: ChunkRef[]; // dense, index = chunk index
  publishedAt: number;
  /** id of the upload that produced this version, for idempotent completion */
  uploadId: string;
}

export interface DeletedVersion {
  objectId: string;
  version: number;
  deletedAt: number;
}

/** Serialised shape written to manifest.json. */
export interface ManifestData {
  format: 1;
  nextUploadSeq: number;
  nextVersionSeq: number;
  nextSegmentId: number;
  /** segment ids that may still be opened (linked or held by in-flight I/O) */
  liveSegments: number[];
  uploads: Array<Omit<UploadRec, "chunks"> & { chunks: Array<[number, ChunkRef]> }>;
  versions: VersionRec[];
  deletions: DeletedVersion[];
  /**
   * gc state. When present, a GC cycle was in progress when the manifest was
   * last persisted; on restart it is discarded (its unreferenced temp segment
   * files are removed) because the canonical refs still point at old segments.
   */
  gc: GcState | null;
}

export interface GcState {
  /** segment ids created by this GC cycle (gc-N-*.dat then renamed seg-*.dat) */
  tempSegments: number[];
  /** old segment ids that have been unlinked already */
  unlinked: number[];
  /** old segment ids still linked and eligible for unlink after switch */
  oldSegments: number[];
  startedAt: number;
}

export interface StoreStats {
  fileCount: number;
  totalBytes: number;
  segmentBytes: number;
  manifestBytes: number;
  /** bytes in transient spool files and other non-segment data files */
  otherBytes: number;
  heldUnlinkedFiles: number;
}
