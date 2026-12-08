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
// Byte-packed segments hold small interval overlays (e.g. 4 KiB patches)
// densely: extents are appended at real byte offsets instead of occupying a
// whole 256 KiB chunk slot, which keeps eight 4 KiB derivatives of an 8 MiB
// original inside the 9 MiB storage budget.
export const BYTE_SEGMENT_CAPACITY = 1024 * 1024; // 1 MiB of interval bytes per segment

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
  /**
   * True when this chunk ref is already the authoritative full chunk bytes
   * (e.g. a derived publish materialised a whole-chunk interval override);
   * download assembly must not apply inherited overlays on top of it.
   */
  full?: boolean;
}

/**
 * A physical location of a byte interval (an overlay patch) inside a
 * byte-packed segment. `pos` is the dense byte offset of the extent.
 */
export interface IntervalRef {
  /** global start offset inside the object image */
  offset: number;
  /** interval length in bytes */
  len: number;
  /** segment file id (byte-packed, filename is seg-<id>.dat) */
  seg: number;
  /** dense byte position inside the segment file */
  pos: number;
  /** sha256 hex of the interval payload */
  sha: string;
}

/** Stable map key for an interval extent within one upload/version. */
export function intervalKey(offset: number, len: number): string {
  return `${offset}:${len}`;
}

export interface UploadRec {
  uploadId: string;
  objectId: string;
  version: number;
  /** map: chunk index -> physical ref. Presence of an index means confirmed. */
  chunks: Map<number, ChunkRef>;
  /** total object size in bytes, fixed when the upload is created */
  size: number;
  /** total chunk count for this object (ceil(size / CHUNK_SIZE)) */
  totalChunks: number;
  createdAt: number;
  /** true for a derived (interval-overlay) upload anchored to a published version */
  derived?: boolean;
  /** base published version this derived upload inherits from */
  baseVersion?: number;
  /**
   * Frozen snapshot of the base version's dense chunk refs at creation.
   * Uncovered logical chunks inherit these bytes; the snapshot keeps the
   * derivation publishable even after the base version is deleted.
   */
  baseChunks?: ChunkRef[];
  /** Overlay extents already present in the base version (chained derivation). */
  baseOverlays?: IntervalRef[];
  /**
   * Confirmed interval overrides submitted for this derived upload, keyed by
   * intervalKey(offset, len). Only these byte ranges are uploaded by the client.
   */
  intervals: Map<string, IntervalRef>;
}

export interface VersionRec {
  objectId: string;
  version: number;
  size: number;
  /** dense, index = chunk index; base/inherited chunks or materialised overrides */
  chunks: ChunkRef[];
  publishedAt: number;
  /** id of the upload that produced this version, for idempotent completion */
  uploadId: string;
  /** true when produced by a derived upload */
  derived?: boolean;
  /** base version id for derived versions */
  baseVersion?: number;
  /**
   * Ordered byte-interval overlays applied on top of `chunks` at read time.
   * Later overlapping extents win; extents are non-overlapping within one
   * upload but inherited base overlays may be re-patched by new ones.
   */
  overlays?: IntervalRef[];
  /**
   * Chunk indices whose `chunks[i]` ref is already the final full chunk
   * (whole-chunk interval override materialised at publish); overlay
   * assembly skips these indices.
   */
  replacedChunks?: number[];
}

export interface DeletedVersion {
  objectId: string;
  version: number;
  deletedAt: number;
}

/** Serialised upload shape written to manifest.json. */
export interface UploadData {
  uploadId: string;
  objectId: string;
  version: number;
  size: number;
  totalChunks: number;
  createdAt: number;
  derived?: boolean;
  baseVersion?: number;
  baseChunks?: ChunkRef[];
  baseOverlays?: IntervalRef[];
  chunks: Array<[number, ChunkRef]>;
  intervals: IntervalRef[];
}

/** Serialised shape written to manifest.json. */
export interface ManifestData {
  format: 1;
  nextUploadSeq: number;
  nextVersionSeq: number;
  nextSegmentId: number;
  /** segment ids that may still be opened (linked or held by in-flight I/O) */
  liveSegments: number[];
  /**
   * Ids of byte-packed interval segments (the rest of liveSegments are
   * fixed-slot chunk segments). Lets recovery reconstruct dense cursors.
   */
  byteSegments: number[];
  uploads: UploadData[];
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
  heldUnlinkedFiles: number;
}
