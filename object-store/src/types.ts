// Shared on-disk and in-memory data model.

export const CHUNK_SIZE = 256 * 1024; // 256 KiB
// Normal write segments hold 10 chunks. Chunks are packed densely by their real
// length (a short final tail occupies only its own bytes), so a segment's file
// length is the sum of the payloads packed into it (at most 2.5 MiB when every
// chunk is a full 256 KiB block). The initial 64 MiB acceptance data set then
// uses 26 segment files (+ manifest), inside the 32-file ceiling.
export const SEGMENT_CAPACITY = 10 * CHUNK_SIZE; // 2.5 MiB max for full chunks
export const CHUNKS_PER_SEGMENT = 10;
// Reclamation compacts live data into smaller chunk-count segments so that
// bytes temporarily pinned by a paused download stay within tight budgets.
export const GC_SEGMENT_CAPACITY = 2 * 1024 * 1024; // 2 MiB for full chunks
export const GC_CHUNKS_PER_SEGMENT = 8;

export type RefState = "upload" | "version";

/** A physical location of one chunk inside a segment file (dense byte offset). */
export interface ChunkRef {
  state: RefState;
  /** segment file id (filename is seg-<id>.dat) */
  seg: number;
  /** byte offset of the chunk payload inside the segment (back-to-back packing) */
  off: number;
  /** sha256 hex of the chunk payload */
  sha: string;
  /** payload length in bytes (<= CHUNK_SIZE) */
  len: number;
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
  heldUnlinkedFiles: number;
}
