// Shared on-disk and in-memory data model.

export const CHUNK_SIZE = 256 * 1024; // 256 KiB: upload confirmation / resume unit
/**
 * Dense segment cap in bytes. Chunks are packed back-to-back at byte offsets,
 * so a short tail (17/65/129/193 KiB) occupies only its real length instead
 * of a whole fixed 256 KiB slot. 2.5 MiB is exactly ten full chunks, which also
 * keeps the original 128 x 512 KiB acceptance set at 26 segment files.
 */
export const SEGMENT_MAX_BYTES = 10 * CHUNK_SIZE; // 2.5 MiB

export type RefState = "upload" | "version";
export type SegmentKind = "normal" | "gc";

/**
 * A physical location of one chunk inside a segment file. Unlike the earlier
 * fixed-slot layout, `offset` is a dense byte offset and `len` is the chunk's
 * real payload length (the last chunk of an object may be short).
 */
export interface ChunkRef {
  state: RefState;
  /** segment file id (filename is seg-<id>.dat) */
  seg: number;
  /** dense byte offset of this chunk inside the segment */
  offset: number;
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

/**
 * One snapshot entry of a reclamation cycle. The source location is fixed at
 * snapshot time; `dst` is filled in (and the plan persisted) as each chunk is
 * copied durably, which makes an interrupted cycle resumable after SIGKILL.
 */
export interface GcEntry {
  /** which live reference the switch must remap */
  kind: "version" | "upload";
  objectId?: string;
  version?: number;
  uploadId?: string;
  /** chunk index inside the version/upload */
  index: number;
  /** immutable source location captured by the snapshot */
  src: ChunkRef;
  /** compact destination, present once copied and fsync+manifest durable */
  dst?: ChunkRef;
}

/**
 * Durable, crash-resumable reorganisation plan stored in manifest.json.
 *
 * - phase "copy": some entries may already carry `dst`; on restart those copies
 *   are reused and the rest are copied.
 * - phase "switch": the manifest commit that remaps every live reference has
 *   happened with `gc` cleared (the plan object itself is not persisted in
 *   phase "switch" anymore); this phase value is only used in-memory/transient.
 */
export interface GcState {
  cycleId: string;
  phase: "copy" | "switch";
  /** segment ids created as destinations by this cycle */
  destSegs: number[];
  entries: GcEntry[];
  startedAt: number;
}

/** Serialised shape written to manifest.json. */
export interface ManifestData {
  format: 1;
  nextUploadSeq: number;
  nextVersionSeq: number;
  nextSegmentId: number;
  /** segment ids that the manifest considers part of the live store */
  liveSegments: number[];
  uploads: Array<Omit<UploadRec, "chunks"> & { chunks: Array<[number, ChunkRef]> }>;
  versions: VersionRec[];
  deletions: DeletedVersion[];
  /** active resumable reclamation plan; null when no cycle is in flight */
  gc: GcState | null;
}

export interface StoreStats {
  fileCount: number;
  totalBytes: number;
  segmentBytes: number;
  manifestBytes: number;
  heldUnlinkedFiles: number;
}
