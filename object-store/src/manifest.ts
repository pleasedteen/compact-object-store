import { promises as fs, existsSync } from "node:fs";
import path from "node:path";
import { fsyncDir } from "./segments.js";
import { maybeManifestRenameHold } from "./faults.js";
import type { GcState, ManifestData, UploadRec, VersionRec } from "./types.js";

/**
 * manifest.json is the single source of truth. Every state transition is made
 * durable by write-to-temp + fsync + atomic rename + fsync(directory) before
 * the corresponding HTTP response is sent.
 */
export class Manifest {
  data: ManifestData;
  readonly path: string;
  private readonly tmpPath: string;
  private readonly dir: string;

  constructor(dataDir: string) {
    this.dir = dataDir;
    this.path = path.join(dataDir, "manifest.json");
    this.tmpPath = path.join(dataDir, "manifest.json.tmp");
    this.data = Manifest.empty();
  }

  static empty(): ManifestData {
    return {
      format: 1,
      nextUploadSeq: 1,
      nextVersionSeq: 1,
      nextSegmentId: 1,
      liveSegments: [],
      uploads: [],
      versions: [],
      deletions: [],
      gc: null
    };
  }

  static toData(
    uploads: Map<string, UploadRec>,
    versions: Map<string, VersionRec>,
    deletions: Map<string, number>,
    liveSegments: number[],
    nextUploadSeq: number,
    nextVersionSeq: number,
    nextSegmentId: number,
    gc: GcState | null
  ): ManifestData {
    return {
      format: 1,
      nextUploadSeq,
      nextVersionSeq,
      nextSegmentId,
      liveSegments,
      uploads: [...uploads.values()].map((u) => ({
        uploadId: u.uploadId,
        objectId: u.objectId,
        version: u.version,
        size: u.size,
        totalChunks: u.totalChunks,
        createdAt: u.createdAt,
        chunks: [...u.chunks.entries()].sort((a, b) => a[0] - b[0])
      })),
      versions: [...versions.values()],
      deletions: [...deletions.entries()].map(([key, deletedAt]) => {
        const [objectId, versionStr] = key.split("@");
        return { objectId: objectId!, version: Number(versionStr), deletedAt };
      }),
      gc
    };
  }

  static fromData(data: ManifestData): {
    uploads: Map<string, UploadRec>;
    versions: Map<string, VersionRec>;
    deletions: Map<string, number>;
  } {
    const uploads = new Map<string, UploadRec>();
    for (const u of data.uploads) {
      uploads.set(u.uploadId, {
        uploadId: u.uploadId,
        objectId: u.objectId,
        version: u.version,
        size: u.size,
        totalChunks: u.totalChunks,
        createdAt: u.createdAt,
        chunks: new Map(u.chunks)
      });
    }
    const versions = new Map<string, VersionRec>();
    for (const v of data.versions) {
      versions.set(Manifest.vkey(v.objectId, v.version), v);
    }
    const deletions = new Map<string, number>();
    for (const d of data.deletions) {
      deletions.set(Manifest.vkey(d.objectId, d.version), d.deletedAt);
    }
    return { uploads, versions, deletions };
  }

  static vkey(objectId: string, version: number): string {
    return `${objectId}@${version}`;
  }

  async load(): Promise<ManifestData | null> {
    try {
      const raw = await fs.readFile(this.path, "utf8");
      const data = JSON.parse(raw) as ManifestData;
      if (data.format !== 1) throw new Error(`unsupported manifest format ${data.format}`);
      this.data = data;
      return data;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === "ENOENT") return null;
      throw err;
    }
  }

  async persist(data: ManifestData): Promise<void> {
    this.data = data;
    const json = JSON.stringify(data);
    const handle = await fs.open(this.tmpPath, "w");
    try {
      await handle.writeFile(json, "utf8");
      await handle.sync();
    } finally {
      await handle.close();
    }
    // Test-only window: the new manifest is fully durable as manifest.json.tmp
    // while the previous manifest.json is still in place. Pause here so
    // /stats can observe both files at their real lengths before the rename.
    await maybeManifestRenameHold(existsSync(this.path));
    await fs.rename(this.tmpPath, this.path);
    await fsyncDir(this.dir);
  }
}
