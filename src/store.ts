/**
 * Storage layer.
 *
 * State (sessions, positions, published versions, tombstones and reference
 * edges) lives in a local SQLite database (`state.sqlite`) and every state
 * transition is a single synchronous transaction, so a SIGKILL at any point
 * leaves either the old or the new committed state.
 *
 * Segment *content* lives as content-addressed files
 * `segments/<sha256-hex>` — one file per unique digest regardless of how many
 * package positions / versions reference it. New content is first streamed to
 * `segments/tmp/`, fsynced, then atomically renamed into place (fsync of the
 * directory follows).
 *
 * GC roots are the `refs` edge table:
 *   - (digest, 'upload', uploadId)   for every digest in an ACTIVE upload
 *                                    manifest (created at session creation,
 *                                    removed on abort or publish commit)
 *   - (digest, 'version', versionId) for every digest in a LIVE version
 *                                    manifest (removed on delete)
 * plus in-memory download leases held by `GcCoordinator` (see gc.ts).
 */

import { DatabaseSync } from 'node:sqlite';
import {
  closeSync,
  existsSync,
  fsyncSync,
  mkdirSync,
  openSync,
  readSync,
  readdirSync,
  renameSync,
  statSync,
  truncateSync,
  unlinkSync,
} from 'node:fs';
import { createHash } from 'node:crypto';
import { join } from 'node:path';
import { ApiError, randomId } from './util.ts';
import { DIGEST_RE, normalizeManifest } from './digest.ts';

export type UploadStatus = 'active' | 'published' | 'aborted';

/**
 * Byte-level upload progress for one manifest position. A position that is
 * being uploaded in resumable chunks owns a part file under `parts/`; every
 * acknowledged byte range is durable (the part file is fsynced and `offset`
 * is committed in the same ordering) and survives a hard process kill.
 */
export interface PartState {
  uploadId: string;
  idx: number;
  digest: string;
  /** Highest byte offset the server has durably acknowledged. */
  offset: number;
  /** Total length declared by the client (Content-Length of the segment); null until declared. */
  length: number | null;
  updatedAt: number;
}

export interface PartDto {
  index: number;
  digest: string;
  /** Durably acknowledged byte offset (resume point). */
  offset: number;
  length: number | null;
  /** True once the full declared length is on disk and hash-verified. */
  complete: boolean;
  updatedAt: number;
}

export interface PositionDto {
  index: number;
  digest: string;
  confirmed: boolean;
  via: 'upload' | 'reuse' | null;
  bytes: number | null;
  confirmedAt: number | null;
  /** True when the content-addressed segment file is currently on disk. */
  reusable: boolean;
  /** Present while a resumable upload is in progress for this position. */
  part: PartDto | null;
}

export interface UploadDto {
  id: string;
  task: string;
  status: UploadStatus;
  versionId: string | null;
  manifest: string[];
  positions: PositionDto[];
  confirmedCount: number;
  total: number;
  createdAt: number;
  updatedAt: number;
}

export interface VersionDto {
  id: string;
  uploadId: string;
  task: string;
  manifest: string[];
  bytes: number;
  segmentCount: number;
  createdAt: number;
  deletedAt: number | null;
}

interface UploadRow {
  id: string;
  task: string;
  manifest: string;
  status: UploadStatus;
  version_id: string | null;
  created_at: number;
  updated_at: number;
}

interface VersionRow {
  id: string;
  upload_id: string;
  task: string;
  manifest: string;
  bytes: number;
  segment_count: number;
  created_at: number;
  deleted_at: number | null;
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS uploads (
  id            TEXT PRIMARY KEY,
  task          TEXT NOT NULL DEFAULT '',
  manifest      TEXT NOT NULL,
  status        TEXT NOT NULL CHECK (status IN ('active','published','aborted')),
  version_id    TEXT,
  created_at    INTEGER NOT NULL,
  updated_at    INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS positions (
  upload_id     TEXT NOT NULL,
  idx           INTEGER NOT NULL,
  digest        TEXT NOT NULL,
  confirmed     INTEGER NOT NULL DEFAULT 0,
  via           TEXT,
  bytes         INTEGER,
  confirmed_at  INTEGER,
  PRIMARY KEY (upload_id, idx)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS versions (
  id             TEXT PRIMARY KEY,
  upload_id      TEXT NOT NULL,
  task           TEXT NOT NULL DEFAULT '',
  manifest       TEXT NOT NULL,
  bytes          INTEGER NOT NULL DEFAULT 0,
  segment_count  INTEGER NOT NULL DEFAULT 0,
  created_at     INTEGER NOT NULL,
  deleted_at     INTEGER
);
CREATE TABLE IF NOT EXISTS refs (
  digest    TEXT NOT NULL,
  ref_type  TEXT NOT NULL,
  ref_id    TEXT NOT NULL,
  PRIMARY KEY (digest, ref_type, ref_id)
) WITHOUT ROWID;
-- Byte-offset resumable uploads: one row per in-progress position. The part
-- file lives at parts/uploadId_idx and grows from offset 0; offset is the
-- highest durably acknowledged byte. Rows are deleted when the position is
-- finalised (hash-verified and confirmed) or when an abandoned session is GC'd.
CREATE TABLE IF NOT EXISTS parts (
  upload_id   TEXT NOT NULL,
  idx         INTEGER NOT NULL,
  digest      TEXT NOT NULL,
  offset      INTEGER NOT NULL DEFAULT 0,
  length      INTEGER,
  updated_at  INTEGER NOT NULL,
  PRIMARY KEY (upload_id, idx)
) WITHOUT ROWID;
`;

export class Store {
  readonly dataDir: string;
  readonly segmentsDir: string;
  readonly tmpDir: string;
  readonly partsDir: string;
  private db!: DatabaseSync;

  constructor(dataDir: string) {
    this.dataDir = dataDir;
    this.segmentsDir = join(dataDir, 'segments');
    this.tmpDir = join(this.segmentsDir, 'tmp');
    this.partsDir = join(dataDir, 'parts');
  }

  init(): void {
    mkdirSync(this.tmpDir, { recursive: true });
    mkdirSync(this.partsDir, { recursive: true });
    // Any temp parts belong to a process that is now gone (this is a fresh
    // process opening the data directory); remove them so they never pile up.
    for (const name of safeReadDir(this.tmpDir)) {
      try {
        unlinkSync(join(this.tmpDir, name));
      } catch {
        /* best effort */
      }
    }

    this.db = new DatabaseSync(join(this.dataDir, 'state.sqlite'));
    this.db.exec('PRAGMA busy_timeout = 5000;');
    this.db.exec('PRAGMA synchronous = FULL;');
    this.db.exec(SCHEMA);
    this.db
      .prepare('INSERT OR IGNORE INTO meta(key, value) VALUES (?, ?)')
      .run('schema_version', '1');

    // Reconcile resumable part files with the durable offsets after a hard
    // kill: bytes written but never acknowledged (the process died between the
    // write/fsync and the SQLite offset commit, or mid-write) are truncated so
    // every part file ends exactly at its committed offset. Orphan files with
    // no parts row are leftovers of an abandoned/rolled-back session and are
    // removed; their digests were never confirmed, so nothing reusable is lost.
    this.reconcilePartsOnStartup();
  }

  close(): void {
    try {
      this.db.close();
    } catch {
      /* already closed */
    }
  }

  // ---------------------------------------------------------------- transactions

  private tx<T>(fn: () => T): T {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const result = fn();
      this.db.exec('COMMIT');
      return result;
    } catch (err) {
      try {
        this.db.exec('ROLLBACK');
      } catch {
        /* ignore rollback failure */
      }
      throw err;
    }
  }

  // --------------------------------------------------------------------- uploads

  createUpload(input: { manifest: unknown; task?: unknown }): UploadDto {
    const manifest = normalizeManifest(input.manifest);
    const task = typeof input.task === 'string' ? input.task.slice(0, 200) : '';
    const id = randomId('up_');
    const now = Date.now();

    this.tx(() => {
      this.db
        .prepare(
          `INSERT INTO uploads(id, task, manifest, status, version_id, created_at, updated_at)
           VALUES (?, ?, ?, 'active', NULL, ?, ?)`,
        )
        .run(id, task, JSON.stringify(manifest), now, now);

      const insPos = this.db.prepare(
        `INSERT INTO positions(upload_id, idx, digest, confirmed) VALUES (?, ?, ?, 0)`,
      );
      const insRef = this.db.prepare(
        `INSERT OR IGNORE INTO refs(digest, ref_type, ref_id) VALUES (?, 'upload', ?)`,
      );
      manifest.forEach((digest, idx) => {
        insPos.run(id, idx, digest);
        insRef.run(digest, id);
      });
    });

    return this.getUpload(id)!;
  }

  getUpload(id: string): UploadDto | null {
    const row = this.db
      .prepare('SELECT * FROM uploads WHERE id = ?')
      .get(id) as UploadRow | undefined;
    if (!row) return null;
    return this.mapUpload(row);
  }

  requireUpload(id: string): UploadDto {
    const u = this.getUpload(id);
    if (!u) throw new ApiError(404, 'UPLOAD_NOT_FOUND', { uploadId: id });
    return u;
  }

  private mapUpload(row: UploadRow): UploadDto {
    const manifest = JSON.parse(row.manifest) as string[];
    const posRows = this.db
      .prepare(
        `SELECT idx, digest, confirmed, via, bytes, confirmed_at
         FROM positions WHERE upload_id = ? ORDER BY idx`,
      )
      .all(row.id) as unknown as Array<{
      idx: number;
      digest: string;
      confirmed: number;
      via: string | null;
      bytes: number | null;
      confirmed_at: number | null;
    }>;
    const partRows = this.db
      .prepare(
        `SELECT idx, digest, offset, length, updated_at
         FROM parts WHERE upload_id = ? ORDER BY idx`,
      )
      .all(row.id) as unknown as Array<{
      idx: number;
      digest: string;
      offset: number;
      length: number | null;
      updated_at: number;
    }>;
    const byIndex = new Map(posRows.map((p) => [p.idx, p]));
    const partsByIndex = new Map(partRows.map((p) => [p.idx, p]));
    const positions: PositionDto[] = manifest.map((digest, index) => {
      const p = byIndex.get(index);
      const partRow = partsByIndex.get(index);
      const part: PartDto | null = partRow
        ? {
            index,
            digest: partRow.digest,
            offset: partRow.offset,
            length: partRow.length,
            complete: partRow.length !== null && partRow.offset >= partRow.length,
            updatedAt: partRow.updated_at,
          }
        : null;
      return {
        index,
        digest,
        confirmed: p?.confirmed === 1,
        via: (p?.via as PositionDto['via']) ?? null,
        bytes: p?.bytes ?? null,
        confirmedAt: p?.confirmed_at ?? null,
        reusable: this.hasSegmentFile(digest),
        part,
      };
    });
    return {
      id: row.id,
      task: row.task,
      status: row.status,
      versionId: row.version_id,
      manifest,
      positions,
      confirmedCount: positions.filter((p) => p.confirmed).length,
      total: manifest.length,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    };
  }

  /**
   * Marks one position confirmed. The pinned digest must have its content file
   * present (either just uploaded or reused from another root).
   */
  confirmPosition(
    uploadId: string,
    index: number,
    via: 'upload' | 'reuse',
  ): PositionDto {
    return this.tx(() => this.confirmPositionInner(uploadId, index, via));
  }

  /**
   * Confirmation logic without opening its own transaction, so callers that
   * already hold one (e.g. finalizePart) stay inside a single atomic txn.
   */
  private confirmPositionInner(
    uploadId: string,
    index: number,
    via: 'upload' | 'reuse',
  ): PositionDto {
    const row = this.db
      .prepare('SELECT * FROM uploads WHERE id = ?')
      .get(uploadId) as UploadRow | undefined;
    if (!row) throw new ApiError(404, 'UPLOAD_NOT_FOUND', { uploadId });
    if (row.status === 'aborted') {
      throw new ApiError(409, 'UPLOAD_ABORTED', { uploadId });
    }
    if (row.status === 'published') {
      throw new ApiError(409, 'UPLOAD_PUBLISHED', { uploadId, versionId: row.version_id });
    }
    const manifest = JSON.parse(row.manifest) as string[];
    if (!Number.isInteger(index) || index < 0 || index >= manifest.length) {
      throw new ApiError(404, 'POSITION_NOT_FOUND', { uploadId, index });
    }
    const digest = manifest[index];
    if (!this.hasSegmentFile(digest)) {
      throw new ApiError(409, 'SEGMENT_CONTENT_MISSING', {
        uploadId,
        index,
        digest,
        hint: `PUT /uploads/${uploadId}/positions/${index} with raw bytes, or PUT /segments/${digest} first`,
      });
    }
    const bytes = this.segmentSize(digest);
    const now = Date.now();
    this.db
      .prepare(
        `INSERT INTO positions(upload_id, idx, digest, confirmed, via, bytes, confirmed_at)
         VALUES (?, ?, ?, 1, ?, ?, ?)
         ON CONFLICT(upload_id, idx) DO UPDATE SET
           confirmed = 1, via = excluded.via, bytes = excluded.bytes,
           confirmed_at = excluded.confirmed_at`,
      )
      .run(uploadId, index, digest, via, bytes, now);
    this.db
      .prepare('UPDATE uploads SET updated_at = ? WHERE id = ?')
      .run(now, uploadId);
    return {
      index,
      digest,
      confirmed: true,
      via,
      bytes,
      confirmedAt: now,
      reusable: true,
      part: null,
    };
  }

  abortUpload(uploadId: string): { id: string; status: UploadStatus; already: boolean } {
    return this.tx(() => {
      const row = this.db
        .prepare('SELECT * FROM uploads WHERE id = ?')
        .get(uploadId) as UploadRow | undefined;
      if (!row) throw new ApiError(404, 'UPLOAD_NOT_FOUND', { uploadId });
      if (row.status === 'aborted') return { id: uploadId, status: 'aborted', already: true };
      if (row.status === 'published') {
        throw new ApiError(409, 'UPLOAD_PUBLISHED', { uploadId, versionId: row.version_id });
      }
      this.db.prepare("UPDATE uploads SET status = 'aborted', updated_at = ? WHERE id = ?").run(
        Date.now(),
        uploadId,
      );
      this.db.prepare("DELETE FROM refs WHERE ref_type = 'upload' AND ref_id = ?").run(uploadId);
      return { id: uploadId, status: 'aborted', already: false };
    });
  }

  // -------------------------------------------------------- resumable part files

  /** Filesystem path of the durable, appendable part file for one position. */
  partPath(uploadId: string, idx: number): string {
    if (!/^[A-Za-z0-9_-]{1,80}$/.test(uploadId)) {
      throw new ApiError(400, 'BAD_UPLOAD_ID', { uploadId });
    }
    if (!Number.isInteger(idx) || idx < 0) {
      throw new ApiError(400, 'BAD_POSITION', { index: idx });
    }
    return join(this.partsDir, `${uploadId}_${idx}`);
  }

  private getPartRow(uploadId: string, idx: number) {
    return this.db
      .prepare('SELECT * FROM parts WHERE upload_id = ? AND idx = ?')
      .get(uploadId, idx) as
      | {
          upload_id: string;
          idx: number;
          digest: string;
          offset: number;
          length: number | null;
          updated_at: number;
        }
      | undefined;
  }

  /** Durable progress for one position (null when no resumable upload exists). */
  getPart(uploadId: string, idx: number): PartState | null {
    const row = this.getPartRow(uploadId, idx);
    if (!row) return null;
    return {
      uploadId,
      idx,
      digest: row.digest,
      offset: row.offset,
      length: row.length,
      updatedAt: row.updated_at,
    };
  }

  /**
   * Validates the position for a byte-offset upload and returns the pinned
   * digest plus the current part state. Creates the parts row lazily on the
   * first block (with an optional declared total length), so a client can
   * query progress via GET /uploads/:id before sending anything.
   */
  requireActivePosition(
    uploadId: string,
    idx: number,
  ): { uploadId: string; index: number; digest: string; part: PartState | null } {
    const upload = this.requireUpload(uploadId);
    if (upload.status === 'aborted') {
      throw new ApiError(409, 'UPLOAD_ABORTED', { uploadId });
    }
    if (upload.status === 'published') {
      throw new ApiError(409, 'UPLOAD_PUBLISHED', { uploadId, versionId: upload.versionId });
    }
    if (!Number.isInteger(idx) || idx < 0 || idx >= upload.manifest.length) {
      throw new ApiError(404, 'POSITION_NOT_FOUND', { uploadId, index: idx });
    }
    const digest = upload.manifest[idx];
    const confirmed = upload.positions[idx]?.confirmed === true;
    if (confirmed) {
      throw new ApiError(409, 'POSITION_ALREADY_CONFIRMED', { uploadId, index: idx, digest });
    }
    return { uploadId, index: idx, digest, part: this.getPart(uploadId, idx) };
  }

  /**
   * Ensures a parts row exists for the position and records the client-declared
   * total segment length. A later declaration must agree with the first one and
   * must not be smaller than bytes already acknowledged.
   */
  declarePart(
    uploadId: string,
    idx: number,
    digest: string,
    length: number | null,
  ): PartState {
    return this.tx(() => {
      const existing = this.getPartRow(uploadId, idx);
      const now = Date.now();
      if (!existing) {
        if (length !== null && length < 0) {
          throw new ApiError(400, 'BAD_LENGTH', { length });
        }
        this.db
          .prepare(
            `INSERT INTO parts(upload_id, idx, digest, offset, length, updated_at)
             VALUES (?, ?, ?, 0, ?, ?)`,
          )
          .run(uploadId, idx, digest, length, now);
      } else if (length !== null) {
        if (existing.length !== null && existing.length !== length) {
          throw new ApiError(409, 'LENGTH_CONFLICT', {
            declared: existing.length,
            requested: length,
          });
        }
        if (length < existing.offset) {
          throw new ApiError(409, 'LENGTH_BELOW_OFFSET', { length, offset: existing.offset });
        }
        this.db.prepare('UPDATE parts SET length = ?, updated_at = ? WHERE upload_id = ? AND idx = ?').run(
          length,
          now,
          uploadId,
          idx,
        );
      }
      return this.getPart(uploadId, idx)!;
    });
  }

  /**
   * Durably acknowledges that `newOffset` bytes of the part file are on disk.
   * Called only after the appended bytes have been fsynced, so on restart the
   * part file is always at least this long. The upload timestamp moves too.
   */
  commitPartOffset(uploadId: string, idx: number, newOffset: number): PartState {
    return this.tx(() => {
      const row = this.getPartRow(uploadId, idx);
      if (!row) throw new ApiError(404, 'PART_NOT_FOUND', { uploadId, index: idx });
      if (newOffset < row.offset) {
        throw new ApiError(409, 'OFFSET_REGRESSED', {
          acknowledged: row.offset,
          requested: newOffset,
        });
      }
      const now = Date.now();
      this.db
        .prepare('UPDATE parts SET offset = ?, updated_at = ? WHERE upload_id = ? AND idx = ?')
        .run(newOffset, now, uploadId, idx);
      this.db.prepare('UPDATE uploads SET updated_at = ? WHERE id = ?').run(now, uploadId);
      return this.getPart(uploadId, idx)!;
    });
  }

  /**
   * Verifies the full part file against the manifest-pinned digest, places it
   * as the content-addressed segment and confirms the position — all gated by
   * one SQLite transaction for the state change. The part file is removed only
   * after the segment is durably in place. Half-finished parts never reach the
   * content store, so they can never be published or reused.
   */
  finalizePart(uploadId: string, idx: number): PositionDto {
    return this.tx(() => {
      const target = this.requireActivePosition(uploadId, idx);
      const row = this.getPartRow(uploadId, idx);
      if (!row) {
        throw new ApiError(409, 'PART_NOT_FOUND', {
          uploadId,
          index: idx,
          hint: 'upload bytes with PATCH first, or PUT the whole segment',
        });
      }
      if (row.length === null) {
        throw new ApiError(409, 'PART_LENGTH_UNDECLARED', {
          uploadId,
          index: idx,
          offset: row.offset,
          hint: 'send Content-Length header on the final PATCH, or POST .../complete',
        });
      }
      const partFile = this.partPath(uploadId, idx);
      let size = 0;
      if (row.length === 0) {
        // A zero-length segment never needed a physical part file; create an
        // empty one so the generic hash/place path below works unchanged.
        if (!existsSync(partFile)) {
          const fd = openSync(partFile, 'w');
          closeSync(fd);
        }
      }
      try {
        size = statSync(partFile).size;
      } catch {
        throw new ApiError(409, 'PART_DATA_MISSING', { uploadId, index: idx });
      }
      if (size < row.length || row.offset < row.length) {
        throw new ApiError(409, 'PART_INCOMPLETE', {
          uploadId,
          index: idx,
          offset: row.offset,
          length: row.length,
          onDisk: size,
        });
      }
      const actual = hashFile(partFile);
      if (actual !== target.digest) {
        throw new ApiError(422, 'DIGEST_MISMATCH', { expected: target.digest, actual });
      }
      // placeSegment fsyncs and atomically renames into the content store.
      this.placeSegment(target.digest, partFile);
      const confirmed = this.confirmPositionInner(uploadId, idx, 'upload');
      // The position is confirmed; the resumable part has served its purpose.
      this.db.prepare('DELETE FROM parts WHERE upload_id = ? AND idx = ?').run(uploadId, idx);
      try {
        unlinkSync(partFile);
      } catch {
        /* already gone */
      }
      return confirmed;
    });
  }

  /** Discards the resumable progress for one unconfirmed position. */
  discardPart(uploadId: string, idx: number): { discarded: boolean } {
    return this.tx(() => {
      const row = this.getPartRow(uploadId, idx);
      if (!row) return { discarded: false };
      this.db.prepare('DELETE FROM parts WHERE upload_id = ? AND idx = ?').run(uploadId, idx);
      try {
        unlinkSync(this.partPath(uploadId, idx));
      } catch {
        /* already gone */
      }
      return { discarded: true };
    });
  }

  /** All resumable parts, joined with the owning upload's status. */
  listPartsWithStatus(): Array<PartState & { uploadStatus: UploadStatus }> {
    const rows = this.db
      .prepare(
        `SELECT p.upload_id AS upload_id, p.idx AS idx, p.digest AS digest,
                p.offset AS offset, p.length AS length, p.updated_at AS updated_at,
                u.status AS upload_status
         FROM parts p JOIN uploads u ON u.id = p.upload_id`,
      )
      .all() as unknown as Array<{
      upload_id: string;
      idx: number;
      digest: string;
      offset: number;
      length: number | null;
      updated_at: number;
      upload_status: UploadStatus;
    }>;
    return rows.map((r) => ({
      uploadId: r.upload_id,
      idx: r.idx,
      digest: r.digest,
      offset: r.offset,
      length: r.length,
      updatedAt: r.updated_at,
      uploadStatus: r.upload_status,
    }));
  }

  /** All part file names currently on disk under parts/. */
  listPartFiles(): string[] {
    return safeReadDir(this.partsDir)
      .filter((name) => /^[A-Za-z0-9_-]+_\d+$/.test(name))
      .sort();
  }

  removePartFile(uploadId: string, idx: number): number {
    const p = this.partPath(uploadId, idx);
    let size = 0;
    try {
      size = statSync(p).size;
    } catch {
      return 0;
    }
    unlinkSync(p);
    return size;
  }

  /** Size of a part file without removing it (0 when absent). */
  partFileSize(uploadId: string, idx: number): number {
    try {
      return statSync(this.partPath(uploadId, idx)).size;
    } catch {
      return 0;
    }
  }

  deletePartRow(uploadId: string, idx: number): void {
    this.db.prepare('DELETE FROM parts WHERE upload_id = ? AND idx = ?').run(uploadId, idx);
  }

  /**
   * Startup reconciliation (see init). Each on-disk part file is matched to a
   * durable parts row; files are truncated back to the acknowledged offset and
   * orphan files are removed.
   */
  private reconcilePartsOnStartup(): void {
    const onDisk = this.listPartFiles();
    const known = new Set(
      this.db
        .prepare('SELECT upload_id, idx FROM parts')
        .all()
        .map((r: unknown) => {
          const row = r as { upload_id: string; idx: number };
          return `${row.upload_id}_${row.idx}`;
        }),
    );
    for (const name of onDisk) {
      const path = join(this.partsDir, name);
      if (!known.has(name)) {
        try {
          unlinkSync(path);
        } catch {
          /* best effort */
        }
        continue;
      }
      const sep = name.lastIndexOf('_');
      const uploadId = name.slice(0, sep);
      const idx = Number(name.slice(sep + 1));
      const row = this.getPartRow(uploadId, idx);
      if (!row) continue;
      try {
        const size = statSync(path).size;
        if (size > row.offset) truncateSync(path, row.offset);
      } catch {
        /* file vanished */
      }
    }
  }

  // ------------------------------------------------------------------- publish

  /**
   * Publishes the upload. The check-and-commit is one transaction, and the
   * version id is generated and persisted inside it, so repeating publish on
   * the same session (e.g. after a lost response or a crash after commit)
   * always returns the *same* version identifier.
   */
  publishUpload(uploadId: string): { version: VersionDto; alreadyPublished: boolean } {
    return this.tx(() => {
      const row = this.db
        .prepare('SELECT * FROM uploads WHERE id = ?')
        .get(uploadId) as UploadRow | undefined;
      if (!row) throw new ApiError(404, 'UPLOAD_NOT_FOUND', { uploadId });

      if (row.status === 'published' && row.version_id) {
        const v = this.getVersionRow(row.version_id);
        if (!v) throw new ApiError(500, 'VERSION_RECORD_MISSING', { versionId: row.version_id });
        return { version: this.mapVersion(v), alreadyPublished: true };
      }
      if (row.status === 'aborted') {
        throw new ApiError(409, 'UPLOAD_ABORTED', { uploadId });
      }

      const manifest = JSON.parse(row.manifest) as string[];
      const missing = this.db
        .prepare(
          `SELECT idx FROM positions WHERE upload_id = ? AND confirmed = 0 ORDER BY idx`,
        )
        .all(uploadId) as unknown as Array<{ idx: number }>;
      if (missing.length > 0) {
        throw new ApiError(409, 'POSITIONS_UNCONFIRMED', {
          uploadId,
          missing: missing.map((m) => m.idx),
        });
      }

      // Every pinned digest must have content on disk; compute exact bytes.
      let totalBytes = 0;
      for (const digest of manifest) {
        if (!this.hasSegmentFile(digest)) {
          throw new ApiError(409, 'SEGMENT_CONTENT_MISSING', { digest });
        }
        totalBytes += this.segmentSize(digest);
      }

      const versionId = randomId('ver_');
      const now = Date.now();
      this.db
        .prepare(
          `INSERT INTO versions(id, upload_id, task, manifest, bytes, segment_count, created_at, deleted_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, NULL)`,
        )
        .run(versionId, uploadId, row.task, JSON.stringify(manifest), totalBytes, manifest.length, now);

      const insRef = this.db.prepare(
        `INSERT OR IGNORE INTO refs(digest, ref_type, ref_id) VALUES (?, 'version', ?)`,
      );
      for (const digest of manifest) insRef.run(digest, versionId);

      // The upload's own claim is replaced by the published version's edges.
      this.db.prepare("DELETE FROM refs WHERE ref_type = 'upload' AND ref_id = ?").run(uploadId);
      this.db
        .prepare("UPDATE uploads SET status = 'published', version_id = ?, updated_at = ? WHERE id = ?")
        .run(versionId, now, uploadId);

      const v = this.getVersionRow(versionId)!;
      return { version: this.mapVersion(v), alreadyPublished: false };
    });
  }

  // ------------------------------------------------------------------- versions

  private getVersionRow(id: string): VersionRow | undefined {
    return this.db.prepare('SELECT * FROM versions WHERE id = ?').get(id) as
      | VersionRow
      | undefined;
  }

  getVersion(id: string): VersionDto | null {
    const row = this.getVersionRow(id);
    return row ? this.mapVersion(row) : null;
  }

  /** Returns the version only when it exists and has not been deleted. */
  getLiveVersion(id: string): VersionDto | null {
    const row = this.getVersionRow(id);
    if (!row || row.deleted_at !== null) return null;
    return this.mapVersion(row);
  }

  /** Distinguishes 404 (never existed) from 410 (deleted tombstone). */
  getVersionStatus(id: string): 'live' | 'deleted' | 'missing' {
    const row = this.getVersionRow(id);
    if (!row) return 'missing';
    return row.deleted_at === null ? 'live' : 'deleted';
  }

  listVersions(): VersionDto[] {
    const rows = this.db
      .prepare('SELECT * FROM versions WHERE deleted_at IS NULL ORDER BY created_at ASC')
      .all() as unknown as VersionRow[];
    return rows.map((r) => this.mapVersion(r));
  }

  deleteVersion(id: string): { id: string; deleted: boolean; already: boolean } {
    return this.tx(() => {
      const row = this.getVersionRow(id);
      if (!row) throw new ApiError(404, 'VERSION_NOT_FOUND', { versionId: id });
      if (row.deleted_at !== null) return { id, deleted: true, already: true };
      const now = Date.now();
      this.db.prepare('UPDATE versions SET deleted_at = ? WHERE id = ?').run(now, id);
      this.db.prepare("DELETE FROM refs WHERE ref_type = 'version' AND ref_id = ?").run(id);
      return { id, deleted: true, already: false };
    });
  }

  private mapVersion(row: VersionRow): VersionDto {
    return {
      id: row.id,
      uploadId: row.upload_id,
      task: row.task,
      manifest: JSON.parse(row.manifest) as string[],
      bytes: row.bytes,
      segmentCount: row.segment_count,
      createdAt: row.created_at,
      deletedAt: row.deleted_at,
    };
  }

  // ------------------------------------------------------------- segment files

  segmentPath(digest: string): string {
    if (!DIGEST_RE.test(digest)) throw new ApiError(400, 'BAD_DIGEST', { digest });
    return join(this.segmentsDir, digest);
  }

  hasSegmentFile(digest: string): boolean {
    try {
      return existsSync(this.segmentPath(digest)) && statSync(this.segmentPath(digest)).isFile();
    } catch {
      return false;
    }
  }

  segmentSize(digest: string): number {
    return statSync(this.segmentPath(digest)).size;
  }

  /** All content-addressed segment files currently on disk (digest-named). */
  listSegmentFiles(): string[] {
    return safeReadDir(this.segmentsDir)
      .filter((name) => DIGEST_RE.test(name))
      .sort();
  }

  /** True when any GC root (live version or active upload) references digest. */
  isReferenced(digest: string): boolean {
    const row = this.db.prepare('SELECT 1 FROM refs WHERE digest = ? LIMIT 1').get(digest);
    return row !== undefined;
  }

  /**
   * Durably place a verified temp part as the content-addressed segment.
   * If the destination already exists the bytes are identical (the caller
   * verified the hash against the digest), so the temp file is discarded.
   */
  placeSegment(digest: string, tmpPath: string): { placed: boolean; bytes: number } {
    const dest = this.segmentPath(digest);
    fsyncFile(tmpPath);
    let bytes: number;
    if (existsSync(dest)) {
      bytes = statSync(dest).size;
      try {
        unlinkSync(tmpPath);
      } catch {
        /* tmp cleanup best effort */
      }
      return { placed: false, bytes };
    }
    renameSync(tmpPath, dest);
    fsyncDir(this.segmentsDir);
    bytes = statSync(dest).size;
    return { placed: true, bytes };
  }

  removeSegment(digest: string): number {
    const p = this.segmentPath(digest);
    const size = statSync(p).size;
    unlinkSync(p);
    return size;
  }

  // --------------------------------------------------------------------- stats

  stats(leaseCount: number): {
    dataDir: string;
    versions: { live: number; deleted: number };
    uploads: { active: number; published: number; aborted: number };
    segments: { files: number; bytes: number };
    parts: { files: number; bytes: number; active: number };
    downloadLeases: number;
  } {
    const vLive = (this.db
      .prepare('SELECT COUNT(*) AS n FROM versions WHERE deleted_at IS NULL')
      .get() as { n: number }).n;
    const vDel = (this.db
      .prepare('SELECT COUNT(*) AS n FROM versions WHERE deleted_at IS NOT NULL')
      .get() as { n: number }).n;
    const u = this.db
      .prepare('SELECT status, COUNT(*) AS n FROM uploads GROUP BY status')
      .all() as unknown as Array<{ status: UploadStatus; n: number }>;
    const uCount = { active: 0, published: 0, aborted: 0 };
    for (const row of u) uCount[row.status] = row.n;

    let files = 0;
    let bytes = 0;
    for (const name of this.listSegmentFiles()) {
      files += 1;
      try {
        bytes += statSync(join(this.segmentsDir, name)).size;
      } catch {
        /* vanished concurrently */
      }
    }

    const partRows = this.db
      .prepare(
        `SELECT p.upload_id AS upload_id, p.idx AS idx, u.status AS upload_status
         FROM parts p JOIN uploads u ON u.id = p.upload_id`,
      )
      .all() as unknown as Array<{ upload_id: string; idx: number; upload_status: UploadStatus }>;
    let partFiles = 0;
    let partBytes = 0;
    let activeParts = 0;
    for (const row of partRows) {
      if (row.upload_status === 'active') activeParts += 1;
      try {
        partBytes += statSync(this.partPath(row.upload_id, row.idx)).size;
        partFiles += 1;
      } catch {
        /* part file missing; row still counted via activeParts */
      }
    }

    return {
      dataDir: this.dataDir,
      versions: { live: vLive, deleted: vDel },
      uploads: uCount,
      segments: { files, bytes },
      parts: { files: partFiles, bytes: partBytes, active: activeParts },
      downloadLeases: leaseCount,
    };
  }
}

function safeReadDir(dir: string): string[] {
  try {
    return readdirSync(dir);
  } catch {
    return [];
  }
}

/** SHA-256 of a complete file, streamed in fixed-size chunks. */
function hashFile(path: string): string {
  const fd = openSync(path, 'r');
  try {
    const hash = createHash('sha256');
    const buf = Buffer.alloc(64 * 1024);
    for (;;) {
      const n = readSync(fd, buf, 0, buf.length, null);
      if (n === 0) break;
      hash.update(n === buf.length ? buf : buf.subarray(0, n));
    }
    return hash.digest('hex');
  } finally {
    closeSync(fd);
  }
}

function fsyncFile(path: string): void {
  const fd = openSync(path, 'r');
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

function fsyncDir(path: string): void {
  const fd = openSync(path, 'r');
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}
