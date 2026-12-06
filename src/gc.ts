/**
 * Garbage collection and download leases.
 *
 * A segment is live while referenced by:
 *   1. a non-deleted published version  (refs edges, durable),
 *   2. an unfinished ('active') upload   (refs edges, durable),
 *   3. an in-progress download           (in-memory lease, process-local).
 *
 * The sweep scans the content directory and, for every digest-named file,
 * performs the protection check and the unlink inside one synchronous event
 * loop turn (SQLite calls are synchronous), so a state transition cannot
 * race the check-and-unlink. Between files the sweep awaits the timer/immediate
 * phases, which keeps unrelated HTTP reads and writes fully responsive.
 *
 * The sweep is deliberately restartable: it is a pure recomputation from the
 * durable root set plus the on-disk directory. A SIGKILL mid-sweep leaves
 * some garbage files behind; triggering GC again removes the remainder.
 */

import type { Store } from './store.ts';
import type { FaultConfig } from './faults.ts';
import { forceKill } from './faults.ts';
import { sleep, yieldToEventLoop } from './util.ts';

export interface GcRemovedItem {
  digest: string;
  bytes: number;
}

export interface GcRemovedPart {
  uploadId: string;
  index: number;
  bytes: number;
}

export interface GcResult {
  ok: true;
  dryRun: boolean;
  scanned: number;
  removedCount: number;
  freedBytes: number;
  removed: GcRemovedItem[];
  /** Resumable part files reclaimed because their session was abandoned. */
  partsRemovedCount: number;
  partsFreedBytes: number;
  partsRemoved: GcRemovedPart[];
  durationMs: number;
  finishedAt: number;
}

/** Process-local leases protecting segments of streaming downloads. */
export class DownloadLeases {
  private readonly leases = new Map<string, Set<string>>();

  acquire(digests: readonly string[]): string {
    const id = `dl_${Date.now().toString(16)}_${Math.random().toString(16).slice(2, 10)}`;
    this.leases.set(id, new Set(digests));
    return id;
  }

  release(leaseId: string): void {
    this.leases.delete(leaseId);
  }

  /** True if any active download is reading this digest. */
  protects(digest: string): boolean {
    for (const digests of this.leases.values()) {
      if (digests.has(digest)) return true;
    }
    return false;
  }

  get size(): number {
    return this.leases.size;
  }
}

export interface RunGcOptions {
  dryRun?: boolean;
}

export async function runGc(
  store: Store,
  leases: DownloadLeases,
  faults: FaultConfig,
  options: RunGcOptions = {},
): Promise<GcResult> {
  const dryRun = options.dryRun === true;
  const started = Date.now();
  const files = store.listSegmentFiles();
  const removed: GcRemovedItem[] = [];
  let freedBytes = 0;

  for (const digest of files) {
    // Yield before each candidate so concurrent requests make progress. The
    // optional step delay is the "slow sweep" fault fixture.
    if (faults.gcStepDelayMs > 0) await sleep(faults.gcStepDelayMs);
    await yieldToEventLoop();

    // Atomic (synchronous) revalidation + deletion for this one file. No
    // await happens between the protection check and unlinkSync.
    const protectedNow = store.isReferenced(digest) || leases.protects(digest);
    if (protectedNow) continue;

    let size = 0;
    try {
      size = store.segmentSize(digest);
    } catch {
      // File vanished (external cleanup); nothing to reclaim.
      continue;
    }

    if (!dryRun) {
      try {
        store.removeSegment(digest);
      } catch (err) {
        // ENOENT means another sweep/process already removed it; treat as gone.
        if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
      }
    }

    removed.push({ digest, bytes: size });
    freedBytes += size;

    if (!dryRun && faults.gcCrashAfter !== null && removed.length >= faults.gcCrashAfter) {
      forceKill(`GC sweep deleted ${removed.length} unreferenced segment(s)`);
    }
  }

  // Reclaim resumable half-finished parts. A part is retained only while its
  // owning session is still active: its acknowledged prefix must stay
  // resumable. Parts of aborted/published sessions and orphan files on disk
  // (a process died before their first durable commit) are swept away. Their
  // digests were never confirmed, so they are neither published nor reusable.
  const partsRemoved: GcRemovedPart[] = [];
  let partsFreedBytes = 0;
  const partRows = store.listPartsWithStatus();
  const activePartKeys = new Set(
    partRows.filter((p) => p.uploadStatus === 'active').map((p) => `${p.uploadId}_${p.idx}`),
  );

  // Candidate (uploadId, idx) pairs: non-active DB rows plus orphan files.
  const candidates = new Map<string, { uploadId: string; idx: number }>();
  for (const part of partRows) {
    if (part.uploadStatus !== 'active') {
      candidates.set(`${part.uploadId}_${part.idx}`, { uploadId: part.uploadId, idx: part.idx });
    }
  }
  for (const name of store.listPartFiles()) {
    if (activePartKeys.has(name) || candidates.has(name)) continue;
    const sep = name.lastIndexOf('_');
    const uploadId = name.slice(0, sep);
    const idx = Number(name.slice(sep + 1));
    if (Number.isInteger(idx)) candidates.set(name, { uploadId, idx });
  }

  for (const { uploadId, idx } of candidates.values()) {
    await yieldToEventLoop();
    const size = store.partFileSize(uploadId, idx);
    if (!dryRun) {
      store.removePartFile(uploadId, idx);
      store.deletePartRow(uploadId, idx);
    }
    partsRemoved.push({ uploadId, index: idx, bytes: size });
    partsFreedBytes += size;
  }

  return {
    ok: true,
    dryRun,
    scanned: files.length,
    removedCount: removed.length,
    freedBytes,
    removed,
    partsRemovedCount: partsRemoved.length,
    partsFreedBytes,
    partsRemoved,
    durationMs: Date.now() - started,
    finishedAt: Date.now(),
  };
}
