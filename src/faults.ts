/**
 * Fault-injection configuration for the crash-recovery fixtures.
 *
 * The production server reads these environment variables; the test suite and
 * fixtures use them to deterministically force SIGKILL at durable commit
 * points. Every injected crash is a real `SIGKILL` of the server process
 * (no graceful shutdown), exactly like a node being hard-killed.
 *
 *   FAULT_CRASH_ON_CONFIRM=<uploadId>:<index>
 *       Kill the process right after that position's confirmation is
 *       durably committed to SQLite, before the HTTP response is sent.
 *
 *   FAULT_CRASH_ON_BLOCK=<uploadId>:<index>
 *       Kill the process right after one resumable PATCH block's byte offset
 *       has been durably committed (part file fsynced + parts.offset update),
 *       before the block response is sent. Mirrors a response lost to a
 *       hard kill mid-upload; the client retries the same offset.
 *
 *   FAULT_CRASH_ON_PUBLISH=<uploadId>
 *       Kill right after the publish transaction (version + refs + upload
 *       state) commits, before the publish response is sent.
 *
 *   FAULT_GC_CRASH_AFTER=<n>
 *       Kill after the GC sweep has unlinked exactly n unreferenced segment
 *       files in the current run.
 *
 *   DOWNLOAD_THROTTLE_MS=<ms>
 *       Delay after each 64 KiB chunk while streaming a download (slow
 *       download fixture for concurrency tests).
 *
 *   GC_STEP_DELAY_MS=<ms>
 *       Delay before each candidate file while sweeping (widens the GC
 *       window for concurrent read/write tests).
 */

export interface FaultConfig {
  confirmCrash: string | null;
  blockCrash: string | null;
  publishCrash: string | null;
  gcCrashAfter: number | null;
  downloadThrottleMs: number;
  gcStepDelayMs: number;
}

export function loadFaultConfig(env: NodeJS.ProcessEnv = process.env): FaultConfig {
  const num = (v: string | undefined): number | null => {
    if (v === undefined || v === '') return null;
    const n = Number(v);
    return Number.isFinite(n) && n >= 0 ? n : null;
  };
  return {
    confirmCrash: env.FAULT_CRASH_ON_CONFIRM?.trim() || null,
    blockCrash: env.FAULT_CRASH_ON_BLOCK?.trim() || null,
    publishCrash: env.FAULT_CRASH_ON_PUBLISH?.trim() || null,
    gcCrashAfter: num(env.FAULT_GC_CRASH_AFTER),
    downloadThrottleMs: num(env.DOWNLOAD_THROTTLE_MS) ?? 0,
    gcStepDelayMs: num(env.GC_STEP_DELAY_MS) ?? 0,
  };
}

/** Hard-kill the current process. SIGKILL cannot be caught or awaited. */
export function forceKill(reason: string): never {
  // eslint-disable-next-line no-console
  console.error(`[fault-fixture] injecting SIGKILL: ${reason}`);
  process.kill(process.pid, 'SIGKILL');
  // In case the signal is somehow not delivered, do not let the handler hang.
  setTimeout(() => process.exit(137), 200).unref();
  throw new Error(`forceKill did not terminate: ${reason}`);
}
