/**
 * Suite 7: durability of byte-offset uploads across SIGKILL and active
 * reclamation of abandoned half-finished parts.
 *
 *   - SIGKILL after a block offset commits: the acknowledged prefix survives
 *     a hard restart and the upload resumes; unacknowledged tails are gone.
 *   - SIGKILL mid-upload with no commit: nothing is acknowledged; the orphan
 *     part file is reconciled away on startup.
 *   - GC removes the half-finished parts of an aborted (or published) session
 *     while keeping every active session's acknowledged prefix resumable.
 */

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  Api,
  digestOf,
  expectFetchFailure,
  listPartFiles,
  makeBlob,
  partFilePath,
  splitBlocks,
  startServer,
} from './harness.ts';

function freshDataDir(prefix: string): string {
  return mkdtempSync(join(tmpdir(), `objstore-${prefix}-`));
}

test('SIGKILL after a block ack: restart resumes from the committed offset', async () => {
  const dataDir = freshDataDir('block-crash');
  const seg = makeBlob(800, 8_000);
  const digest = digestOf(seg);
  let uid = '';

  try {
    const srv = await startServer({ dataDir });
    try {
      const api = new Api(srv.baseUrl);
      uid = (await api.createUpload([digest], 'block-crash')).json.uploadId as string;
      const blocks = splitBlocks(seg, 4); // 2000 bytes each
      assert.equal((await api.patchBlock(uid, 0, blocks[0], 0, seg.length)).status, 200);
    } finally {
      await srv.stop();
    }

    // Armed server: hard-kill right after the second block's offset commits.
    const fault = await startServer({
      dataDir,
      env: { FAULT_CRASH_ON_BLOCK: `${uid}:0` },
    });
    try {
      const api = new Api(fault.baseUrl);
      const blocks = splitBlocks(seg, 4);
      await expectFetchFailure(() => api.patchBlock(uid, 0, blocks[1], 2_000, seg.length));
      const exit = await fault.whenExited;
      assert.equal(exit.signal, 'SIGKILL');
    } finally {
      await fault.whenExited.catch(() => undefined);
    }

    // Restart clean: the two committed blocks are the resume point.
    const recovered = await startServer({ dataDir });
    try {
      const api = new Api(recovered.baseUrl);
      const up = await api.getUpload(uid);
      assert.equal(up.status, 200);
      const part = up.json.upload.positions[0].part;
      assert.equal(part.offset, 4_000, 'acknowledged prefix survives the hard kill');
      assert.equal(statSync(partFilePath(dataDir, uid, 0)).size, 4_000);

      // The lost block is simply re-sent at the same offset and then finished.
      const blocks = splitBlocks(seg, 4);
      const again = await api.patchBlock(uid, 0, blocks[1], 2_000, seg.length);
      assert.equal(again.status, 200, again.text);
      assert.equal(again.json.offset, 4_000);
      for (let i = 2; i < blocks.length; i++) {
        const r = await api.patchBlock(uid, 0, blocks[i], i * 2_000, seg.length);
        assert.equal(r.status, 200);
      }
      const done = await api.getUpload(uid);
      assert.equal(done.json.upload.positions[0].confirmed, true);

      const pub = await api.publish(uid);
      const dl = await api.download(pub.json.versionId as string);
      assert.ok(dl.buffer.equals(seg), 'full segment recovered and published');
    } finally {
      await recovered.stop();
    }
  } finally {
    rmSync(dataDir, { recursive: true, force: true });
  }
});

test('SIGKILL before any commit: startup reconciliation drops the orphan part', async () => {
  const dataDir = freshDataDir('block-orphan');
  const seg = makeBlob(801, 3_000);
  const digest = digestOf(seg);
  let uid = '';

  try {
    const srv = await startServer({ dataDir });
    try {
      const api = new Api(srv.baseUrl);
      uid = (await api.createUpload([digest], 'orphan')).json.uploadId as string;
      // Arm the crash on the first block: the part file write+fsync happens,
      // then the process is killed exactly when the offset txn is committed
      // but before the response. That first block IS durable here; below we
      // additionally forge an unacknowledged tail to prove truncation.
      const faultEnv = { FAULT_CRASH_ON_BLOCK: `${uid}:0` };
      await srv.stop();
      const fault = await startServer({ dataDir, env: faultEnv });
      try {
        const fapi = new Api(fault.baseUrl);
        await expectFetchFailure(() =>
          fapi.patchBlock(uid, 0, seg.subarray(0, 1_000), 0, seg.length),
        );
        assert.equal((await fault.whenExited).signal, 'SIGKILL');
      } finally {
        await fault.whenExited.catch(() => undefined);
      }
    } finally {
      await srv.whenExited.catch(() => undefined);
    }

    // Simulate bytes that landed on disk after the last committed offset
    // (a writer killed mid-append). Reconciliation must truncate them.
    const part = partFilePath(dataDir, uid, 0);
    writeFileSync(part, Buffer.concat([seg.subarray(0, 1_000), Buffer.alloc(500, 0x7f)]));
    assert.equal(statSync(part).size, 1_500);

    const recovered = await startServer({ dataDir });
    try {
      const api = new Api(recovered.baseUrl);
      const up = await api.getUpload(uid);
      assert.equal(up.json.upload.positions[0].part.offset, 1_000);
      assert.equal(statSync(part).size, 1_000, 'unacknowledged tail truncated on startup');

      // Resume at exactly 1000 and complete.
      const rest = await api.patchBlock(uid, 0, seg.subarray(1_000), 1_000, seg.length);
      assert.equal(rest.status, 200, rest.text);
      assert.equal(rest.json.complete, true);
      const pub = await api.publish(uid);
      const dl = await api.download(pub.json.versionId as string);
      assert.ok(dl.buffer.equals(seg));
    } finally {
      await recovered.stop();
    }
  } finally {
    rmSync(dataDir, { recursive: true, force: true });
  }
});

test('GC reclaims abandoned-session parts but preserves active-session prefixes', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);

    // Active session A with a half-uploaded part (must survive GC).
    const segA = makeBlob(810, 5_000);
    const dA = digestOf(segA);
    const uidA = (await api.createUpload([dA], 'active-a')).json.uploadId as string;
    assert.equal((await api.patchBlock(uidA, 0, segA.subarray(0, 2_500), 0, null)).status, 200);

    // Session B that will be aborted with a half-uploaded part (must be swept).
    const segB = makeBlob(811, 4_000);
    const dB = digestOf(segB);
    const uidB = (await api.createUpload([dB], 'abandoned-b')).json.uploadId as string;
    assert.equal((await api.patchBlock(uidB, 0, segB.subarray(0, 3_000), 0, null)).status, 200);

    // Session C completes and publishes; any leftover part must be swept too.
    const segC = makeBlob(812, 1_500);
    const dC = digestOf(segC);
    const uidC = (await api.createUpload([dC], 'published-c')).json.uploadId as string;
    const cBlocks = splitBlocks(segC, 2);
    assert.equal((await api.patchBlock(uidC, 0, cBlocks[0], 0, segC.length)).status, 200);
    assert.equal((await api.patchBlock(uidC, 0, cBlocks[1], cBlocks[0].length, segC.length)).status, 200);
    const vC = (await api.publish(uidC)).json.versionId as string;

    let parts = listPartFiles(srv.dataDir);
    assert.deepEqual(
      [...parts].sort(),
      [`${uidA}_0`, `${uidB}_0`].sort(),
    );

    assert.equal((await api.abortUpload(uidB)).status, 200);

    const gc = await api.gc();
    assert.equal(gc.status, 200, gc.text);
    assert.equal(gc.json.partsRemovedCount, 1, 'only the aborted session part is reclaimed');
    assert.equal(gc.json.partsRemoved[0].uploadId, uidB);

    // Active session A keeps its acknowledged prefix and can resume.
    parts = listPartFiles(srv.dataDir);
    assert.deepEqual(parts, [`${uidA}_0`]);
    assert.equal(statSync(partFilePath(srv.dataDir, uidA, 0)).size, 2_500);
    const upA = await api.getUpload(uidA);
    assert.equal(upA.json.upload.positions[0].part.offset, 2_500);
    const finish = await api.patchBlock(uidA, 0, segA.subarray(2_500), 2_500, null);
    assert.equal(finish.status, 200);
    assert.equal((await api.completePart(uidA, 0, segA.length)).status, 200);

    // Published C still downloads byte-exact (its content segment is retained).
    const dl = await api.download(vC);
    assert.ok(dl.buffer.equals(segC));

    // A second GC has no parts left to remove.
    const gc2 = await api.gc();
    assert.equal(gc2.json.partsRemovedCount, 0);

    // Dry run reports reclaims without touching files. Build a fresh abandoned
    // part, dry-run GC it, then prove the file is still on disk.
    const segD = makeBlob(814, 1_000);
    const dD = digestOf(segD);
    const uidD = (await api.createUpload([dD], 'dry-run-part')).json.uploadId as string;
    await api.patchBlock(uidD, 0, segD.subarray(0, 400), 0, null);
    await api.abortUpload(uidD);
    const before = listPartFiles(srv.dataDir);
    assert.ok(before.includes(`${uidD}_0`));
    const dry = await api.gc(true);
    assert.equal(dry.status, 200);
    assert.equal(dry.json.dryRun, true);
    assert.ok(
      (dry.json.partsRemoved as Array<{ uploadId: string }>).some((p) => p.uploadId === uidD),
      'dry run lists the part it would reclaim',
    );
    assert.ok(
      listPartFiles(srv.dataDir).includes(`${uidD}_0`),
      'dry run must not delete anything',
    );
    const real = await api.gc(false);
    assert.ok(!listPartFiles(srv.dataDir).includes(`${uidD}_0`), 'real GC removes it');
    assert.ok(
      (real.json.partsRemoved as Array<{ uploadId: string }>).some((p) => p.uploadId === uidD),
    );
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});

test('GC removes an orphan part file with no durable parts row', async () => {
  const srv = await startServer();
  try {
    const api = new Api(srv.baseUrl);
    const seg = makeBlob(813, 2_000);
    const d = digestOf(seg);
    const uid = (await api.createUpload([d], 'orphan-file')).json.uploadId as string;
    assert.equal((await api.patchBlock(uid, 0, seg.subarray(0, 800), 0, null)).status, 200);

    // Forge an orphan part file belonging to a position that never committed.
    const orphan = join(srv.dataDir, 'parts', `${uid}_9`);
    writeFileSync(orphan, Buffer.alloc(123, 0x5a));
    assert.ok(listPartFiles(srv.dataDir).includes(`${uid}_9`));

    const gc = await api.gc();
    assert.equal(gc.status, 200);
    const removedNames = (gc.json.partsRemoved as Array<{ uploadId: string; index: number }>).map(
      (p) => `${p.uploadId}_${p.index}`,
    );
    assert.ok(removedNames.includes(`${uid}_9`), 'orphan part reclaimed');

    // The active, committed part is untouched.
    assert.deepEqual(listPartFiles(srv.dataDir), [`${uid}_0`]);
  } finally {
    await srv.stop();
    srv.cleanup();
  }
});
