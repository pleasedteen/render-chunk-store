# Render Cache Object Store

A local HTTP object storage service for a rendering team's build node. Render
rounds produce cache **packages** that are split into content-addressed
**segments**. The service stores segment bytes once (SHA-256 addressed), lets
different tasks and versions reuse the same segments, preserves ordered
manifest positions (including duplicate positions), survives hard process
kills from confirmed progress, and actively reclaims space that no published
version, unfinished upload, or in-progress download still needs.

Built with **TypeScript + Node.js (built-in `http`, `node:sqlite`, `crypto`,
`fs`)** — **zero runtime npm dependencies**. TypeScript is executed directly by
Node 22.6+ type stripping; no build step and no `npm install` are required to
run the server or the tests.

---

## 1. One-command test run (≤ 80 s)

```bash
./run-tests.sh        # or: npm test
```

Runs 27 `node:test` cases across 7 suites, each spawning the real server
process on an ephemeral port with a private data directory, and prints a
readable ✓/✖ report plus the elapsed time. In this environment the whole run
takes **~14 s** (budget 80 s). Exit code is non-zero if any test fails.

The suites cover exactly the required scenarios:

| File | Coverage |
| --- | --- |
| `test/01-dedup-api.test.ts` | Manifest validation; ordered manifest; confirm positions in any order; SHA-256 verification of new bytes; mismatch rejection; cross-upload digest reuse; one file per unique digest; duplicate positions preserved on download; `PUT /segments`; incomplete-publish refusal |
| `test/02-progress-resume-abort.test.ts` | Progress query; **SIGKILL mid-session → restart → resume from confirmed positions**; restart readability; abort idempotency; abort removes upload roots; GC reclaims only unique segments |
| `test/03-publish-delete.test.ts` | Publish idempotency on retry (sequential **and concurrent**); stable original version id; download aliases; delete → `410` for new downloads; idempotent delete; shared-segment retention; tombstone survives restart |
| `test/04-concurrency-gc-download.test.ts` | **Slow download ∥ GC** reclaims unrelated segments while the download completes byte-exact; **delete during download + GC** protected by a download lease, headers-sent download finishes; **GC sweep ∥ concurrent upload/publish/download**; dry-run |
| `test/05-crash-recovery.test.ts` | **SIGKILL during confirmation**, **during publish** (retry returns the original persisted version id), and **during GC** (re-trigger after restart completes remaining cleanup) |
| `test/06-byte-offset-resume.test.ts` | **Byte-offset block upload & progress query**; resume after a broken connection; wrong-offset rejection (prefix never overwritten); **same-block retry incl. the last block is idempotent**; **concurrent same-offset PATCHes append exactly once**; hash-mismatch parts stay unpublished; half-finished parts are not reusable; whole-segment PUT + cross-session digest reuse; `X-Upload-Offset` header variant |
| `test/07-offset-crash-gc.test.ts` | **SIGKILL after a block ack → restart resumes at the committed offset**; unacknowledged tails truncated on startup; **GC reclaims abandoned-session half-finished parts while preserving active sessions' acknowledged prefixes**; orphan part-file sweep |

A strict typecheck is available with `npm run typecheck`
(`typescript` + `@types/node` are installed as dev tooling in this workspace;
the test command does not need them).

---

## 2. Start the server

Requirements: **Node.js ≥ 22.6** (developed and verified on Node 22.23).

```bash
npm start                         # listens on http://127.0.0.1:8080, DATA_DIR=./data
# or directly:
node src/index.ts
```

Configuration via environment variables:

| Variable | Default | Meaning |
| --- | --- | --- |
| `HOST` | `127.0.0.1` | Bind address (use `0.0.0.0` to expose on the network) |
| `PORT` | `8080` | TCP port; `0` = OS-assigned (the actual port is printed in the `STORAGE_READY` log line) |
| `DATA_DIR` | `./data` | Directory for `state.sqlite`, `segments/` and `parts/` |
| `FAULT_CRASH_ON_CONFIRM` | — | Fixture: `uploadId:index` — SIGKILL after that position's confirmation commits |
| `FAULT_CRASH_ON_BLOCK` | — | Fixture: `uploadId:index` — SIGKILL after one resumable block's offset commits (response lost) |
| `FAULT_CRASH_ON_PUBLISH` | — | Fixture: `uploadId` — SIGKILL after the publish transaction commits |
| `FAULT_GC_CRASH_AFTER` | — | Fixture: kill after N segment unlinks in a GC run |
| `DOWNLOAD_THROTTLE_MS` | `0` | Fixture: delay per 64 KiB download chunk (slow-download tests) |
| `GC_STEP_DELAY_MS` | `0` | Fixture: delay before each GC candidate (widens the sweep window) |

On startup the server creates the data layout and removes leftover temp parts
from any process that died previously. It also **reconciles resumable part
files**: each `parts/<uploadId>_<index>` is truncated back to its durably
acknowledged offset (dropping bytes a killed writer never committed) and
orphan files with no `parts` row are deleted. It handles `SIGTERM`/`SIGINT`
with a graceful close; crash tests use real `SIGKILL`.

### Local data fixture

```bash
npm run seed            # (re)create ./data with 2 published rounds + 1 active upload
node fixtures/seed-demo.ts /path/to/data
node fixtures/make-garbage.ts /path/to/data 12 16   # deleted version with N garbage segments
bash fixtures/fault-demo.sh                          # interactive GC-kill-and-resume walkthrough
```

The seeded `./data` in this repository is a ready-to-use local dataset:

```
data/
  state.sqlite            # versions, uploads, positions, parts, reference edges (SQLite, durable txns)
  segments/
    <sha256-hex>          # one content file per unique segment (only full, verified segments)
    tmp/                  # in-flight whole-segment upload parts (cleaned on startup)
  parts/
    <uploadId>_<index>    # resumable byte-offset part files (one per in-progress position)
```

---

## 3. HTTP API

All request/response bodies are JSON except segment bytes (`application/octet-stream`).
Every route is also available under an `/api` prefix (e.g. `POST /api/uploads`).
Errors look like:

```json
{ "error": { "code": "DIGEST_MISMATCH", "message": "DIGEST_MISMATCH",
             "details": { "expected": "…", "actual": "…" } } }
```

Common status codes: `200/201` success · `400` bad manifest/digest/JSON ·
`404` unknown session/position/version · `409` state conflict
(`POSITIONS_UNCONFIRMED`, `SEGMENT_CONTENT_MISSING`, `UPLOAD_ABORTED`, …) ·
`410` version deleted · `413` JSON body too large · `422` segment hash mismatch ·
`500` internal.

### Workflow at a glance

```
POST /uploads {manifest:[d0,d1,…]}        create ordered session (positions pinned)
        │
        ├── PATCH  /uploads/:uid/positions/:i/blocks   byte-offset resumable blocks
        │        GET    /uploads/:uid                   query acknowledged offset
        │        POST   /uploads/:uid/positions/:i/complete   hash-verify + confirm
        ├── PUT    /uploads/:uid/positions/:i          whole-segment upload (hash-checked) + confirm
        ├── PUT    /segments/:digest                   upload content-addressed bytes only
        └── POST   /uploads/:uid/positions/:i/confirm   confirm by digest reuse (no body)
        │         … positions may be confirmed in ANY order, repeatedly / resumably
        ▼
POST /uploads/:uid/publish                all positions confirmed → version id (idempotent)
        │
        ├── GET    /versions/:vid/content  download (manifest order, duplicates kept)
        ├── GET    /versions/:vid          metadata
        └── DELETE /versions/:vid          tombstone + drop version refs (in-flight downloads survive)
        │
POST /gc                                  actively reclaim unreferenced segments + abandoned parts
GET  /stats                               storage / root / lease / part counters
```

### 3.1 Health and introspection

```bash
curl -s http://127.0.0.1:8080/health
# {"ok":true,"service":"render-cache-object-store","pid":…,"time":…}

curl -s http://127.0.0.1:8080/stats
# { ok, stats: { dataDir, versions:{live,deleted}, uploads:{active,published,aborted},
#                segments:{files,bytes}, downloadLeases }, lastGc: … }

curl -s http://127.0.0.1:8080/versions
# { ok:true, versions:[ { id, uploadId, task, manifest:[…ordered…], bytes,
#                        segmentCount, createdAt, deletedAt } ] }
```

### 3.2 Create an upload session with an ordered manifest

The manifest is an ordered array of lowercase (or uppercase) hex SHA-256
digests, one per package position. Repeated digests are allowed and denote
duplicate positions that share one content file.

```bash
curl -s -X POST http://127.0.0.1:8080/uploads \
  -H 'content-type: application/json' \
  -d '{"task":"render-round-007","manifest":["3f9d…e2","a17c…09","3f9d…e2"]}'
```

Response `201`:

```json
{ "ok": true, "uploadId": "up_…",
  "upload": { "id": "up_…", "status": "active", "versionId": null,
    "manifest": ["3f9d…e2", "a17c…09", "3f9d…e2"],
    "positions": [
      { "index": 0, "digest": "3f9d…e2", "confirmed": false, "via": null,
        "bytes": null, "confirmedAt": null, "reusable": false },
      … ],
    "confirmedCount": 0, "total": 3 } }
```

Creating the session immediately records **reference edges**
`(digest, 'upload', uploadId)` for every manifest entry, so GC keeps all of the
session's segments even before individual positions are confirmed (the upload
is an unfinished reference per the contract).

### 3.3 Confirm positions in any order

Three equivalent ways; all are idempotent and durable:

**(a) Upload bytes directly to a position** — the streamed SHA-256 must equal
the manifest pin, otherwise `422 DIGEST_MISMATCH` and the bytes are discarded:

```bash
curl -s -X PUT --data-binary @segment-0.bin \
  http://127.0.0.1:8080/uploads/up_…/positions/0
# {"ok":true,"uploadId":"up_…","index":0,"digest":"3f9d…e2","confirmed":true,
#  "via":"upload","bytes":131072,"confirmedAt":…,"reusable":true}
```

**(b) Upload content addressed by digest first**, then confirm:

```bash
curl -s -X PUT --data-binary @segment-1.bin http://127.0.0.1:8080/segments/a17c…09
curl -s -X POST http://127.0.0.1:8080/uploads/up_…/positions/1/confirm \
  -H 'content-type: application/json' -d '{}'
```

**(c) Confirm reuse by digest only** — succeeds when the content file already
exists because a published version or another unfinished upload references
that digest. No bytes are sent:

```bash
curl -s -X POST http://127.0.0.1:8080/uploads/up_…/positions/2/confirm \
  -H 'content-type: application/json' -d '{"digest":"3f9d…e2"}'
# 409 SEGMENT_CONTENT_MISSING { digest, hint } when the bytes are absent;
# upload them via (a)/(b) and retry.
```

An optional `{"digest": …}` body on the confirm route is cross-checked against
the manifest pin (`400 DIGEST_PIN_MISMATCH` if different).

**Progress / resume / abort:**

```bash
curl -s http://127.0.0.1:8080/uploads/up_…          # full position state + confirmedCount
curl -s -X POST http://127.0.0.1:8080/uploads/up_…/abort
# Abort removes the session's upload reference edges (idempotent; aborting a
# published session is 409). Its unique segments become GC-eligible.
```

Every confirmation is committed in its own SQLite transaction **before** the
HTTP response is sent, and segment bytes are fsynced and atomically renamed
into `segments/<digest>` first. A SIGKILL at any later point leaves all
already-confirmed positions resumable.

### 3.3.1 Byte-offset resumable uploads (PATCH blocks)

For large or flaky links a position can be uploaded one byte range at a time.
The server tracks one durable **acknowledged offset** per position; the client
can query it at any moment and continue from exactly that point.

**Append a block** — `PATCH /uploads/:uid/positions/:idx/blocks` with the
block bytes, using either an RFC-style header:

```bash
curl -s -X PATCH http://127.0.0.1:8080/uploads/up_x/positions/0/blocks \
  -H 'content-type: application/octet-stream' \
  -H 'content-range: bytes 0-2999/10000' \
  --data-binary @block-0.bin
# {"ok":true,"offset":3000,"length":10000,"complete":false,"reused":false,…}
```

or the equivalent `X-Upload-Offset: 0` / `X-Upload-Length: 10000` headers.
Use `*` for the total (`bytes 0-2999/*`) when the length is not known yet and
declare it at completion.

**Resume** after a dropped connection — query the session, read
`positions[i].part.offset`, and PATCH the next block at that offset:

```bash
curl -s http://127.0.0.1:8080/uploads/up_x          # → part.offset = 3000
curl -s -X PATCH …/positions/0/blocks \
  -H 'content-range: bytes 3000-6999/10000' --data-binary @block-1.bin
```

Rules and guarantees:

- A block is appended **only** when it starts at the acknowledged offset.
  Anything else is `409 OFFSET_MISMATCH` (with `details.expected`), so a
  stale writer can never overwrite or duplicate the confirmed prefix.
- Re-sending a block whose bytes are already acknowledged is an
  **idempotent no-op** (`"reused": true`, nothing written). This covers a
  lost response on **every** block, **including the last one**: retried after
  auto-finalisation, it still returns `200` and never appends twice.
- Concurrent PATCHes at the same offset are serialised per position; exactly
  one appends and the rest get the idempotent response.
- When the final block reaches the declared length the whole part is
  SHA-256 verified against the manifest pin and, on success, atomically
  placed in `segments/` and the position confirmed. A mismatch returns
  `422 DIGEST_MISMATCH` and leaves the part unconfirmed (discard it with
  `DELETE …/part` and re-upload). **Half-finished parts are never published
  or reusable by other sessions** — only complete, hash-verified segments
  enter the content store.
- If the total length was sent as `*`, finish explicitly:
  `POST …/positions/:idx/complete` with `{"length": 10000}` (also idempotent).
- Durability per block: bytes are written and `fsync`ed to
  `parts/<uploadId>_<idx>`, *then* the offset is committed in a SQLite
  transaction. A SIGKILL after the commit (but before the response) leaves
  the prefix resumable; a SIGKILL mid-write leaves unacknowledged bytes that
  startup reconciliation truncates back to the committed offset.

### 3.4 Publish (idempotent per session)

```bash
curl -s -X POST http://127.0.0.1:8080/uploads/up_…/publish
# 201 {"ok":true,"alreadyPublished":false,"versionId":"ver_…","version":{…}}
```

If any position is unconfirmed → `409 POSITIONS_UNCONFIRMED` with
`details.missing` indexes. The check, version-id generation, version row,
version reference edges, upload-edge removal and upload-state flip happen in
**one SQLite transaction**. The generated `versionId` is persisted inside that
transaction, so **retrying publish on the same session — including after a lost
response or a crash immediately after commit — always returns the original
version identifier** (`200`, `alreadyPublished:true`). Concurrent retries
converge on the same id and create exactly one version row.

### 3.5 Download by version id

```bash
curl -sS -OJ http://127.0.0.1:8080/versions/ver_…/content
# aliases: GET /versions/:vid/download  and  GET /download/:vid
```

Response: `200 application/octet-stream` with headers
`X-Version-Id`, `X-Upload-Id`, `X-Segment-Count`, `X-Package-Bytes` and
`Content-Disposition: attachment; filename="ver_….bin"`. The body is the
segments concatenated **in manifest order**, so repeated positions are emitted
repeatedly. Downloads are streamed with 64 KiB reads and backpressure; an
optional `DOWNLOAD_THROTTLE_MS` paces chunks for fixtures.

Metadata only: `GET /versions/:vid` (200 JSON; `410 VERSION_DELETED` after
deletion; `404` for unknown ids).

### 3.6 Delete by version id

```bash
curl -s -X DELETE http://127.0.0.1:8080/versions/ver_…
# {"ok":true,"id":"ver_…","deleted":true,"already":false}
```

Deletion is a transaction that sets `deleted_at` (tombstone retained) and
removes the version's `refs` edges. It is idempotent. Afterwards:

- new metadata/download requests receive `410 VERSION_DELETED`;
- a download that already received its `200` headers holds an in-memory
  **download lease** over its manifest digests; GC will not unlink those
  files and the stream completes byte-exact even if delete + GC run during it;
- after the download ends the lease is released and the next GC reclaims the
  now-unreferenced segments.

### 3.7 Active garbage collection

```bash
curl -s -X POST 'http://127.0.0.1:8080/gc'
# { "ok":true, "dryRun":false, "scanned":18, "removedCount":10,
#   "freedBytes":20971520,
#   "removed":[{"digest":"…","bytes":204800}, …],
#   "durationMs":12, "finishedAt":… }
#
# Resumable-part reclaim is reported in the same object:
#   "partsRemovedCount":1,"partsFreedBytes":3000,
#   "partsRemoved":[{"uploadId":"up_abandoned","index":0,"bytes":3000}]

curl -s -X POST 'http://127.0.0.1:8080/gc?dryRun=1'   # report only, unlink nothing
curl -s http://127.0.0.1:8080/gc/last                 # last GC result
```

Live set at deletion time = digests with a row in `refs`
(`version` edges for non-deleted versions + `upload` edges for active
sessions) **union** digests covered by active download leases. The sweep is a
pure recomputation over the directory and the durable root set, so it is
**restartable**: a SIGKILL mid-sweep leaves some files; calling `POST /gc`
again removes the remainder (already-unlinked files are simply absent).

**Resumable-part reclaim.** In the same run the sweep visits `parts/`. A part
file is kept only while its owning session is still **active**, so its
acknowledged prefix stays resumable. Parts belonging to aborted or published
sessions, and orphan files with no durable `parts` row, are unlinked and
their rows deleted. Their digests were never confirmed, so they can never be
published or reused — reclaiming them removes only genuine half-finished
work. The result reports these separately in `partsRemoved` /
`partsRemovedCount` / `partsFreedBytes`.

Concurrency design:

- The GC loop yields to the event loop between files (and optionally sleeps
  per candidate), so concurrent HTTP uploads/downloads are served throughout.
- For each candidate, the protection re-check and `unlinkSync` run in one
  synchronous event-loop turn (all SQLite access is synchronous
  `DatabaseSync`). State transitions are likewise synchronous transactions,
  so a delete/publish/abort cannot interleave between the GC check and unlink.
- Downloads register their lease and verify all files in the synchronous
  prefix before sending headers; streaming uses file paths that stay valid
  under the lease/root guarantees (and chunk copies avoid buffer reuse bugs).

---

## 4. Crash consistency model

| Event | Durable ordering | Recovery after SIGKILL |
| --- | --- | --- |
| Segment upload | stream to `segments/tmp/…` → hash verify → fsync file → atomic rename to `segments/<digest>` → fsync directory → SQLite position commit (FULL synchronous) | Uncommitted position can be re-uploaded; renamed-but-uncommitted content is harmless and reused; `tmp/` is wiped on next start |
| Resumable block | append to `parts/<uid>_<idx>` → fsync file → SQLite commit of new `parts.offset` | `GET /uploads/:id` reports the committed offset; the same block is simply re-PATCHed. Unacknowledged tail bytes (write landed, commit did not) are truncated on startup |
| Part finalisation | hash verify full part → place in `segments/` → one txn confirming the position and deleting the `parts` row | Confirmed position survives; half-finished parts stay in `parts/` and are neither published nor reusable |
| Position confirm | SQLite transaction upsert `positions.confirmed=1` + update upload timestamp | `GET /uploads/:id` shows the confirmed position; client continues with the rest |
| Create session | txn inserts upload + all position rows + upload `refs` edges | Session and its manifest survive; all manifest digests remain GC roots |
| Publish | one txn: insert version + version refs, delete upload refs, set `upload.status='published'` and `version_id` | Retry returns the persisted `versionId`; version is fully readable |
| Delete version | one txn: tombstone + delete version refs | `410` after restart; in-flight downloads protected by leases |
| GC | per-file synchronous recheck + unlink (segment sweep + abandoned-part sweep) | Re-run `POST /gc`; idempotent and completes remaining cleanup |

The crash tests in `test/05-crash-recovery.test.ts` and
`test/07-offset-crash-gc.test.ts` arm the exact injection points via
environment variables; `fixtures/fault-demo.sh` runs the GC case as a visible
shell walkthrough.

---

## 5. Project layout

```
package.json            scripts: start / seed / test / typecheck
run-tests.sh            the one-command, ≤80s test entry point (npm test)
tsconfig.json           strict TypeScript config (typecheck only; runtime strips types)
src/
  index.ts              process entry: env, Store, HTTP server, signal handling
  server.ts             routing + handlers + resumable block locks + download pump + hashing
  store.ts              SQLite schema/transactions/DTOs + segment files + resumable part files
  gc.ts                 DownloadLeases + restartable segment & abandoned-part sweep
  faults.ts             fault-injection config and SIGKILL helper
  digest.ts             SHA-256 + manifest validation
  http.ts               JSON/body helpers
  util.ts               ApiError / ids / sleep
test/
  harness.ts            spawns real servers, Api client, content + SQLite helpers
  01-dedup-api.test.ts
  02-progress-resume-abort.test.ts
  03-publish-delete.test.ts
  04-concurrency-gc-download.test.ts
  05-crash-recovery.test.ts
  06-byte-offset-resume.test.ts
  07-offset-crash-gc.test.ts
fixtures/
  seed-demo.ts          build the local ./data dataset
  make-garbage.ts       build deleted-version garbage for GC experiments
  fault-demo.sh         SIGKILL-during-GC → restart → resume-cleanup walkthrough
data/                   seeded local data (state.sqlite + content segments)
```

## 6. Notes

- The service binds `127.0.0.1` by default for local build-node use; set `HOST=0.0.0.0`
  only on a trusted network. There is no authentication because the contract is
  a local single-node cache; add a reverse proxy/auth if exposed.
- Segment digests are SHA-256 of the exact segment bytes; the manifest is the
  only ordering source. The service never re-chunks or reorders content.
- `node:sqlite` prints an experimental warning on Node 22; the test runner and
  harness set `NODE_NO_WARNINGS=1`. The API surface used here
  (`DatabaseSync`, `exec`, `prepare`, `run/get/all`) is stable within Node 22.
