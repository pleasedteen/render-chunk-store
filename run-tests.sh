#!/usr/bin/env bash
#
# One-command test entry point for the render-cache object store.
#
#   ./run-tests.sh          (or: npm test)
#
# Runs the Node.js built-in test runner against every test/*.test.ts file
# (TypeScript is executed directly by Node >= 22.6 type stripping; there are
# no npm dependencies to install). Each suite spawns the real server process
# on an ephemeral port with a private data directory, including SIGKILL
# crash-recovery scenarios.
#
# The whole suite is designed to finish well under 80 seconds.
set -u

cd "$(dirname "$0")" || exit 2

NODE_BIN="${NODE:-node}"

echo "=============================================================="
echo " Render cache object store — test run"
echo " time: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo " node: $("$NODE_BIN" --version 2>&1)"
echo " cwd : $(pwd)"
echo "=============================================================="

# Fail fast with a clear message on an unsupported Node.
NODE_MAJOR="$("$NODE_BIN" -p 'process.versions.node.split(".")[0]' 2>/dev/null || echo 0)"
if [ "${NODE_MAJOR}" -lt 22 ] 2>/dev/null; then
  echo "ERROR: Node.js >= 22 is required (native TypeScript + node:sqlite)." >&2
  exit 2
fi

# Clean any leftover server from a previous aborted run on the default data
# dir is intentionally NOT done here: tests use private temp directories.

START_SECONDS="${SECONDS}"

# shellcheck disable=SC2046
NODE_NO_WARNINGS=1 "$NODE_BIN" --test \
  --test-reporter=spec \
  --test-reporter-destination=stdout \
  test/01-dedup-api.test.ts \
  test/02-progress-resume-abort.test.ts \
  test/03-publish-delete.test.ts \
  test/04-concurrency-gc-download.test.ts \
  test/05-crash-recovery.test.ts \
  test/06-byte-offset-resume.test.ts \
  test/07-offset-crash-gc.test.ts
TEST_RC=$?

ELAPSED_S=$((SECONDS - START_SECONDS))
ELAPSED_MS=$((ELAPSED_S * 1000))

echo "=============================================================="
if [ "$TEST_RC" -eq 0 ]; then
  echo " RESULT: ALL TESTS PASSED  (${ELAPSED_S}s)"
else
  echo " RESULT: TESTS FAILED (exit=${TEST_RC})  (${ELAPSED_S}s)"
fi
if [ "$ELAPSED_MS" -gt 80000 ]; then
  echo " WARNING: suite took ${ELAPSED_S}s, exceeding the 80s budget"
fi
echo "=============================================================="

exit "$TEST_RC"
