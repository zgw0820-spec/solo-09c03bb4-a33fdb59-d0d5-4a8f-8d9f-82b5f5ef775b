#!/usr/bin/env bash
# Reproducible local self-test for the h2 manifest-prefetch demo.
#
#   bash scripts/selftest.sh
#
# It (1) runs the pure-logic unit tests, (2) starts app.server on a test port
# with fast timings, (3) runs app.prefetch_client --mode all and asserts the
# JSON report says every scenario passed, and (4) runs a short regression of
# the legacy weighted-priority demo client. The server is stopped afterwards.
#
# In the Docker image `h2` is installed; on a bare host install
# `pip install -r requirements.txt` first. If h2 is not importable but a
# wheel extraction exists at /tmp/h2lib (this dev sandbox), it is added to
# PYTHONPATH automatically.
set -u -o pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PY="${PYTHON:-python3}"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
if ! "$PY" -c "import h2" 2>/dev/null && [ -d /tmp/h2lib ]; then
  export PYTHONPATH="/tmp/h2lib:$PYTHONPATH"
fi

PORT="${SELFTEST_PORT:-18080}"
WORK="$(mktemp -d /tmp/h2-selftest-XXXXXX)"
SERVER_LOG="$WORK/server.log"
CLIENT_LOG="$WORK/client.log"
LEGACY_LOG="$WORK/legacy.log"
REPORT="$WORK/report.json"
DELIVERED="$WORK/delivered"
SERVER_PID=""

cleanup() {
  if [ -n "$SERVER_PID" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

echo "== [1/4] unit tests (manifest + scheduler) =="
"$PY" -m unittest app.test_manifest app.test_scheduler -v || {
  echo "UNIT TESTS FAILED" >&2; exit 1; }

echo "== [2/4] starting server on port $PORT (workdir $WORK) =="
H2_PORT="$PORT" \
H2_ROUND_BUDGET=16384 H2_ROUND_INTERVAL=0.05 H2_MAX_FRAME_PAYLOAD=16384 \
MANIFEST_DELAY_HIT=0.8 MANIFEST_DELAY_SWITCH=0.8 \
MANIFEST_DELAY_STAGED_FULL=2.0 MANIFEST_DELAY_FAIL=0.15 \
DELIVERY_DIR="$DELIVERED" \
"$PY" -m app.server >"$SERVER_LOG" 2>&1 &
SERVER_PID=$!

"$PY" - "$ROOT" "$PORT" <<'PYEOF'
import sys, time
sys.path.insert(0, sys.argv[1])
from app.healthcheck import probe
port = int(sys.argv[2])
for _ in range(50):
    if probe(port=port, timeout=1.0):
        print("server healthy")
        raise SystemExit(0)
    time.sleep(0.2)
print("server did not become healthy", file=sys.stderr)
raise SystemExit(1)
PYEOF
if [ $? -ne 0 ]; then
  echo "SERVER LOG:"; cat "$SERVER_LOG"; exit 1
fi

echo "== [3/4] prefetch client --mode all =="
"$PY" -m app.prefetch_client --mode all --host 127.0.0.1 --port "$PORT" \
  --out-dir "$DELIVERED" --report-json "$REPORT" \
  >"$CLIENT_LOG" 2>&1
CLIENT_RC=$?
tail -n 20 "$CLIENT_LOG"
if [ "$CLIENT_RC" -ne 0 ]; then
  echo "PREFETCH CLIENT EXITED $CLIENT_RC; full log: $CLIENT_LOG" >&2
  exit 1
fi

"$PY" - "$REPORT" <<'PYEOF'
import json, sys
report = json.load(open(sys.argv[1]))
assert report["all_passed"] is True, report
for mode in report["modes"]:
    assert mode["passed"], mode
    print(f"  {mode['mode']:<14} PASS  resolution={mode['resolution']}")
# The staging-full scenario must have sent at least one RST for the canceled
# cap-blocked candidate and delivered the selected artifact.
stage = next(m for m in report["modes"] if m["mode"] == "staged-full")
assert stage["resolution"] == "continue-reading", stage
assert stage["resets_sent"], "expected an RST for the canceled prefetched candidate"
assert stage["delivered"] and stage["delivered"]["verified"], stage
assert stage["normal"] and stage["normal"]["ring_checksum_ok"], stage["normal"]
fail = next(m for m in report["modes"] if m["mode"] == "fail")
assert fail["resolution"] == "manifest-failure-cleanup", fail
assert fail["cleanup"]["staging_used_after"] == 0, fail["cleanup"]
print("report assertions OK")
PYEOF
if [ $? -ne 0 ]; then
  echo "REPORT ASSERTIONS FAILED; client log: $CLIENT_LOG" >&2
  exit 1
fi

echo "   delivered files:"
ls -1 "$DELIVERED" | sed 's/^/     /'
for f in "$DELIVERED"/*.bin; do
  [ -e "$f" ] && sha256sum "$f" | sed 's/^/     /'
done

echo "== [4/4] legacy weighted demo regression (heavier run so PRIORITY/pause land in-flight) =="
"$PY" -m app.demo_client --host 127.0.0.1 --port "$PORT" \
  --size 3000000 --window 12288 --stagger 0.1 \
  --boost-at 1.0 --pause-at 2.0 --resume-at 4.5 \
  --report-interval 1.0 >"$LEGACY_LOG" 2>&1
LEGACY_RC=$?
grep -E "PER-STREAM RESULTS|A-default|B-boosted|C-paused|Interpretation" "$LEGACY_LOG" | tail -12 || true
if [ "$LEGACY_RC" -ne 0 ]; then
  echo "LEGACY DEMO FAILED (rc=$LEGACY_RC); log: $LEGACY_LOG" >&2
  tail -40 "$LEGACY_LOG"
  exit 1
fi
# The report table has one row per stream with an integrity column; any FAIL
# means the deterministic ring payload was corrupted.
if grep -E "^(A-default|B-boosted|C-paused)" "$LEGACY_LOG" | grep -q "FAIL"; then
  echo "legacy demo reported an integrity FAILURE" >&2
  exit 1
fi
if ! grep -E "^(A-default|B-boosted|C-paused)" "$LEGACY_LOG" | grep -q "ok"; then
  echo "legacy demo integrity rows not found" >&2
  exit 1
fi
# Evidence that the original PRIORITY + pause/window-block machinery still ran
# against the hardened server (informational: timing can vary on slow CI).
if grep -q "PRIORITY stream 3: weight 16 -> 128" "$SERVER_LOG"; then
  echo "   legacy PRIORITY weight change observed server-side"
else
  echo "   NOTE: legacy PRIORITY log not observed (streams may have finished first)"
fi
if grep -q "window_blocked=\[5\]" "$SERVER_LOG"; then
  echo "   legacy pause window-block/re-gift observed server-side"
fi

echo
echo "SELFTEST OK. logs/report kept under $WORK"
exit 0
