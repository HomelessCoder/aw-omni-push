#!/usr/bin/env bash
# Start ActivityWatch (server + awatcher) and send data to Omnismith every
# INTERVAL_MIN minutes. Everything runs in this terminal. Ctrl+C stops all.
# Nothing is installed and nothing starts at login.
#
# Settings (environment variables, all optional):
#   AW_DIR        unzipped ActivityWatch folder  (default ~/.local/opt/activitywatch)
#   AW_PORT       ActivityWatch port             (default 5600)
#   CONFIG        push config                    (default config.json next to this file)
#   INTERVAL_MIN  minutes between pushes         (default 1)
#   LOG_DIR       logs                           (default ~/.aw-omni-push)
#   AW_DB         ActivityWatch database file    (default: ActivityWatch's own default)
#   DRY_RUN=1     read ActivityWatch, send nothing to Omnismith
set -u

HERE="$(cd "$(dirname "$0")" && pwd)"
AW_DIR="${AW_DIR:-$HOME/.local/opt/activitywatch}"
AW_PORT="${AW_PORT:-5600}"
CONFIG="${CONFIG:-$HERE/config.json}"
INTERVAL_MIN="${INTERVAL_MIN:-1}"
LOG_DIR="${LOG_DIR:-$HOME/.aw-omni-push}"
AW_URL="http://127.0.0.1:$AW_PORT"
DB_ARGS=(); [ -n "${AW_DB:-}" ] && DB_ARGS=(--dbpath "$AW_DB")
PUSH_ARGS=(); [ "${DRY_RUN:-0}" = 1 ] && PUSH_ARGS=(--dry-run)

die() { echo "run-day: $*" >&2; exit 1; }

[ -x "$AW_DIR/aw-server-rust/aw-server-rust" ] ||
    die "ActivityWatch not found in $AW_DIR (see README: 'Тест на один день')"
[ -f "$CONFIG" ] || die "config not found: $CONFIG. Copy config.example.json to config.json and edit it."
[ -n "${OMNI_TOKEN:-}" ] || die "OMNI_TOKEN is not exported. Run: export OMNI_TOKEN"
curl -fs "$AW_URL/api/0/info" >/dev/null &&
    die "something already listens on port $AW_PORT. Stop it or set AW_PORT"

mkdir -p "$LOG_DIR"
pids=()
cleanup() {
    trap - EXIT INT TERM
    echo
    echo "run-day: stopping ActivityWatch..."
    kill $(jobs -p) 2>/dev/null
    wait 2>/dev/null
    echo "run-day: stopped. Run one last push by hand if you want the last minutes:"
    echo "  AW_URL=$AW_URL python3 $HERE/aw_omni_push.py --config $CONFIG"
    exit 0
}
trap cleanup EXIT INT TERM

"$AW_DIR/aw-server-rust/aw-server-rust" --host 127.0.0.1 --port "$AW_PORT" \
    --webpath "$AW_DIR/aw-server-rust/static" "${DB_ARGS[@]}" >>"$LOG_DIR/aw-server.log" 2>&1 &
pids+=($!)

for _ in $(seq 30); do
    curl -fs "$AW_URL/api/0/info" >/dev/null && break
    sleep 1
done
curl -fs "$AW_URL/api/0/info" >/dev/null || die "aw-server did not start, see $LOG_DIR/aw-server.log"

"$AW_DIR/aw-awatcher" --host 127.0.0.1 --port "$AW_PORT" -vv >>"$LOG_DIR/awatcher.log" 2>&1 &
pids+=($!)

echo "run-day: ActivityWatch UI: $AW_URL"
echo "run-day: logs in $LOG_DIR (aw-server.log, awatcher.log, push.log)"
echo "run-day: first push in $INTERVAL_MIN min, then every $INTERVAL_MIN min. Ctrl+C stops all."

while true; do
    sleep $((INTERVAL_MIN * 60)) &
    wait $!
    for p in "${pids[@]}"; do
        kill -0 "$p" 2>/dev/null || die "an ActivityWatch process stopped, see $LOG_DIR"
    done
    echo "--- $(date '+%F %T') push" | tee -a "$LOG_DIR/push.log"
    AW_URL="$AW_URL" python3 "$HERE/aw_omni_push.py" --config "$CONFIG" "${PUSH_ARGS[@]}" 2>&1 | tee -a "$LOG_DIR/push.log"
    echo "--- exit code ${PIPESTATUS[0]}" | tee -a "$LOG_DIR/push.log"
done
