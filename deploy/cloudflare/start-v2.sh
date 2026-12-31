#!/bin/sh
set -eu

DATA_DIR="${SERENEDB_DATA_DIR:-/var/lib/serenedb}"
SERENED_PORT="${SERENEDB_PORT:-7890}"
SERENED_PID=""
UVICORN_PID=""
WATCH_PID=""
SHUTTING_DOWN=0

stop_watcher() {
    if [ -n "$WATCH_PID" ] && kill -0 "$WATCH_PID" 2>/dev/null; then
        kill -TERM "$WATCH_PID" 2>/dev/null || true
        wait "$WATCH_PID" 2>/dev/null || true
    fi
}

shutdown_gracefully() {
    SHUTTING_DOWN=1
    stop_watcher
    # Drain FastMCP/uvicorn first while serened is still serving in-flight queries.
    if [ -n "$UVICORN_PID" ] && kill -0 "$UVICORN_PID" 2>/dev/null; then
        kill -TERM "$UVICORN_PID" 2>/dev/null || true
        wait "$UVICORN_PID" 2>/dev/null || true
    fi
    if [ -n "$SERENED_PID" ] && kill -0 "$SERENED_PID" 2>/dev/null; then
        kill -TERM "$SERENED_PID" 2>/dev/null || true
        wait "$SERENED_PID" 2>/dev/null || true
    fi
    exit 0
}

cleanup_on_exit() {
    if [ "$SHUTTING_DOWN" = "1" ]; then
        return 0
    fi
    stop_watcher
    if [ -n "$UVICORN_PID" ] && kill -0 "$UVICORN_PID" 2>/dev/null; then
        kill -TERM "$UVICORN_PID" 2>/dev/null || true
        wait "$UVICORN_PID" 2>/dev/null || true
    fi
    if [ -n "$SERENED_PID" ] && kill -0 "$SERENED_PID" 2>/dev/null; then
        kill -TERM "$SERENED_PID" 2>/dev/null || true
        wait "$SERENED_PID" 2>/dev/null || true
    fi
}

trap shutdown_gracefully TERM INT
trap cleanup_on_exit EXIT

if [ "${SPICY_REGS_SQL_BACKEND:-serenedb}" != "duckdb" ]; then
    /opt/venv/bin/python /app/fetch_serenedb_meta.py

    if [ -z "${SERENEDB_DSN:-}" ]; then
        SERENEDB_DSN="$(/opt/venv/bin/python - "$SERENED_PORT" <<'PY'
import os, sys
from urllib.parse import quote
role = quote(os.environ.get("SERENEDB_RO_ROLE", "spicy_mcp_ro"), safe="")
pw = quote(os.environ.get("SERENEDB_RO_PASSWORD", ""), safe="")
port = sys.argv[1]
auth = f"{role}:{pw}" if pw else role
print(f"postgresql://{auth}@127.0.0.1:{port}/postgres")
PY
)"
        export SERENEDB_DSN
    fi

    # --max_temp_directory_size bounds both query spill files and evicted R2 block
    # cache entries on the container's ephemeral disk.
    serened \
        --server_directory="$DATA_DIR" \
        --listen="postgres://127.0.0.1:${SERENED_PORT}" \
        --require_existing \
        --max_temp_directory_size="${SERENEDB_MAX_TEMP_SIZE:-4GiB}" \
        --log_level="${SERENEDB_LOG_LEVEL:-warning}" &
    SERENED_PID=$!

    # Verify real PostgreSQL wire readiness & spicy_mcp_ro authentication before
    # exposing :8080 so traffic never lands during WAL replay or misconfigured auth.
    /opt/venv/bin/python - "$SERENED_PID" <<'PY'
import os, sys, time
import psycopg

pid = int(sys.argv[1])
dsn = os.environ["SERENEDB_DSN"]
deadline = time.monotonic() + 25.0
last_err = ""
while time.monotonic() < deadline:
    try:
        os.kill(pid, 0)
    except OSError:
        print("start-v2: serened exited prematurely during startup", file=sys.stderr)
        sys.exit(1)
    try:
        with psycopg.connect(dsn, autocommit=False, connect_timeout=2) as conn:
            row = conn.execute("SELECT 1").fetchone()
            conn.rollback()
            if row == (1,):
                sys.exit(0)
    except Exception as exc:
        last_err = f"{type(exc).__name__}: {exc}"
        time.sleep(0.1)
print(f"start-v2: timed out waiting for serened SQL readiness ({last_err})", file=sys.stderr)
sys.exit(1)
PY

    # Exits 0 when the index build publishes a new version (see the monitor loop).
    # Started here because it needs the read-only R2 keys that are scrubbed below.
    /opt/venv/bin/python /app/fetch_serenedb_meta.py --watch &
    WATCH_PID=$!
fi

# Scrub R2 and raw password env vars before launching internet-facing uvicorn;
# serened already holds its read-only catalog secret and uvicorn only needs SERENEDB_DSN.
unset R2_RO_ACCESS_KEY_ID R2_RO_SECRET_ACCESS_KEY R2_ACCESS_KEY_ID R2_SECRET_ACCESS_KEY SERENEDB_RO_PASSWORD

# MCP clients can hold a GET /mcp stream open for hours, and uvicorn waits for
# open streams by default, so a stop needs a limit.
/opt/venv/bin/uvicorn spicy_regs.mcp_server:build_app \
    --factory \
    --timeout-graceful-shutdown "${SPICY_REGS_DRAIN_SECONDS:-30}" \
    --host 0.0.0.0 \
    --port "${PORT:-8080}" \
    --proxy-headers \
    --forwarded-allow-ips='*' &
UVICORN_PID=$!

# Monitor both children: if either exits unexpectedly, tear down and fail fast.
while kill -0 "$UVICORN_PID" 2>/dev/null; do
    if [ -n "$SERENED_PID" ] && ! kill -0 "$SERENED_PID" 2>/dev/null; then
        echo "start-v2: serened exited unexpectedly; stopping uvicorn" >&2
        kill -TERM "$UVICORN_PID" 2>/dev/null || true
        wait "$UVICORN_PID" 2>/dev/null || true
        exit 1
    fi
    if [ -n "$WATCH_PID" ] && ! kill -0 "$WATCH_PID" 2>/dev/null; then
        # A new index loads only at boot, so stop: the Worker boots this container
        # again on the next request. If the watcher failed, keep serving instead.
        if wait "$WATCH_PID"; then
            echo "start-v2: a new index is published; stopping so the next boot loads it"
            WATCH_PID=""
            shutdown_gracefully
        fi
        echo "start-v2: index watcher failed; new indexes load at the next restart" >&2
        WATCH_PID=""
    fi
    sleep 1
done

wait "$UVICORN_PID"
