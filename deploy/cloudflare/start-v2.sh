#!/bin/sh
set -eu

DATA_DIR="${SERENEDB_DATA_DIR:-/var/lib/serenedb}"
SERENED_PORT="${SERENEDB_PORT:-7890}"
SERENED_PID=""

cleanup() {
    if [ -n "$SERENED_PID" ] && kill -0 "$SERENED_PID" 2>/dev/null; then
        kill -TERM "$SERENED_PID" 2>/dev/null || true
        wait "$SERENED_PID" 2>/dev/null || true
    fi
}
trap cleanup TERM INT EXIT

if [ "${SPICY_REGS_SQL_BACKEND:-serenedb}" != "duckdb" ]; then
    /opt/venv/bin/python /app/fetch_serenedb_meta.py

    serened \
        --server_directory="$DATA_DIR" \
        --listen="postgres://127.0.0.1:${SERENED_PORT}" \
        --require_existing \
        --max_temp_directory_size="${SERENEDB_MAX_TEMP_SIZE:-4GiB}" \
        --log_level="${SERENEDB_LOG_LEVEL:-warning}" &
    SERENED_PID=$!

    /opt/venv/bin/python - "$SERENED_PORT" "$SERENED_PID" <<'PY'
import os, socket, sys, time
port = int(sys.argv[1])
pid = int(sys.argv[2])
deadline = time.monotonic() + 20.0
while time.monotonic() < deadline:
    try:
        os.kill(pid, 0)
    except OSError:
        print("start-v2: serened exited prematurely during startup", file=sys.stderr)
        sys.exit(1)
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.2):
            sys.exit(0)
    except OSError:
        time.sleep(0.05)
print(f"start-v2: timed out waiting for serened on 127.0.0.1:{port}", file=sys.stderr)
sys.exit(1)
PY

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
fi

/opt/venv/bin/uvicorn spicy_regs.mcp_server:build_app \
    --factory \
    --host 0.0.0.0 \
    --port "${PORT:-8080}" &
UVICORN_PID=$!

# Monitor both children: if either exits unexpectedly, tear down and fail fast.
while kill -0 "$UVICORN_PID" 2>/dev/null; do
    if [ -n "$SERENED_PID" ] && ! kill -0 "$SERENED_PID" 2>/dev/null; then
        echo "start-v2: serened exited unexpectedly; stopping uvicorn" >&2
        kill -TERM "$UVICORN_PID" 2>/dev/null || true
        wait "$UVICORN_PID" 2>/dev/null || true
        exit 1
    fi
    sleep 1
done

wait "$UVICORN_PID"
