#!/usr/bin/env bash
# KoveerBridge safe previous-run cleanup

set -Eeuo pipefail
cd "$(dirname "$0")"

PROJECT_DIR="$(pwd -P)"

echo
echo "======================================"
echo " KoveerBridge SAFE CLEANUP"
echo "======================================"
echo "Project: $PROJECT_DIR"
echo
echo "This will preserve all market data,"
echo "CSV/HST history, HAR and configuration."
echo

if [ "${1:-}" != "--yes" ]; then
    read -r -p "Stop services and clean old runtime files? [y/N] " answer
    case "$answer" in
        y|Y|yes|YES) ;;
        *) echo "Cancelled."; exit 0 ;;
    esac
fi

# Stop only this project's services.
if [ ! -f stop.sh ]; then
    echo "[ERROR] stop.sh not found. Aborting."
    exit 1
fi

echo
echo "[1/4] Stopping project services..."

if ! bash ./stop.sh; then
    echo "[ERROR] Stop failed. No cleanup performed."
    exit 1
fi

# Do not clean if a recorded process is still alive.
for f in run/*.pid; do
    [ -f "$f" ] || continue
    pid="$(cat "$f" 2>/dev/null || true)"

    if [[ "$pid" =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null; then
        echo "[ERROR] Process $pid is still alive."
        exit 1
    fi
done

echo "[2/4] Cleaning old logs..."

if [ -d logs ]; then
    find logs -type f \
        \( -name '*.log' -o -name '*.log.*' \) \
        -delete
fi

echo "[3/4] Cleaning old PID files..."

if [ -d run ]; then
    find run -maxdepth 1 -type f -name '*.pid' -delete
fi

echo "[4/4] Cleaning Python temporary files..."

find "$PROJECT_DIR" -type d \
    \( -name '__pycache__' -o -name '.pytest_cache' \) \
    -prune -exec rm -rf -- {} +

find "$PROJECT_DIR" -type f \
    \( -name '*.pyc' -o -name '*.pyo' \) \
    -delete

echo
echo "======================================"
echo " CLEANUP COMPLETED"
echo "======================================"
echo "Market data preserved."
echo "CSV/HST history preserved."
echo "Session credentials preserved."
echo "Project source preserved."
echo
