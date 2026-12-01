#!/usr/bin/env bash
# sync.sh — import manifest from R2 into the prod SQLite DB on Fly
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOGS_DIR="$SCRIPT_DIR/../logs"
LAST_SYNC_FILE="$LOGS_DIR/last_sync"

FLY_APP="${FLY_APP:-samecompany}"

mkdir -p "$LOGS_DIR"

echo "Syncing manifest → prod DB (app: $FLY_APP)"

if ! command -v fly &>/dev/null; then
    echo "ERROR: fly CLI not installed — https://fly.io/docs/hands-on/install-flyctl/" >&2
    exit 1
fi

fly ssh console --app "$FLY_APP" -C "/app/scheduler import-r2"

date -u +%Y-%m-%dT%H:%M:%SZ > "$LAST_SYNC_FILE"
echo "Sync complete. Timestamp written to $LAST_SYNC_FILE"
