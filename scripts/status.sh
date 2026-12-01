#!/usr/bin/env bash
# status.sh — show ingest pipeline status
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOGS_DIR="$SCRIPT_DIR/../logs"
FAILED_JSON="$LOGS_DIR/failed.json"
LAST_SYNC_FILE="$LOGS_DIR/last_sync"
MANIFEST_R2_KEY="ingest/manifest.json"
TMP_MANIFEST=$(mktemp)
trap 'rm -f "$TMP_MANIFEST"' EXIT

# Load .env if present
[[ -f "$SCRIPT_DIR/../.env" ]] && set -a && source "$SCRIPT_DIR/../.env" && set +a

for v in R2_ACCOUNT_ID R2_ACCESS_KEY_ID R2_SECRET_ACCESS_KEY R2_BUCKET_NAME; do
    if [[ -z "${!v:-}" ]]; then
        echo "WARNING: $v not set — cannot fetch manifest from R2" >&2
        SKIP_R2=true
        break
    fi
done

export AWS_ACCESS_KEY_ID="${R2_ACCESS_KEY_ID:-}"
export AWS_SECRET_ACCESS_KEY="${R2_SECRET_ACCESS_KEY:-}"
export AWS_DEFAULT_REGION="auto"
R2_ENDPOINT="https://${R2_ACCOUNT_ID:-placeholder}.r2.cloudflarestorage.com"

echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo " Same Company — Ingest Status"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

# Manifest (from R2)
if [[ "${SKIP_R2:-false}" == "false" ]]; then
    if aws s3 cp --endpoint-url "$R2_ENDPOINT" \
        "s3://${R2_BUCKET_NAME}/${MANIFEST_R2_KEY}" "$TMP_MANIFEST" --quiet 2>/dev/null; then
        manifest_count=$(python3 -c "import json; print(len(json.load(open('$TMP_MANIFEST'))))" 2>/dev/null || echo "?")
        echo ""
        echo "Manifest (R2):   $manifest_count song(s) ready to sync"
        if [[ "$manifest_count" =~ ^[0-9]+$ && "$manifest_count" -gt 0 ]]; then
            echo ""
            echo "Songs in manifest:"
            python3 - <<EOF
import json
songs = json.load(open('$TMP_MANIFEST'))
for s in songs:
    blocks = ', '.join(s.get('blocks', []))
    print(f"  [{s.get('ingested_at','?')[:10]}] {s.get('artist','?')} — {s.get('title','?')}  ({s.get('language','?')})  blocks=[{blocks}]  weight={s.get('weight','?')}")
EOF
        fi
    else
        echo ""
        echo "Manifest (R2):   not found (no songs ingested yet)"
    fi
else
    echo ""
    echo "Manifest (R2):   skipped (R2 credentials not set)"
fi

# Failed songs
echo ""
if [[ -f "$FAILED_JSON" ]]; then
    fail_count=$(python3 -c "import json; print(len(json.load(open('$FAILED_JSON'))))" 2>/dev/null || echo "?")
    if [[ "$fail_count" == "0" ]]; then
        echo "Failed songs:    none"
    else
        echo "Failed songs:    $fail_count (run ./scripts/ingest.sh --retry)"
        python3 - <<EOF
import json
failures = json.load(open('$FAILED_JSON'))
for f in failures:
    print(f"  [{f.get('failed_at','?')[:19]}] {f.get('artist','?')} — {f.get('title','?')}  error: {f.get('error','?')}")
EOF
    fi
else
    echo "Failed songs:    none"
fi

# Last sync
echo ""
if [[ -f "$LAST_SYNC_FILE" ]]; then
    last_sync=$(cat "$LAST_SYNC_FILE")
    echo "Last sync:       $last_sync"
else
    echo "Last sync:       never (run ./scripts/sync.sh)"
fi

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
