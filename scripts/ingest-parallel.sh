#!/usr/bin/env bash
# ingest-parallel.sh — split a batch file and run N parallel ingest workers
# Each worker writes to its own manifest key to avoid race conditions.
# After all workers finish, chunk manifests are merged into ingest/manifest.json.
#
# Usage:
#   ./scripts/ingest-parallel.sh --batch ccm_batch.json
#   ./scripts/ingest-parallel.sh --batch ccm_batch.json --workers 6
#   ./scripts/ingest-parallel.sh --batch ccm_batch.json --workers 4 --force
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOGS_DIR="$SCRIPT_DIR/../logs"
mkdir -p "$LOGS_DIR"

WORKERS=4
BATCH_FILE=""
FORCE_FLAG=""
RESUME=false
STAGGER=10  # seconds between worker starts to avoid YouTube rate limiting

while [[ $# -gt 0 ]]; do
    case "$1" in
        --workers) WORKERS="$2"; shift 2 ;;
        --batch)   BATCH_FILE="$2"; shift 2 ;;
        --force)   FORCE_FLAG="--force"; shift ;;
        --resume)  RESUME=true; shift ;;
        --stagger) STAGGER="$2"; shift 2 ;;
        -h|--help)
            echo "Usage: $0 --batch <file> [--workers N] [--force] [--resume] [--stagger S]" >&2
            echo "  --workers N   parallel workers (default 4)" >&2
            echo "  --stagger S   seconds between worker starts to avoid YT rate limiting (default 10)" >&2
            echo "  --resume      skip songs already in ingest/manifest.json (re-run safety)" >&2
            exit 0 ;;
        *) echo "Unknown flag: $1" >&2; exit 1 ;;
    esac
done

if [[ -z "$BATCH_FILE" ]]; then
    echo "ERROR: --batch is required" >&2
    exit 1
fi
if [[ ! -f "$BATCH_FILE" ]]; then
    echo "ERROR: batch file not found: $BATCH_FILE" >&2
    exit 1
fi

# Load .env if present
if [[ -f "$SCRIPT_DIR/../.env" ]]; then
    set -a
    source "$SCRIPT_DIR/../.env"
    set +a
fi

for v in R2_ACCOUNT_ID R2_ACCESS_KEY_ID R2_SECRET_ACCESS_KEY R2_BUCKET_NAME; do
    if [[ -z "${!v:-}" ]]; then
        echo "ERROR: missing required env: $v" >&2
        exit 1
    fi
done

R2_ENDPOINT="https://${R2_ACCOUNT_ID}.r2.cloudflarestorage.com"
export AWS_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID"
export AWS_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY"
export AWS_DEFAULT_REGION="auto"

# ── split batch into N chunks ────────────────────────────────────────────────
WORK_DIR=$(mktemp -d)
trap "rm -rf '$WORK_DIR'" EXIT

CHUNK_LIST_FILE="$WORK_DIR/chunks.txt"

python3 - "$BATCH_FILE" "$WORKERS" "$WORK_DIR" > "$CHUNK_LIST_FILE" <<'PYEOF'
import json, sys, math

batch = json.load(open(sys.argv[1]))
n = int(sys.argv[2])
outdir = sys.argv[3]
chunk_size = math.ceil(len(batch) / n)
actual = 0
for i in range(n):
    chunk = batch[i*chunk_size:(i+1)*chunk_size]
    if chunk:
        path = f"{outdir}/chunk-{i}.json"
        json.dump(chunk, open(path, 'w'), ensure_ascii=False, indent=2)
        print(path)
        actual += 1
sys.stderr.write(f"Split {len(batch)} songs into {actual} chunks of ~{chunk_size} each\n")
PYEOF

CHUNKS=()
while IFS= read -r line; do
    [[ -n "$line" ]] && CHUNKS+=("$line")
done < "$CHUNK_LIST_FILE"
ACTUAL_WORKERS=${#CHUNKS[@]}

TOTAL=$(python3 -c "import json,sys; print(len(json.load(open(sys.argv[1]))))" "$BATCH_FILE")
echo "==> Parallel ingest: $TOTAL songs, $ACTUAL_WORKERS workers"

# ── optional: pre-seed chunk manifests for --resume ─────────────────────────
# Only needed when re-running after a partial parallel run so workers skip
# songs they already processed. For a fresh new batch this is unnecessary.
if [[ "$RESUME" == "true" ]]; then
    BASE_MANIFEST="$WORK_DIR/base-seed.json"
    if aws s3 cp \
            --endpoint-url "$R2_ENDPOINT" \
            "s3://${R2_BUCKET_NAME}/ingest/manifest.json" \
            "$BASE_MANIFEST" --quiet 2>/dev/null; then
        echo "    --resume: seeding chunk manifests from existing ingest/manifest.json"
        for i in $(seq 0 $(( ACTUAL_WORKERS - 1 )) ); do
            key="ingest/manifest-p${i}.json"
            aws s3 cp \
                --endpoint-url "$R2_ENDPOINT" \
                "$BASE_MANIFEST" \
                "s3://${R2_BUCKET_NAME}/${key}" --quiet
        done
    else
        echo "    --resume: no existing manifest found — workers start fresh"
    fi
    echo ""
fi

# ── launch workers ───────────────────────────────────────────────────────────
PIDS=()
CHUNK_MANIFEST_KEYS=()

for i in "${!CHUNKS[@]}"; do
    chunk="${CHUNKS[$i]}"
    key="ingest/manifest-p${i}.json"
    CHUNK_MANIFEST_KEYS+=("$key")
    log_file="$LOGS_DIR/ingest-parallel-${i}.log"

    count=$(python3 -c "import json,sys; print(len(json.load(open(sys.argv[1]))))" "$chunk")
    echo "    worker $i: $count songs → $key  (log: logs/ingest-parallel-${i}.log)"

    MANIFEST_R2_KEY="$key" \
        "$SCRIPT_DIR/ingest.sh" --batch "$chunk" $FORCE_FLAG \
        > "$log_file" 2>&1 &
    PIDS+=($!)
    # stagger starts so workers don't all hit YouTube simultaneously
    if [[ $i -lt $(( ACTUAL_WORKERS - 1 )) ]]; then
        sleep "$STAGGER"
    fi
done

echo ""
echo "==> Workers running. Waiting for all to complete..."
echo ""

# ── wait + collect results ───────────────────────────────────────────────────
FAILED_WORKERS=0
for i in "${!PIDS[@]}"; do
    pid="${PIDS[$i]}"
    if wait "$pid"; then
        echo "    worker $i: OK"
    else
        echo "    worker $i: FAILED — check logs/ingest-parallel-${i}.log"
        (( FAILED_WORKERS++ )) || true
    fi
done

echo ""
echo "==> All workers done ($FAILED_WORKERS failed). Merging manifests..."

# ── download and merge all chunk manifests ───────────────────────────────────
MERGED_FILE="$WORK_DIR/merged.json"

# Start with the existing ingest/manifest.json if it exists
if aws s3 cp \
        --endpoint-url "$R2_ENDPOINT" \
        "s3://${R2_BUCKET_NAME}/ingest/manifest.json" \
        "$WORK_DIR/base.json" --quiet 2>/dev/null; then
    echo "    loaded existing ingest/manifest.json"
else
    echo "[]" > "$WORK_DIR/base.json"
    echo "    no existing manifest — starting fresh"
fi

# Download each chunk manifest
DOWNLOADED_CHUNKS=()
for i in "${!CHUNK_MANIFEST_KEYS[@]}"; do
    key="${CHUNK_MANIFEST_KEYS[$i]}"
    dest="$WORK_DIR/chunk-manifest-${i}.json"
    if aws s3 cp \
            --endpoint-url "$R2_ENDPOINT" \
            "s3://${R2_BUCKET_NAME}/${key}" \
            "$dest" --quiet 2>/dev/null; then
        DOWNLOADED_CHUNKS+=("$dest")
        echo "    downloaded $key"
    else
        echo "    WARNING: could not download $key (worker may have produced no output)"
    fi
done

# Merge: base manifest + all chunk manifests, dedup by r2_key (last writer wins)
python3 - "$WORK_DIR/base.json" "$MERGED_FILE" "${DOWNLOADED_CHUNKS[@]+"${DOWNLOADED_CHUNKS[@]}"}" <<'PYEOF'
import json, sys

base_path = sys.argv[1]
out_path  = sys.argv[2]
chunk_paths = sys.argv[3:]

merged = {}
# Load base first, then each chunk overrides/adds entries
for path in [base_path] + chunk_paths:
    try:
        entries = json.load(open(path))
        for e in entries:
            key = e.get('r2_key', '')
            if key:
                merged[key] = e
    except (FileNotFoundError, json.JSONDecodeError) as ex:
        sys.stderr.write(f"WARNING: could not read {path}: {ex}\n")

result = list(merged.values())
json.dump(result, open(out_path, 'w'), indent=2, ensure_ascii=False)
sys.stderr.write(f"Merged manifest: {len(result)} total songs\n")
PYEOF

# Upload merged manifest
echo ""
MERGED_COUNT=$(python3 -c "import json,sys; print(len(json.load(open(sys.argv[1]))))" "$MERGED_FILE")
echo "==> Uploading merged manifest ($MERGED_COUNT songs) → ingest/manifest.json"
aws s3 cp \
    --endpoint-url "$R2_ENDPOINT" \
    "$MERGED_FILE" \
    "s3://${R2_BUCKET_NAME}/ingest/manifest.json"

# ── clean up chunk manifest keys from R2 ────────────────────────────────────
echo ""
echo "==> Cleaning up chunk manifests from R2..."
for key in "${CHUNK_MANIFEST_KEYS[@]}"; do
    aws s3 rm \
        --endpoint-url "$R2_ENDPOINT" \
        "s3://${R2_BUCKET_NAME}/${key}" --quiet 2>/dev/null || true
    echo "    removed $key"
done

echo ""
if [[ $FAILED_WORKERS -gt 0 ]]; then
    echo "==> Done. $FAILED_WORKERS worker(s) had failures."
    echo "    Check logs/ingest-parallel-N.log for details."
    echo "    Re-run failed chunks or use: ./scripts/ingest.sh --retry"
    exit 1
else
    echo "==> Done. All workers succeeded. Manifest has $MERGED_COUNT songs."
    echo "    Next: fly ssh console -a samecompany → /app/scheduler import-r2 && /app/scheduler sync-db"
fi
