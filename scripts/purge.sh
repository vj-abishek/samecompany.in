#!/usr/bin/env bash
# purge.sh — remove songs from R2, manifest, and DB
#
# Modes:
#   purge.sh --video-id <id> [--video-id <id>...]   remove specific songs by YouTube video ID
#   purge.sh --reconcile                             remove DB entries whose r2_key is gone from manifest
#
# Flags:
#   --dry-run    preview what would be deleted, make no changes
#   --prod       also SSH into Fly to clean the prod DB (after local changes succeed)
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOGS_DIR="$SCRIPT_DIR/../logs"
LOG_FILE="$LOGS_DIR/purge.log"
DB_FILE="$SCRIPT_DIR/../scheduler.db"
MANIFEST_R2_KEY="ingest/manifest.json"
TMP_BASE=$(mktemp -d)
LOCAL_MANIFEST="$TMP_BASE/manifest.json"

FLY_APP="${FLY_APP:-samecompany}"

cleanup() { rm -rf "$TMP_BASE"; }
trap cleanup EXIT

mkdir -p "$LOGS_DIR"
log() {
    local msg="[$(date -u +%Y-%m-%dT%H:%M:%SZ)] $*"
    echo "$msg" >&2
    echo "$msg" >> "$LOG_FILE"
}
err() { log "ERROR: $*"; }

# ── dependency check ──────────────────────────────────────────────────
check_deps() {
    for dep in aws python3 sqlite3; do
        if ! command -v "$dep" &>/dev/null; then
            err "missing dependency: $dep"
            exit 1
        fi
    done
}

# ── R2 credential check ───────────────────────────────────────────────
check_r2() {
    for v in R2_ACCOUNT_ID R2_ACCESS_KEY_ID R2_SECRET_ACCESS_KEY R2_BUCKET_NAME; do
        if [[ -z "${!v:-}" ]]; then
            err "missing required env: $v"
            exit 1
        fi
    done
    R2_ENDPOINT="https://${R2_ACCOUNT_ID}.r2.cloudflarestorage.com"
    export AWS_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID"
    export AWS_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY"
    export AWS_DEFAULT_REGION="auto"
}

r2_download() {
    local key="$1" dest="$2"
    aws s3 cp --endpoint-url "$R2_ENDPOINT" "s3://${R2_BUCKET_NAME}/${key}" "$dest" --quiet 2>/dev/null
    return $?
}

r2_upload() {
    local src="$1" key="$2"
    aws s3 cp --endpoint-url "$R2_ENDPOINT" "$src" "s3://${R2_BUCKET_NAME}/${key}" --quiet 2>&1 | tee -a "$LOG_FILE" >&2
    return "${PIPESTATUS[0]}"
}

r2_delete() {
    local key="$1"
    if [[ "$DRY_RUN" == "true" ]]; then
        log "DRY-RUN: would delete R2 object: $key"
        return 0
    fi
    if aws s3 rm --endpoint-url "$R2_ENDPOINT" "s3://${R2_BUCKET_NAME}/${key}" 2>>"$LOG_FILE"; then
        log "Deleted R2: $key"
    else
        log "WARNING: R2 delete failed (may not exist): $key"
    fi
}

# ── manifest helpers ──────────────────────────────────────────────────
load_manifest() {
    if ! r2_download "$MANIFEST_R2_KEY" "$LOCAL_MANIFEST"; then
        log "No manifest found on R2 — nothing to do"
        exit 0
    fi
    if ! python3 -c "import json; json.load(open('${LOCAL_MANIFEST}'))" 2>/dev/null; then
        err "corrupt manifest JSON in R2"
        exit 1
    fi
    local count
    count=$(python3 -c "import json,sys; print(len(json.load(open(sys.argv[1]))))" "$LOCAL_MANIFEST")
    log "Manifest loaded: $count entries"
}

upload_manifest() {
    if [[ "$DRY_RUN" == "true" ]]; then
        log "DRY-RUN: would re-upload manifest"
        return 0
    fi
    r2_upload "$LOCAL_MANIFEST" "$MANIFEST_R2_KEY"
    log "Manifest re-uploaded"
}

# Returns the r2_key for a video_id, or empty string if not found
manifest_r2key_for_video() {
    python3 - "$LOCAL_MANIFEST" "$1" <<'PYEOF'
import json, sys
manifest = json.load(open(sys.argv[1]))
vid = sys.argv[2]
for entry in manifest:
    if entry.get('video_id') == vid:
        print(entry['r2_key'])
        sys.exit(0)
PYEOF
}

# Remove an entry from the local manifest JSON by r2_key
manifest_remove_by_r2key() {
    python3 - "$LOCAL_MANIFEST" "$1" <<'PYEOF'
import json, sys
path, r2_key = sys.argv[1], sys.argv[2]
manifest = json.load(open(path))
before = len(manifest)
manifest = [e for e in manifest if e['r2_key'] != r2_key]
with open(path, 'w') as f:
    json.dump(manifest, f, indent=2, ensure_ascii=False)
print(before - len(manifest))
PYEOF
}

# Print all r2_keys in manifest, one per line
manifest_all_r2keys() {
    python3 - "$LOCAL_MANIFEST" <<'PYEOF'
import json, sys
for e in json.load(open(sys.argv[1])):
    print(e['r2_key'])
PYEOF
}

# ── DB helpers ────────────────────────────────────────────────────────
db_song_id_for_r2key() {
    sqlite3 "$DB_FILE" "SELECT id FROM songs WHERE r2_key = '$1' AND deleted_at IS NULL LIMIT 1;" 2>/dev/null || true
}

db_delete_song() {
    local r2_key="$1" song_id="$2"
    if [[ "$DRY_RUN" == "true" ]]; then
        log "DRY-RUN: would delete DB song id=$song_id r2_key=$r2_key"
        return 0
    fi
    sqlite3 "$DB_FILE" <<SQL
DELETE FROM block_songs WHERE song_id = $song_id;
DELETE FROM songs WHERE id = $song_id;
SQL
    log "Deleted from local DB: id=$song_id r2_key=$r2_key"
}

# ── prod DB via Fly SSH ───────────────────────────────────────────────
prod_delete_song() {
    local r2_key="$1"
    if [[ "$DRY_RUN" == "true" ]]; then
        log "DRY-RUN: would run prod DB delete for r2_key=$r2_key"
        return 0
    fi
    log "Deleting from prod DB (Fly): $r2_key"
    fly ssh console --app "$FLY_APP" -C "/app/scheduler purge-db '${r2_key}'" </dev/null 2>>"$LOG_FILE" || \
        log "WARNING: prod DB delete failed for $r2_key — run sync manually"
}

# ── core: purge one song by r2_key ────────────────────────────────────
purge_one() {
    local r2_key="$1" label="${2:-}"

    log "Purging: $r2_key ${label:+(${label})}"

    # 1. Delete from R2
    r2_delete "$r2_key"

    # 2. Remove from manifest
    local removed
    removed=$(manifest_remove_by_r2key "$r2_key")
    if [[ "$removed" -eq 0 ]]; then
        log "  not in manifest — skipping manifest update for this key"
    else
        log "  removed from manifest"
    fi

    # 3. Delete from local DB
    local song_id
    song_id=$(db_song_id_for_r2key "$r2_key")
    if [[ -n "$song_id" ]]; then
        db_delete_song "$r2_key" "$song_id"
    else
        log "  not in local DB — skipping"
    fi

    # 4. Delete from prod DB if requested
    if [[ "$PROD" == "true" ]]; then
        prod_delete_song "$r2_key"
    fi
}

# ── mode: purge by video IDs ──────────────────────────────────────────
run_purge_by_video_ids() {
    local -a video_ids=("$@")
    local purged=0 not_found=0

    for vid in "${video_ids[@]}"; do
        local r2_key
        r2_key=$(manifest_r2key_for_video "$vid")
        if [[ -z "$r2_key" ]]; then
            log "video_id=$vid not found in manifest — skipping"
            (( not_found++ )) || true
            continue
        fi
        purge_one "$r2_key" "video_id=$vid"
        (( purged++ )) || true
    done

    if [[ "$DRY_RUN" != "true" && "$purged" -gt 0 ]]; then
        upload_manifest
    fi

    log "Done: purged=$purged  not_found=$not_found"
}

# ── mode: sync manifest to batch.json ────────────────────────────────
run_sync_batch() {
    local batch_file="$SCRIPT_DIR/../batch.json"
    if [[ ! -f "$batch_file" ]]; then
        err "batch.json not found at $batch_file"
        exit 1
    fi

    # Find manifest entries whose video_id is not in batch.json
    local to_purge
    to_purge=$(python3 - "$LOCAL_MANIFEST" "$batch_file" <<'PYEOF'
import json, sys
manifest = json.load(open(sys.argv[1]))
batch_ids = {s["id"] for s in json.load(open(sys.argv[2])) if s.get("id")}
for entry in manifest:
    vid = entry.get("video_id", "")
    if vid and vid not in batch_ids:
        print(entry["r2_key"])
PYEOF
)

    if [[ -z "$to_purge" ]]; then
        log "Manifest is already in sync with batch.json — nothing to purge"
        return
    fi

    local purged=0
    while IFS= read -r r2_key; do
        [[ -z "$r2_key" ]] && continue
        purge_one "$r2_key"
        (( purged++ )) || true
    done <<< "$to_purge"

    if [[ "$DRY_RUN" != "true" && "$purged" -gt 0 ]]; then
        upload_manifest
    fi

    log "Sync-batch done: purged $purged song(s) not in batch.json"
}

# ── mode: reconcile (DB entries missing from manifest) ───────────────
run_reconcile() {
    # Collect all r2_keys currently in manifest
    local manifest_keys
    manifest_keys=$(manifest_all_r2keys)

    # Get all r2_keys in local DB
    local db_keys
    db_keys=$(sqlite3 "$DB_FILE" "SELECT r2_key FROM songs WHERE deleted_at IS NULL;" 2>/dev/null || true)

    if [[ -z "$db_keys" ]]; then
        log "Local DB has no songs — nothing to reconcile"
        return
    fi

    local purged=0
    while IFS= read -r r2_key; do
        [[ -z "$r2_key" ]] && continue
        if ! echo "$manifest_keys" | grep -qxF "$r2_key"; then
            log "Orphaned in DB (not in manifest): $r2_key"
            purge_one "$r2_key"
            (( purged++ )) || true
        fi
    done <<< "$db_keys"

    if [[ "$DRY_RUN" != "true" && "$purged" -gt 0 ]]; then
        upload_manifest
    fi

    if [[ "$purged" -eq 0 ]]; then
        log "DB and manifest are in sync — nothing to do"
    else
        log "Reconcile done: purged $purged orphaned song(s)"
    fi
}

# ── usage ─────────────────────────────────────────────────────────────
usage() {
    cat >&2 <<'EOF'
Usage:
  purge.sh --video-id <yt-id> [--video-id <yt-id>...]   remove songs by YouTube video ID
  purge.sh --sync-batch                                  remove R2/manifest entries not in batch.json
  purge.sh --reconcile                                   remove DB entries missing from manifest

Flags:
  --dry-run    preview without making changes
  --prod       also clean the prod DB on Fly via SSH

Examples:
  # Remove songs that were cleaned out of batch.json (dry-run first)
  purge.sh --sync-batch --dry-run
  purge.sh --sync-batch --prod

  # Sync DB to match whatever is in manifest right now
  purge.sh --reconcile

  # Dry-run first, then for real with prod cleanup
  purge.sh --reconcile --dry-run
  purge.sh --reconcile --prod
EOF
    exit 1
}

# ── main ──────────────────────────────────────────────────────────────
MODE=""
VIDEO_IDS=()
DRY_RUN="false"
PROD="false"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --video-id)   VIDEO_IDS+=("$2"); MODE="video-ids"; shift 2 ;;
        --sync-batch) MODE="sync-batch"; shift ;;
        --reconcile)  MODE="reconcile"; shift ;;
        --dry-run)    DRY_RUN="true"; shift ;;
        --prod)       PROD="true"; shift ;;
        -h|--help)    usage ;;
        *) err "unknown flag: $1"; usage ;;
    esac
done

[[ -z "$MODE" ]] && usage

check_deps
if [[ -f "$SCRIPT_DIR/../.env" ]]; then
    set -a; source "$SCRIPT_DIR/../.env"; set +a
fi
check_r2
load_manifest

if [[ "$DRY_RUN" == "true" ]]; then
    log "DRY-RUN mode — no changes will be made"
fi

case "$MODE" in
    video-ids)   run_purge_by_video_ids "${VIDEO_IDS[@]}" ;;
    sync-batch)  run_sync_batch ;;
    reconcile)   run_reconcile ;;
esac
