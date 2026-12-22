#!/usr/bin/env bash
# ingest.sh — acquire → transcode → upload → register manifest
# Usage: see plans/INGEST_PLAN.md
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOGS_DIR="$SCRIPT_DIR/../logs"
LOG_FILE="$LOGS_DIR/ingest.log"
FAILED_JSON="$LOGS_DIR/failed.json"
MANIFEST_R2_KEY="${MANIFEST_R2_KEY:-ingest/manifest.json}"
TMP_BASE=$(mktemp -d)
LOCAL_MANIFEST="$TMP_BASE/manifest.json"

# ── cleanup ──────────────────────────────────────────────────────────
cleanup() { rm -rf "$TMP_BASE"; }
trap cleanup EXIT

# ── logging — always to stderr + log file so stdout stays clean ──────
mkdir -p "$LOGS_DIR"
log() {
    local msg="[$(date -u +%Y-%m-%dT%H:%M:%SZ)] $*"
    echo "$msg" >&2
    echo "$msg" >> "$LOG_FILE"
}
err() { log "ERROR: $*"; }

# ── dependency check ─────────────────────────────────────────────────
check_deps() {
    for dep in ffmpeg ffprobe aws python3; do
        if ! command -v "$dep" &>/dev/null; then
            err "missing dependency: $dep"
            case "$dep" in
                ffmpeg|ffprobe) echo "  → brew install ffmpeg" >&2 ;;
                aws)            echo "  → brew install awscli" >&2 ;;
            esac
            exit 1
        fi
    done
}

check_ytdlp() {
    if ! command -v yt-dlp &>/dev/null; then
        err "missing dependency: yt-dlp  → brew install yt-dlp"
        exit 1
    fi
}

# ── R2 credential check ──────────────────────────────────────────────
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

# ── R2 helpers ───────────────────────────────────────────────────────
r2_upload() {
    local src="$1" key="$2"
    aws s3 cp --endpoint-url "$R2_ENDPOINT" "$src" "s3://${R2_BUCKET_NAME}/${key}" 2>&1 | tee -a "$LOG_FILE" >&2
    return "${PIPESTATUS[0]}"
}

r2_download() {
    local key="$1" dest="$2"
    aws s3 cp --endpoint-url "$R2_ENDPOINT" "s3://${R2_BUCKET_NAME}/${key}" "$dest" --quiet 2>/dev/null
    return $?
}

# ── manifest helpers (all args via argv — no string interpolation) ────
load_manifest() {
    if r2_download "$MANIFEST_R2_KEY" "$LOCAL_MANIFEST"; then
        if ! python3 -c "import json; json.load(open('${LOCAL_MANIFEST}'))" 2>/dev/null; then
            err "corrupt manifest JSON in R2 — delete ingest/manifest.json from R2 and re-run"
            exit 1
        fi
    else
        printf '[]' > "$LOCAL_MANIFEST"
    fi
}

# Returns 0 if a manifest entry with this video_id exists, 1 otherwise
manifest_has_video_id() {
    local vid="$1"
    python3 - "$LOCAL_MANIFEST" "$vid" <<'PYEOF'
import json, sys
manifest = json.load(open(sys.argv[1]))
sys.exit(0 if any(s.get('video_id') == sys.argv[2] for s in manifest) else 1)
PYEOF
}

# Returns 0 if key exists in manifest, 1 otherwise
manifest_has_key() {
    local key="$1"
    python3 - "$LOCAL_MANIFEST" "$key" <<'PYEOF'
import json, sys
manifest = json.load(open(sys.argv[1]))
sys.exit(0 if any(s['r2_key'] == sys.argv[2] for s in manifest) else 1)
PYEOF
}

manifest_upsert() {
    local manifest_path="$1" entry_json="$2"
    python3 - "$manifest_path" "$entry_json" <<'PYEOF'
import json, sys
manifest = json.load(open(sys.argv[1]))
entry = json.loads(sys.argv[2])
found = False
for i, s in enumerate(manifest):
    if s['r2_key'] == entry['r2_key']:
        manifest[i] = entry
        found = True
        break
if not found:
    manifest.append(entry)
with open(sys.argv[1], 'w') as f:
    json.dump(manifest, f, indent=2, ensure_ascii=False)
PYEOF
}

upload_manifest() {
    r2_upload "$LOCAL_MANIFEST" "$MANIFEST_R2_KEY"
}

# ── slug / key helpers ────────────────────────────────────────────────
slugify() {
    # Pass the string as an arg — no shell injection
    python3 - "$1" <<'PYEOF'
import sys, re, unicodedata
s = sys.argv[1]
s = unicodedata.normalize('NFKD', s)
s = s.encode('ascii', 'ignore').decode('ascii')
s = s.lower()
s = re.sub(r'[^a-z0-9]+', '-', s)
s = s.strip('-')
print(s)
PYEOF
}

resolve_r2_key() {
    local artist="$1" title="$2" override="$3"
    if [[ -n "$override" ]]; then
        echo "$override"
        return
    fi
    local base_slug
    base_slug=$(slugify "${artist}-${title}")
    local key="songs/${base_slug}.mp4"
    if ! manifest_has_key "$key"; then
        echo "$key"
        return
    fi
    local i=2
    while true; do
        key="songs/${base_slug}-${i}.mp4"
        if ! manifest_has_key "$key"; then
            echo "$key"
            return
        fi
        (( i++ ))
    done
}

# ── ffprobe helpers ───────────────────────────────────────────────────
has_video_stream() {
    ffprobe -v error -select_streams v:0 -show_entries stream=codec_type \
        -of default=noprint_wrappers=1:nokey=1 "$1" 2>/dev/null | grep -q video
}

has_audio_stream() {
    ffprobe -v error -select_streams a:0 -show_entries stream=codec_type \
        -of default=noprint_wrappers=1:nokey=1 "$1" 2>/dev/null | grep -q audio
}

probe_duration() {
    local raw
    raw=$(ffprobe -v error -show_entries format=duration \
        -of default=noprint_wrappers=1:nokey=1 "$1" 2>/dev/null || echo "0")
    python3 -c "print(int(float('${raw}' or '0')))"
}

# ── AAC encoder detection ─────────────────────────────────────────────
# libfdk_aac sounds noticeably better than the built-in aac encoder at the
# same bitrate. Use it when available, fall back silently otherwise.
AAC_ENCODER=""
detect_aac_encoder() {
    if [[ -n "$AAC_ENCODER" ]]; then return; fi
    if ffmpeg -encoders 2>/dev/null | grep -q libfdk_aac; then
        AAC_ENCODER="libfdk_aac"
        log "Audio encoder: libfdk_aac"
    else
        AAC_ENCODER="aac"
        log "Audio encoder: aac (libfdk_aac not available)"
    fi
}

# ── transcode ─────────────────────────────────────────────────────────
transcode() {
    local input="$1" output="$2" artwork="${3:-}"
    detect_aac_encoder
    # loudnorm: EBU R128 at -16 LUFS, true peak -1.5 dBTP (matches Spotify/Apple Music standard)
    local audio_filters="loudnorm=I=-16:TP=-1.5:LRA=11"
    if [[ -n "$artwork" ]]; then
        ffmpeg -y -loop 1 -i "$artwork" -i "$input" \
            -c:v libx264 -crf 18 -c:a "$AAC_ENCODER" -b:a 192k \
            -ar 44100 -r 30 -s 1280x720 \
            -pix_fmt yuv420p -shortest \
            -af "$audio_filters" \
            -movflags +faststart \
            "$output" -loglevel warning
    else
        ffmpeg -y -i "$input" \
            -c:v libx264 -crf 18 -c:a "$AAC_ENCODER" -b:a 192k \
            -ar 44100 -r 30 -s 1280x720 \
            -pix_fmt yuv420p \
            -af "$audio_filters" \
            -movflags +faststart \
            "$output" -loglevel warning
    fi
}

generate_black_artwork() {
    ffmpeg -y -f lavfi -i "color=black:1280x720:d=1" -frames:v 1 "$1" -loglevel warning
}

# ── failed.json helpers ───────────────────────────────────────────────
failed_append() {
    local entry_json="$1"
    python3 - "$FAILED_JSON" "$entry_json" <<'PYEOF'
import json, sys
path, entry_json = sys.argv[1], sys.argv[2]
entry = json.loads(entry_json)
try:
    failures = json.load(open(path))
except (FileNotFoundError, json.JSONDecodeError):
    failures = []
key = entry.get('id') or entry.get('path', '')
found = False
for i, f in enumerate(failures):
    if (f.get('id') or f.get('path','')) == key:
        failures[i] = entry
        found = True
        break
if not found:
    failures.append(entry)
with open(path, 'w') as f:
    json.dump(failures, f, indent=2, ensure_ascii=False)
PYEOF
}

failed_remove() {
    local entry_json="$1"
    python3 - "$FAILED_JSON" "$entry_json" <<'PYEOF'
import json, sys
path, entry_json = sys.argv[1], sys.argv[2]
entry = json.loads(entry_json)
try:
    failures = json.load(open(path))
except (FileNotFoundError, json.JSONDecodeError):
    failures = []
key = entry.get('id') or entry.get('path', '')
failures = [f for f in failures if (f.get('id') or f.get('path','')) != key]
with open(path, 'w') as f:
    json.dump(failures, f, indent=2, ensure_ascii=False)
PYEOF
}

# Args: entry_json, error_message — returns updated entry JSON on stdout
make_fail_entry() {
    local entry_json="$1" error_msg="$2"
    python3 - "$entry_json" "$error_msg" <<'PYEOF'
import json, sys, datetime
entry = json.loads(sys.argv[1])
entry['failed_at'] = datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
entry['error'] = sys.argv[2]
print(json.dumps(entry))
PYEOF
}

# ── core: process a single song ───────────────────────────────────────
# Stdout: "ok" | "skip" | "fail:<reason>"
# All log output goes to stderr / log file.
process_song() {
    local source="$1"
    local id_or_path="$2"
    local url="$3"
    local title="$4"
    local artist="$5"
    local language="$6"
    local artwork="$7"
    local r2key_override="$8"
    local blocks_json="$9"
    local weight="${10}"
    local force="${11}"

    local work_dir="$TMP_BASE/song-$$-${RANDOM}"
    mkdir -p "$work_dir"
    local transcoded="$work_dir/out.mp4"

    log "Processing: $artist — $title  source=$source"

    # ── resolve r2 key ───────────────────────────────────────────────
    local r2_key
    r2_key=$(resolve_r2_key "$artist" "$title" "$r2key_override")

    # ── idempotency check ────────────────────────────────────────────
    # Check by video_id first — avoids re-ingesting when slug suffix changed
    if [[ "$force" != "true" && "$source" == "youtube" && -n "$id_or_path" ]]; then
        if manifest_has_video_id "$id_or_path"; then
            log "SKIP: video_id=$id_or_path already in manifest"
            echo "skip"
            return 0
        fi
    fi
    if [[ "$force" != "true" ]] && manifest_has_key "$r2_key"; then
        log "SKIP: $r2_key already in manifest (use --force to override)"
        echo "skip"
        return 0
    fi

    # ── ACQUIRE ──────────────────────────────────────────────────────
    local acquired=""
    case "$source" in
        youtube)
            check_ytdlp
            local yt_url="${url:-https://youtube.com/watch?v=${id_or_path}}"
            log "Downloading from YouTube: $yt_url"
            local ytdlp_cookies=()
            local cookies_file="$SCRIPT_DIR/../cookies.txt"
            if [[ -f "$cookies_file" ]]; then
                log "Using cookies.txt"
                ytdlp_cookies=(--cookies "$cookies_file")
            else
                log "Using cookies from Chrome browser"
                ytdlp_cookies=(--cookies-from-browser chrome)
            fi
            # Ensure deno is in PATH for YouTube JS challenge solving
            export PATH="$PATH:$HOME/.deno/bin"
            if ! yt-dlp -f "bestvideo[ext=mp4]+bestaudio[ext=m4a]/best[ext=mp4]/best" \
                    --merge-output-format mp4 \
                    --remote-components ejs:github \
                    -o "$work_dir/input.%(ext)s" \
                    "${ytdlp_cookies[@]+"${ytdlp_cookies[@]}"}" \
                    "$yt_url" --quiet 2>>"$LOG_FILE"; then
                err "yt-dlp failed for $yt_url"
                echo "fail:yt-dlp download failed"
                return 0
            fi
            acquired=$(find "$work_dir" -name 'input.*' | head -1)
            if [[ -z "$acquired" ]]; then
                err "yt-dlp produced no output file"
                echo "fail:yt-dlp produced no output file"
                return 0
            fi
            ;;
        file)
            if [[ -z "$id_or_path" ]]; then
                err "file source requires a path"
                echo "fail:file path not specified"
                return 0
            fi
            if [[ ! -f "$id_or_path" ]]; then
                err "file not found: $id_or_path"
                echo "fail:file not found: $id_or_path"
                return 0
            fi
            acquired="$id_or_path"
            ;;
        *)
            err "unknown source: $source"
            echo "fail:unknown source: $source"
            return 0
            ;;
    esac

    # ── validate audio ───────────────────────────────────────────────
    if ! has_audio_stream "$acquired"; then
        err "file has no audio track: $acquired"
        echo "fail:no audio track"
        return 0
    fi

    # ── detect duration ──────────────────────────────────────────────
    local duration
    duration=$(probe_duration "$acquired")
    if [[ "$duration" -lt 10 ]]; then
        log "WARNING: very short file (${duration}s) — continuing"
    fi

    # ── TRANSCODE ────────────────────────────────────────────────────
    local ffmpeg_artwork="$artwork"
    if ! has_video_stream "$acquired"; then
        if [[ -z "$ffmpeg_artwork" ]]; then
            ffmpeg_artwork="${DEFAULT_ARTWORK:-}"
        fi
        if [[ -z "$ffmpeg_artwork" || ! -f "$ffmpeg_artwork" ]]; then
            log "No artwork provided — generating black frame"
            ffmpeg_artwork="$work_dir/black.jpg"
            generate_black_artwork "$ffmpeg_artwork" 2>>"$LOG_FILE"
        fi
        log "Transcoding audio+artwork → mp4"
        if ! transcode "$acquired" "$transcoded" "$ffmpeg_artwork" 2>>"$LOG_FILE"; then
            err "transcode failed"
            echo "fail:transcode failed (audio+artwork)"
            return 0
        fi
    else
        log "Transcoding video → standardized mp4"
        if ! transcode "$acquired" "$transcoded" 2>>"$LOG_FILE"; then
            err "transcode failed"
            echo "fail:transcode failed"
            return 0
        fi
    fi

    # Re-probe duration from transcoded file
    duration=$(probe_duration "$transcoded")

    # ── UPLOAD ───────────────────────────────────────────────────────
    log "Uploading → $r2_key"
    if ! r2_upload "$transcoded" "$r2_key"; then
        err "upload failed: $r2_key"
        echo "fail:upload failed"
        return 0
    fi

    # ── REGISTER ─────────────────────────────────────────────────────
    local ingested_at
    ingested_at=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

    # Build entry JSON safely via Python args — no string injection
    local entry_json
    entry_json=$(python3 - "$r2_key" "$title" "$artist" "$language" \
        "$duration" "$blocks_json" "$weight" "$ingested_at" "${OPT_VIDEO_ID:-}" <<'PYEOF'
import json, sys
args = sys.argv[1:]
entry = {
    'r2_key':      args[0],
    'title':       args[1],
    'artist':      args[2],
    'language':    args[3],
    'duration':    int(args[4]),
    'blocks':      json.loads(args[5]),
    'weight':      int(args[6]),
    'ingested_at': args[7],
}
if len(args) > 8 and args[8]:
    entry['video_id'] = args[8]
print(json.dumps(entry, ensure_ascii=False))
PYEOF
    )

    manifest_upsert "$LOCAL_MANIFEST" "$entry_json"

    if ! upload_manifest; then
        err "manifest upload failed — song is in R2 but NOT in manifest. Re-run to fix."
        echo "fail:manifest upload failed"
        return 0
    fi

    log "OK: $r2_key  duration=${duration}s"
    echo "ok"
    return 0
}

# ── mode: single song ─────────────────────────────────────────────────
run_single() {
    local result
    result=$(process_song "$@")
    case "$result" in
        ok)   log "Done."; exit 0 ;;
        skip) log "Nothing to do."; exit 0 ;;
        fail*) err "${result#fail:}"; exit 1 ;;
    esac
}

# ── mode: batch ───────────────────────────────────────────────────────
run_batch() {
    local batch_file="$1" force="$2"

    if [[ ! -f "$batch_file" ]]; then
        err "batch file not found: $batch_file"
        exit 1
    fi

    local count
    count=$(python3 - "$batch_file" <<'PYEOF'
import json, sys
print(len(json.load(open(sys.argv[1]))))
PYEOF
    )
    log "Batch: $count songs from $batch_file"

    local succeeded=0 skipped=0 failed=0

    for (( i=0; i<count; i++ )); do
        # Read the entry as JSON
        local entry source title artist language weight id_or_path url artwork r2key_override blocks_json
        entry=$(python3 - "$batch_file" "$i" <<'PYEOF'
import json, sys
print(json.dumps(json.load(open(sys.argv[1]))[int(sys.argv[2])]))
PYEOF
        )

        # Extract fields safely via Python args
        source=$(python3        -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('source',''))"           "$entry")
        title=$(python3         -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('title',''))"            "$entry")
        artist=$(python3        -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('artist',''))"           "$entry")
        language=$(python3      -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('language','tamil'))"    "$entry")
        weight=$(python3        -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('weight',5))"            "$entry")
        id_or_path=$(python3    -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('id','') or e.get('path',''))" "$entry")
        url=$(python3           -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('url',''))"              "$entry")
        artwork=$(python3       -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('artwork',''))"          "$entry")
        r2key_override=$(python3 -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('r2_key',''))"         "$entry")
        blocks_json=$(python3   -c "import json,sys; e=json.loads(sys.argv[1]); print(json.dumps(e.get('blocks',[])))" "$entry")
        # For youtube source the batch 'id' field is the video_id
        if [[ "$source" == "youtube" ]]; then
            OPT_VIDEO_ID="$id_or_path"
        else
            OPT_VIDEO_ID=""
        fi

        local result
        result=$(process_song "$source" "$id_or_path" "$url" "$title" "$artist" \
            "$language" "$artwork" "$r2key_override" "$blocks_json" "$weight" "$force") || true

        case "$result" in
            ok)
                (( succeeded++ )) || true
                ;;
            skip)
                (( skipped++ )) || true
                ;;
            fail*)
                (( failed++ )) || true
                local fail_msg="${result#fail:}"
                local fail_entry
                fail_entry=$(make_fail_entry "$entry" "$fail_msg")
                failed_append "$fail_entry"
                ;;
        esac
    done

    log "Batch complete: succeeded=$succeeded  skipped=$skipped  failed=$failed"
    if [[ $failed -gt 0 ]]; then
        log "Run ./scripts/ingest.sh --retry to retry failed songs"
        exit 1
    fi
    exit 0
}

# ── mode: retry ───────────────────────────────────────────────────────
run_retry() {
    if [[ ! -f "$FAILED_JSON" ]]; then
        echo "No failed.json found — nothing to retry." >&2
        exit 0
    fi

    local count
    count=$(python3 - "$FAILED_JSON" <<'PYEOF'
import json, sys
try:
    print(len(json.load(open(sys.argv[1]))))
except:
    print(0)
PYEOF
    )

    if [[ "$count" -eq 0 ]]; then
        echo "failed.json is empty — nothing to retry." >&2
        exit 0
    fi

    log "Retrying $count failed song(s)"

    # Read a snapshot of failures (re-read count times)
    local succeeded=0 still_failed=0

    for (( i=0; i<count; i++ )); do
        local entry
        entry=$(python3 - "$FAILED_JSON" "$i" <<'PYEOF'
import json, sys
failures = json.load(open(sys.argv[1]))
idx = int(sys.argv[2])
if idx < len(failures):
    print(json.dumps(failures[idx]))
else:
    print('{}')
PYEOF
        )

        [[ "$entry" == "{}" ]] && continue

        local source id_or_path url title artist language artwork r2key_override blocks_json weight
        source=$(python3        -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('source',''))"           "$entry")
        title=$(python3         -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('title',''))"            "$entry")
        artist=$(python3        -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('artist',''))"           "$entry")
        language=$(python3      -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('language','tamil'))"    "$entry")
        weight=$(python3        -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('weight',5))"            "$entry")
        id_or_path=$(python3    -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('id','') or e.get('path',''))" "$entry")
        url=$(python3           -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('url',''))"              "$entry")
        artwork=$(python3       -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('artwork',''))"          "$entry")
        r2key_override=$(python3 -c "import json,sys; e=json.loads(sys.argv[1]); print(e.get('r2_key',''))"         "$entry")
        blocks_json=$(python3   -c "import json,sys; e=json.loads(sys.argv[1]); print(json.dumps(e.get('blocks',[])))" "$entry")

        # For file source: check file still exists
        if [[ "$source" == "file" && -n "$id_or_path" && ! -f "$id_or_path" ]]; then
            log "WARNING: file no longer exists: $id_or_path — skipping"
            (( still_failed++ )) || true
            continue
        fi

        # For youtube source the batch 'id' field is the video_id
        if [[ "$source" == "youtube" ]]; then
            OPT_VIDEO_ID="$id_or_path"
        else
            OPT_VIDEO_ID=""
        fi

        local result
        result=$(process_song "$source" "$id_or_path" "$url" "$title" "$artist" \
            "$language" "$artwork" "$r2key_override" "$blocks_json" "$weight" "false") || true

        case "$result" in
            ok|skip)
                failed_remove "$entry"
                (( succeeded++ )) || true
                ;;
            fail*)
                local fail_msg="${result#fail:}"
                local fail_entry
                fail_entry=$(make_fail_entry "$entry" "$fail_msg")
                failed_append "$fail_entry"
                (( still_failed++ )) || true
                ;;
        esac
    done

    log "Retry complete: succeeded=$succeeded  still_failed=$still_failed"
    [[ $still_failed -eq 0 ]] || exit 1
}

# ── usage ─────────────────────────────────────────────────────────────
usage() {
    cat >&2 <<'EOF'
Usage:
  ingest.sh --url <yt-url> --title <t> --artist <a> --language <l> [--block <b>]... [--weight <n>]
  ingest.sh --file <path>  --title <t> --artist <a> --language <l> [--artwork <img>] [--block <b>]... [--weight <n>]
  ingest.sh --file <path>  --r2-key songs/my-key.mp4 --title <t> --artist <a> --language <l>
  ingest.sh --batch <batch.json> [--force]
  ingest.sh --retry

Options:
  --url         YouTube or any yt-dlp URL
  --file        Local video or audio file
  --artwork     Artwork image for audio-only files
  --r2-key      Override generated R2 key (avoid slug collisions)
  --title       Song title (required unless --batch/--retry)
  --artist      Artist name (required unless --batch/--retry)
  --language    Language: tamil|instrumental|english (default: tamil)
  --block       Block to link to (repeatable: --block evening --block night)
  --weight      Weight 1–10 (default: 5)
  --batch       Path to batch.json
  --force       Re-ingest even if already in manifest
  --retry       Retry songs in failed.json
EOF
    exit 1
}

# ── main: parse flags ─────────────────────────────────────────────────
MODE="single"
OPT_URL=""
OPT_FILE=""
OPT_ARTWORK=""
OPT_R2KEY=""
OPT_TITLE=""
OPT_ARTIST=""
OPT_LANGUAGE="tamil"
OPT_BLOCKS=()
OPT_WEIGHT=5
OPT_BATCH=""
OPT_FORCE="false"
OPT_VIDEO_ID=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --url)        OPT_URL="$2";       shift 2 ;;
        --file)       OPT_FILE="$2";      shift 2 ;;
        --artwork)    OPT_ARTWORK="$2";   shift 2 ;;
        --r2-key)     OPT_R2KEY="$2";     shift 2 ;;
        --title)      OPT_TITLE="$2";     shift 2 ;;
        --artist)     OPT_ARTIST="$2";    shift 2 ;;
        --language)   OPT_LANGUAGE="$2";  shift 2 ;;
        --block)      OPT_BLOCKS+=("$2"); shift 2 ;;
        --weight)     OPT_WEIGHT="$2";    shift 2 ;;
        --video-id)   OPT_VIDEO_ID="$2";  shift 2 ;;
        --batch)      OPT_BATCH="$2";     MODE="batch"; shift 2 ;;
        --force)      OPT_FORCE="true";   shift ;;
        --retry)      MODE="retry";       shift ;;
        -h|--help)    usage ;;
        *) err "unknown flag: $1"; usage ;;
    esac
done

# ── run ───────────────────────────────────────────────────────────────
check_deps

# Load .env if present
if [[ -f "$SCRIPT_DIR/../.env" ]]; then
    set -a
    # shellcheck disable=SC1091
    source "$SCRIPT_DIR/../.env"
    set +a
fi

check_r2
load_manifest

# Build blocks JSON array safely
BLOCKS_JSON=$(python3 - "${OPT_BLOCKS[@]+"${OPT_BLOCKS[@]}"}" <<'PYEOF'
import json, sys
print(json.dumps(sys.argv[1:]))
PYEOF
)

case "$MODE" in
    batch)
        run_batch "$OPT_BATCH" "$OPT_FORCE"
        ;;
    retry)
        run_retry
        ;;
    single)
        if [[ -z "$OPT_URL" && -z "$OPT_FILE" ]]; then
            err "must specify --url or --file"
            usage
        fi
        if [[ -z "$OPT_TITLE" || -z "$OPT_ARTIST" ]]; then
            err "must specify --title and --artist"
            usage
        fi
        if [[ -n "$OPT_URL" && "$OPT_URL" == *"list="* ]]; then
            err "playlist URLs are not supported — pass a single video URL"
            exit 1
        fi

        SINGLE_SOURCE="file"
        SINGLE_ID_OR_PATH="$OPT_FILE"
        if [[ -n "$OPT_URL" ]]; then
            SINGLE_SOURCE="youtube"
            SINGLE_ID_OR_PATH=""
        fi

        run_single "$SINGLE_SOURCE" "$SINGLE_ID_OR_PATH" "$OPT_URL" \
            "$OPT_TITLE" "$OPT_ARTIST" "$OPT_LANGUAGE" \
            "$OPT_ARTWORK" "$OPT_R2KEY" \
            "$BLOCKS_JSON" "$OPT_WEIGHT" "$OPT_FORCE"
        ;;
esac
