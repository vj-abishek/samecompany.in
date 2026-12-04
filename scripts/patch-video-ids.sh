#!/usr/bin/env bash
# patch-video-ids.sh — one-time migration: adds video_id to existing R2 manifest
# entries by matching title+artist against batch.json. Safe to re-run.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BATCH_FILE="$SCRIPT_DIR/../batch.json"
MANIFEST_R2_KEY="ingest/manifest.json"
TMP=$(mktemp)
trap "rm -f $TMP" EXIT

if [[ ! -f "$BATCH_FILE" ]]; then
    echo "batch.json not found at $BATCH_FILE" >&2; exit 1
fi

# Load .env if present
if [[ -f "$SCRIPT_DIR/../.env" ]]; then
    set -a; source "$SCRIPT_DIR/../.env"; set +a
fi

for v in R2_ACCOUNT_ID R2_ACCESS_KEY_ID R2_SECRET_ACCESS_KEY R2_BUCKET_NAME; do
    if [[ -z "${!v:-}" ]]; then echo "missing env: $v" >&2; exit 1; fi
done

R2_ENDPOINT="https://${R2_ACCOUNT_ID}.r2.cloudflarestorage.com"
export AWS_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID"
export AWS_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY"
export AWS_DEFAULT_REGION="auto"

echo "Downloading manifest from R2..."
aws s3 cp --endpoint-url "$R2_ENDPOINT" \
    "s3://${R2_BUCKET_NAME}/${MANIFEST_R2_KEY}" "$TMP" --quiet

python3 - "$TMP" "$BATCH_FILE" <<'PYEOF'
import json, sys

manifest_path, batch_path = sys.argv[1], sys.argv[2]
manifest = json.load(open(manifest_path))
batch    = json.load(open(batch_path))

# Build lookup: (title.lower(), artist.lower()) -> video_id
lookup = {}
for e in batch:
    vid = e.get('id', '').strip()
    if e.get('source') == 'youtube' and vid:
        key = (e['title'].lower().strip(), e['artist'].lower().strip())
        lookup[key] = vid

updated, already, unmatched = 0, 0, []
for entry in manifest:
    key = (entry['title'].lower().strip(), entry['artist'].lower().strip())
    if key in lookup:
        if entry.get('video_id'):
            already += 1
        else:
            entry['video_id'] = lookup[key]
            updated += 1
    else:
        unmatched.append(f"  {entry['artist']} — {entry['title']}")

print(f"updated={updated}  already_had_id={already}  unmatched={len(unmatched)}")
if unmatched:
    print("No match in batch.json for:")
    print('\n'.join(unmatched))

with open(manifest_path, 'w') as f:
    json.dump(manifest, f, indent=2, ensure_ascii=False)
PYEOF

echo "Re-uploading patched manifest..."
aws s3 cp --endpoint-url "$R2_ENDPOINT" \
    "$TMP" "s3://${R2_BUCKET_NAME}/${MANIFEST_R2_KEY}"
echo "Done. Run 'import-r2' on the server to sync to DB."
