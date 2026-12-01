# Ingest Pipeline — Plan

> Goal: take content from any source, transcode to streamable spec, upload to R2, register in manifest. No duplicates, no data loss on partial failures.

---

## Idempotency — run as many times as you want, same result

Every stage is safe to re-run. No duplicates, no errors, no side effects.

| Stage | How it's idempotent |
|-------|-------------------|
| Whole pipeline | If `r2_key` already in manifest → skip everything (download, transcode, upload). Use `--force` to override. |
| R2 upload | `aws s3 cp` overwrites — same file = same result |
| Manifest append | keyed on `r2_key` — existing entry is updated, never duplicated |
| Prod import | song upsert on `r2_key`, block link upsert on `(block_id, song_id)` — re-running = no-op if nothing changed |
| Retry | removes from `failed.json` only on success — safe to run multiple times |

**What this means in practice:**
- Run `ingest.sh --batch batch.json` again → songs already in manifest are skipped entirely, only new ones are processed
- Run `sync.sh` again → already-imported songs are updated not duplicated
- Kill the script mid-run → re-run picks up where it left off
- Use `--force` to re-download, re-transcode and re-upload a song that's already in the manifest

---

## Design principle — 4 clean stages

Every source goes through the same pipeline regardless of where it came from:

```
1. ACQUIRE   → get a local file (download or copy)
2. TRANSCODE → ffmpeg → standardized .mp4
3. UPLOAD    → push to R2
4. REGISTER  → append/update manifest.json in R2
```

Adding a new source (Spotify, SoundCloud, direct URL) only requires a new ACQUIRE step — stages 2–4 never change.

---

## Sources (ACQUIRE)

| Source | How |
|--------|-----|
| YouTube / any yt-dlp URL | `yt-dlp` download to temp dir |
| Local file (mp4, mkv, webm) | use directly |
| Local audio (mp3, m4a, flac, wav) | needs `--artwork` flag or `DEFAULT_ARTWORK` env |
| *(future)* Direct .mp4 URL | `curl` download |
| *(future)* Spotify | third-party tool (spotdl etc.) |

---

## Transcode spec

All sources are normalized to the same output regardless of input:

```
Container:     .mp4
Video codec:   H.264 (libx264)
Audio codec:   AAC-LC
Resolution:    1280x720
Frame rate:    30fps
Audio rate:    44100 Hz
Audio bitrate: 128kbps
Pixel format:  yuv420p
```

### Case A — video input (mp4, mkv, webm, etc.)
```bash
ffmpeg -i input \
  -c:v libx264 -c:a aac -b:a 128k \
  -ar 44100 -r 30 -s 1280x720 \
  -pix_fmt yuv420p \
  output.mp4
```

### Case B — audio input + artwork image
```bash
ffmpeg -loop 1 -i artwork.jpg -i song.mp3 \
  -c:v libx264 -c:a aac -b:a 128k \
  -ar 44100 -r 30 -s 1280x720 \
  -pix_fmt yuv420p -shortest \
  output.mp4
```

### Case C — audio input, no artwork
Use `DEFAULT_ARTWORK` env var (path to a branded still image). Falls back to solid black frame if not set.

---

## R2 key naming

```
songs/{artist-slug}-{title-slug}.mp4
```

Slug rules:
- Lowercase
- Replace spaces and special chars with `-`
- Strip non-ascii (handles Tamil etc. — keep only a-z 0-9 -)
- Collapse multiple dashes
- Trim leading/trailing dashes

Example: `AR Rahmān — ரோஜா` → `ar-rahman-roja`

**Collision handling**: two different songs that produce the same slug → append `-2`, `-3` etc. OR use `--r2-key` to set it explicitly.

---

## Manifest (`ingest/manifest.json` in R2)

```json
[
  {
    "r2_key":      "songs/ar-rahman-roja.mp4",
    "title":       "Roja",
    "artist":      "AR Rahman",
    "language":    "tamil",
    "duration":    214,
    "blocks":      ["evening", "night"],
    "weight":      7,
    "ingested_at": "2026-12-01T22:00:00Z"
  }
]
```

**Idempotency**: keyed on `r2_key`. Re-running updates the entry, never duplicates.

---

## Batch input file (`batch.json` — local, not in R2)

Instead of running one song at a time, define a batch file and run once.

```json
[
  {
    "source":   "youtube",
    "id":       "dQw4w9WgXcQ",
    "title":    "Roja",
    "artist":   "AR Rahman",
    "language": "tamil",
    "blocks":   ["evening", "night"],
    "weight":   7
  },
  {
    "source":   "youtube",
    "id":       "abc123xyz",
    "title":    "Mouna Ragam",
    "artist":   "Ilaiyaraja",
    "language": "tamil",
    "blocks":   ["morning"],
    "weight":   5
  },
  {
    "source":   "file",
    "path":     "./local-song.mp4",
    "title":    "Lo-fi Rain",
    "artist":   "Unknown",
    "language": "instrumental",
    "blocks":   ["flow"],
    "weight":   6
  },
  {
    "source":   "file",
    "path":     "./song.mp3",
    "artwork":  "./cover.jpg",
    "title":    "Kadhal",
    "artist":   "AR Rahman",
    "language": "tamil",
    "blocks":   ["night"],
    "weight":   8
  }
]
```

| `source` | Required fields | Description |
|----------|----------------|-------------|
| `youtube` | `id` | YouTube video ID — script builds `https://youtube.com/watch?v={id}` |
| `file` | `path` | Local video or audio file |
| `file` (audio) | `path`, `artwork` | Local audio + artwork image |

Batch behaviour:
- Songs already in manifest → skipped (unless `--force`)
- One song fails → logged to `failed.json`, continues to next
- Manifest updated after each successful song — partial runs are safe to resume
- Prints summary at end: succeeded / skipped / failed

---

## CLI interface

```bash
# single song from YouTube
./scripts/ingest.sh \
  --url "https://youtube.com/watch?v=..." \
  --title "Roja" --artist "AR Rahman" --language tamil \
  --block evening --block night --weight 7

# single local video
./scripts/ingest.sh \
  --file ./roja.mp4 \
  --title "Roja" --artist "AR Rahman" --language tamil \
  --block evening --weight 7

# single local audio + artwork
./scripts/ingest.sh \
  --file ./roja.mp3 --artwork ./cover.jpg \
  --title "Roja" --artist "AR Rahman" --language tamil \
  --block morning --weight 5

# override R2 key to avoid slug collision
./scripts/ingest.sh \
  --file ./roja-alt.mp4 --r2-key songs/ar-rahman-roja-acoustic.mp4 \
  --title "Roja (Acoustic)" --artist "AR Rahman" --language tamil \
  --block night --weight 6

# batch from JSON
./scripts/ingest.sh --batch ./batch.json

# force re-ingest even if already in manifest
./scripts/ingest.sh --batch ./batch.json --force

# retry failed songs
./scripts/ingest.sh --retry
```

---

## Commands

### Ingest (local only — no prod sync)
```bash
./scripts/ingest.sh [options]
```
Acquire → transcode → upload to R2 → write manifest. **Does not touch prod DB.**

### Sync to prod (explicit, manual)
```bash
./scripts/sync.sh
```
One SSH call: reads manifest from R2, upserts into prod SQLite, writes `logs/last_sync` timestamp.
Run whenever you're ready — after one song, after a batch of 50, doesn't matter.

### Retry failed
```bash
./scripts/ingest.sh --retry
```
Reads `logs/failed.json`. For each entry:
- `file` source: checks local file still exists first — warns clearly if not
- `youtube` source: re-downloads from YouTube ID
On success → removed from `failed.json`. On failure → error updated, stays in `failed.json`.

### Status
```bash
./scripts/status.sh
```
Shows:
- Songs in manifest (ready to sync)
- Songs in `failed.json` (need retry)
- Last sync time (read from `logs/last_sync`)

---

## Local logs (`logs/` — gitignored)

```
logs/
  ingest.log    ← full timestamped run log (appended)
  failed.json   ← structured failures, used by --retry
  last_sync     ← timestamp of last successful sync.sh run
```

### `failed.json` format
```json
[
  {
    "source":    "youtube",
    "id":        "dQw4w9WgXcQ",
    "title":     "Roja",
    "artist":    "AR Rahman",
    "language":  "tamil",
    "blocks":    ["evening"],
    "weight":    7,
    "failed_at": "2026-12-01T22:15:00Z",
    "error":     "yt-dlp: HTTP 429 Too Many Requests"
  }
]
```

---

## Prod import

```bash
fly ssh console -C "/app/scheduler import-r2"
```

(called by `sync.sh` — no need to run directly)

- Reads `ingest/manifest.json` from R2
- Upserts each song (keyed on `r2_key`) — no duplicates
- Upserts block links (keyed on `block_id + song_id`) — updates weight if changed
- Per-song transactions — one failure doesn't block others
- Prints: imported / updated / failed counts

---

## Edge cases

### Input / source
| Case | Handling |
|------|----------|
| `r2_key` already in manifest | Skip entire pipeline (no download, no transcode). `--force` overrides. |
| yt-dlp download fails | Log to `failed.json`, clean up temp dir, nothing uploaded |
| Playlist URL passed | Error out — single song only. Playlist support is future scope. |
| `--file` path not found | Exit immediately before any work |
| `--retry` with missing file | Check file exists first, warn clearly, skip that entry |
| Audio with no `--artwork` | Use `DEFAULT_ARTWORK` env var, fall back to black frame |
| Non-latin title/artist | Slug strips to ASCII — may be short, still unique enough |
| Slug collision between two songs | Append `-2`, `-3` OR use `--r2-key` |
| Very short file (< 10s) | Warn but continue |
| File has no audio track | ffprobe check upfront, exit with clear error |
| File has no video track (audio only) | Detected by ffprobe → go to Case B/C |

### Transcode
| Case | Handling |
|------|----------|
| ffmpeg not installed | Exit immediately with install hint |
| ffprobe duration = 0 | Warn, still continue |
| Transcode fails mid-way | Temp file deleted on EXIT trap, nothing uploaded |
| Input already matches spec | Still transcode — ensures consistent encoding |

### Upload / manifest
| Case | Handling |
|------|----------|
| R2 credentials missing | Fail fast at startup before any work |
| Upload interrupted | Re-run is safe — R2 overwrites, manifest skips if already present |
| Manifest missing (first run) | Start with empty `[]` |
| Manifest upload fails | File in R2 but NOT in manifest — re-run safely re-adds |
| Corrupt manifest JSON in R2 | Exit with error + instruction to delete `ingest/manifest.json` and re-run |

---

## Dependencies (local machine)

| Tool | Install |
|------|---------|
| `yt-dlp` | `brew install yt-dlp` |
| `ffmpeg` + `ffprobe` | `brew install ffmpeg` |
| `aws` CLI | `brew install awscli` |
| `python3` | pre-installed on macOS |

---

## Open questions
- [ ] Should manifest entries be marked as "synced" after `import-r2` runs to distinguish pending vs imported?
- [ ] Do we want a `--dry-run` on `sync.sh` / `import-r2` to preview what would be inserted?
- [ ] What image to use as default artwork for audio-only songs (`DEFAULT_ARTWORK`)?
