# Same Company

24/7 live music stream. Go + SQLite + FFmpeg + Cloudflare R2.

## How it works

1. `batch.json` is the source of truth — the list of songs to play
2. `ingest.sh` downloads each song from YouTube, transcodes it, uploads to R2, and writes to `ingest/manifest.json` in R2
3. `sync.sh` imports the R2 manifest into the prod SQLite DB on Fly
4. The scheduler picks songs from the DB and streams them via HLS

---

## Scripts

### Add / update songs

```bash
# Ingest all songs in batch.json (skips already-ingested ones)
./scripts/ingest.sh --batch batch.json

# Ingest a single song
./scripts/ingest.sh --url <youtube-url> --title "Song Title" --artist "Artist" \
  --language tamil --block morning --block flow --weight 8

# Retry any that failed
./scripts/ingest.sh --retry
```

### Sync to prod

```bash
# Import R2 manifest → prod DB on Fly
./scripts/sync.sh
```

### Remove songs

```bash
# Remove songs that were deleted from batch.json (dry run first)
./scripts/purge.sh --sync-batch --dry-run
./scripts/purge.sh --sync-batch --prod

# Remove specific songs by YouTube video ID
./scripts/purge.sh --video-id <yt-id> [--video-id <yt-id>...] --prod

# Remove DB entries that are missing from the R2 manifest
./scripts/purge.sh --reconcile --prod
```

`--prod` also cleans the Fly DB via SSH. Without it, only local R2 and DB are touched.

### Check status

```bash
# Show manifest song count, failed songs, last sync time
./scripts/status.sh
```

### Live stream controls

```bash
# Show what's currently playing
./cli stream status

# Skip the current song
./cli stream skip
```

### Manage songs in DB directly

```bash
# List all songs
./cli song list

# List songs in a specific block
./cli block songs --name flow

# Unlink a song from a block
./cli song unlink --id <song-id> --block <block-name>
```

---

## Blocks

| Block | Hours | Vibe |
|-------|-------|------|
| `morning` | 6–10 | Upbeat, fresh |
| `flow` | 10–17 | Chill, focus |
| `evening` | 17–21 | Mellow |
| `night` | 21–24 | Introspective |
| `off-hours` | 0–6 | Ambient |

---

## Typical workflow for song changes

```bash
# 1. Edit batch.json
# 2. Ingest new songs
./scripts/ingest.sh --batch batch.json

# 3. Remove deleted songs from R2 + DB
./scripts/purge.sh --sync-batch --dry-run
./scripts/purge.sh --sync-batch --prod

# 4. Sync to prod
./scripts/sync.sh
```
