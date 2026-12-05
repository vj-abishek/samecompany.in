# R2 HLS Serve Plan

> Goal: stop serving .ts and .m3u8 from Caddy/Fly (expensive egress at $0.04/GB).  
> Instead: upload HLS output to R2 and let Cloudflare CDN serve it to viewers.  
> Fly serves only the frontend player UI (HTML/JS/CSS) — negligible bytes.

---

## Current vs Target Architecture

```
CURRENT
  FFmpeg → /tmp/hls/ → Caddy → Fly (pays egress) → viewer

TARGET
  FFmpeg → /tmp/hls/ → R2 Uploader → R2 ──→ Cloudflare CDN → viewer
                                                (zero Fly egress for video)
  Caddy stays but serves frontend UI only
```

---

## Steps (in order)

### Step 1 — Enable public access on R2 bucket

In Cloudflare dashboard:
- **R2 → bucket → Settings → Public Access → Allow Access**  
  This gives a URL like `https://pub-<hash>.r2.dev` — use this temporarily for testing.
- Optionally add a custom domain (e.g. `cdn.samecompany.in`) once confirmed working.
- Set bucket CORS policy:
  ```json
  [
    {
      "AllowedOrigins": ["*"],
      "AllowedMethods": ["GET", "HEAD"],
      "AllowedHeaders": ["*"],
      "MaxAgeSeconds": 86400
    }
  ]
  ```

> **Must complete before testing player against R2 URL.**

---

### Step 2 — Build the R2 Uploader (`internal/uploader/uploader.go`)

A new goroutine that runs alongside FFmpeg:

**What it does:**
1. Polls `/tmp/hls/` every 500ms for new `.ts` files
2. For each new segment:
   - PUT `hls/seg{N}.ts` → R2 with `Cache-Control: public, max-age=31536000, immutable`
   - Confirm 200 OK
   - PUT `hls/playlist.m3u8` → R2 with `Cache-Control: public, max-age=2, s-maxage=2`
3. Tracks all uploaded segments; deletes them from R2 after `(window + 3) × 2s` grace period
4. Also uploads `now-playing.json` when it changes

**Ordering guarantee:**  
Playlist in R2 is never updated until the segment it references is confirmed in R2.  
This means no 404s at the live edge.

**Retries:** 3 attempts with exponential backoff (1s, 2s, 4s) per PUT.

**Cleanup:** When a segment leaves the local playlist window (FFmpeg deleted it locally),
the uploader waits 26s (10 window + 3 extra × 2s) then deletes it from R2.

**New env vars:**
```
R2_HLS_PREFIX=hls/        # R2 key prefix for all HLS objects
HLS_WINDOW_SIZE=10        # must match -hls_list_size in ffmpeg
```

---

### Step 3 — Add `temp_file` to FFmpeg flags

Change in `internal/processor/ffmpeg.go`:

```
BEFORE: -hls_flags append_list+delete_segments+independent_segments+omit_endlist
AFTER:  -hls_flags append_list+delete_segments+independent_segments+omit_endlist+temp_file
```

`temp_file` makes FFmpeg write `seg.ts.tmp` → rename to `seg.ts` atomically.  
The uploader polls for `.ts` only, so it always reads a complete segment.  
Without this, the uploader could upload a half-written segment.

Also: reduce `-hls_list_size` from `30` → `10` (20s window is enough for live; 60s wastes R2 storage and slows initial player buffer).

---

### Step 4 — Wire uploader into `cmd/scheduler/main.go`

Add one goroutine alongside the existing FFmpeg and scheduler goroutines:

```go
wg.Add(1)
go func() {
    defer wg.Done()
    up := uploader.New(uploader.Config{
        HLSDir:      hlsDir,
        Bucket:      bucket,
        Prefix:      getEnv("R2_HLS_PREFIX", "hls/"),
        WindowSize:  10,
        RetainExtra: 3,
    }, s3c)
    up.Run(ctx)
}()
```

No other changes to main logic.

---

### Step 5 — Update the frontend player URL

In `cmd/scheduler/static/` (the player HTML/JS):

```
BEFORE: https://samecompany.fly.dev/hls/playlist.m3u8
AFTER:  https://cdn.samecompany.in/hls/playlist.m3u8   (or R2 public URL)
```

Also update the `now-playing.json` fetch URL to point to R2.

The hls.js config should also be tuned for Indian mobile:
```js
{
  maxBufferLength: 30,
  liveSyncDurationCount: 3,
  liveMaxLatencyDurationCount: 10,
  fragLoadingMaxRetry: 6,
  fragLoadingRetryDelay: 1000,
}
```

---

### Step 6 — Slim down Caddyfile

Remove the `.ts` and `.m3u8` and `now-playing.json` routes — Cloudflare handles those.  
Caddy becomes a pure static file server for the player UI:

```caddy
:80 {
    handle {
        root * /app/static
        file_server
    }

    handle /healthz {
        respond 200
    }
}
```

---

### Step 7 — Set Cloudflare Cache Rules (via dashboard)

After R2 public access is on and segments are flowing:

| URL pattern | Edge TTL | Why |
|-------------|----------|-----|
| `*.ts` | 1 year | Segments are immutable, named by epoch |
| `*.m3u8` | 2s | Rolling live playlist must stay fresh |
| `now-playing.json` | bypass | Changes every song |

Verify:
```bash
curl -I https://cdn.samecompany.in/hls/seg123456.ts | grep cf-cache-status
# Expect: cf-cache-status: HIT (after first request warms the edge)

curl -I https://cdn.samecompany.in/hls/playlist.m3u8 | grep cf-cache-status
# Expect: cf-cache-status: DYNAMIC or MISS (short TTL = cache but refreshes quickly)
```

---

### Step 8 — Test before cutting over

Checklist:
- [ ] Segments appear in R2 within 1s of being written locally
- [ ] `playlist.m3u8` in R2 never references a segment not yet in R2
- [ ] Player loads at `https://cdn.samecompany.in/hls/playlist.m3u8` without buffering
- [ ] `cf-cache-status: HIT` for `.ts` after warm-up
- [ ] Kill FFmpeg mid-stream → player recovers automatically
- [ ] Restart Fly machine → uploader resumes, no 404s within 2 segments

---

### Step 9 — Deploy

```bash
fly deploy
```

No Fly config changes needed. The uploader runs inside the same process.

After confirming R2 is working:
- Remove old Caddy HLS routes (Step 6 is done at this point)
- Fly egress drops to near zero for video

---

## What Does NOT Change

| Thing | Stays the same |
|-------|----------------|
| FFmpeg command structure | Yes (only add temp_file + reduce list_size) |
| Song picking / scheduler logic | Yes |
| SQLite / StreamState | Yes |
| Pre-download logic | Yes |
| Fly machine spec | Yes (`shared-cpu-1x`, 1GB RAM) |
| R2 source bucket for MP4s | Yes (private, unchanged) |

---

## Cost Impact

| Item | Before | After |
|------|--------|-------|
| Fly egress (video) | $0.04/GB × all viewers | **$0** |
| R2 Class A ops | 0 | ~$0.19/month |
| R2 storage (10 × 400KB cycle) | 0 | ~$0.001/month |
| Cloudflare CDN | 0 | **$0** (free tier) |

Break-even: **1.5GB of viewer traffic/month** (~2 concurrent listeners).

---

## Open Questions

1. **Custom domain on R2?** `pub-<hash>.r2.dev` works for testing. For production, set up `cdn.samecompany.in` as a custom R2 domain in Cloudflare DNS.
2. **now-playing.json location?** Could stay on Caddy (tiny, not video). Plan above moves it to R2 for consistency. Confirm preference.
3. **Fly HTTP service still needed?** Yes, for the frontend player UI. Keep Caddy.
