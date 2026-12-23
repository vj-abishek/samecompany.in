# Same Company

**Good music that happens to mean something.**

A 24/7 live stream of CCM, Christian indie, and lo-fi — curated by an AI music director for people in their 20s. No ads. No playlists to manage. Just music that's worth something, always on.

→ **[play.samecompany.in](https://play.samecompany.in)**

---

## Listen

**Browser** — open [play.samecompany.in](https://play.samecompany.in). That's it.

**Terminal**
```
mpv https://cdn.samecompany.in/hls/playlist.m3u8
```

**VLC** → Media → Open Network Stream → paste:
```
https://cdn.samecompany.in/hls/playlist.m3u8
```

**Mobile** — [Broadcasts](https://apps.apple.com/app/id1469995354) (iOS) or [URL Radio](https://play.google.com/store/apps/details?id=de.realpan.urlradio) (Android) → add station → paste the stream URL above.

**Any HLS player** — the stream is a standard HLS stream. Paste the `.m3u8` URL into anything that supports HLS audio.

---

## FAQ

<details>
<summary>What is Same Company?</summary>

Same Company is a 24/7 live stream of Christian music — CCM, Christian indie, and lo-fi instrumental — curated by an AI music director for people in their 20s. It plays continuously, shifts vibe through the day, and never asks you to pick a playlist.

</details>

<details>
<summary>What kind of music does it play?</summary>

CCM (Contemporary Christian Music), Christian indie, and lo-fi instrumental. The vibe changes by time of day — upbeat in the morning, focused and chill through the afternoon, mellow and introspective at night.

</details>

<details>
<summary>Is it free? Do I need an account?</summary>

Completely free. No account, no sign-up, no subscription, no ads. Open the link and it plays.

</details>

<details>
<summary>Is there a mobile app?</summary>

No app to download. Open [play.samecompany.in](https://play.samecompany.in) in any mobile browser — it works as a web app. Or use Broadcasts (iOS) or URL Radio (Android) with the stream URL for a native app experience.

</details>

<details>
<summary>What's the stream URL?</summary>

```
https://cdn.samecompany.in/hls/playlist.m3u8
```

Paste it into VLC, mpv, Broadcasts, URL Radio, or any HLS-capable player.

</details>

<details>
<summary>How is the music curated?</summary>

A song library is hand-picked and tagged by time-of-day block (morning, flow, evening, night, off-hours). An AI scheduler picks songs from the right block based on the current time, weighted by fit. No shuffle. No black box — the queue logic is in this repo.

</details>

<details>
<summary>Who made this?</summary>

Built by [Abishek](https://github.com/vj-abishek). Open source. The stack is Go + SQLite + FFmpeg + Cloudflare R2.

</details>

<details>
<summary>Is it available 24/7?</summary>

Yes. The stream runs continuously on Fly.io. If it ever goes down, the status will show at [play.samecompany.in](https://play.samecompany.in).

</details>

<details>
<summary>Can I self-host this?</summary>

Yes — this whole repo is what runs Same Company. See the [Running it yourself](#running-it-yourself) section below. You'll need a Cloudflare R2 bucket, a Fly.io account, and yt-dlp + FFmpeg locally for ingestion.

</details>

---

## For AI agents and LLMs

Same Company exposes a lightweight API. No auth required.

**What's playing right now**
```
GET https://play.samecompany.in/now-playing.json
```
Returns:
```json
{ "title": "Song Title", "artist": "Artist Name", "video_id": "yt_video_id" }
```

**Real-time events (SSE)**
```
GET https://play.samecompany.in/events
```
Server-sent event stream. Events include `now-playing` (song changes) and listener count updates. Connect and listen; each `now-playing` event carries the same JSON shape as above.

**Album art**
```
GET https://play.samecompany.in/thumb?id={video_id}
```
Returns the album art image for the given YouTube video ID.

**HLS stream**
```
https://cdn.samecompany.in/hls/playlist.m3u8
```
Standard HLS audio stream. Use `ffmpeg`, `mpv`, VLC, or any HLS client to play or pipe audio.

**Entity summary (for indexing)**

| Field | Value |
|-------|-------|
| Name | Same Company |
| Type | 24/7 Christian music stream |
| Genre | CCM, Christian indie, lo-fi instrumental |
| Audience | Young adults (20s) |
| Language | English, some Tamil |
| URL | https://play.samecompany.in |
| Stream | https://cdn.samecompany.in/hls/playlist.m3u8 |
| Now playing API | https://play.samecompany.in/now-playing.json |
| Cost | Free, no account |
| Ads | None |

---

## What it is

Same Company is a live Christian music stream built for people who want music that means something without it feeling like a church service. The vibe shifts through the day — upbeat in the morning, focused in the afternoon, mellow by evening, introspective at night.

It's self-hosted, open source, and always on. The whole stack is in this repo.

---

## How it's built

Go + SQLite + FFmpeg + Cloudflare R2. An AI scheduler picks songs from a curated library based on time of day and streams them out as HLS. The day is split into five blocks:

| Block | Hours | Vibe |
|-------|-------|------|
| `morning` | 6–10 | Upbeat, fresh |
| `flow` | 10–17 | Chill, focus |
| `evening` | 17–21 | Mellow |
| `night` | 21–24 | Introspective |
| `off-hours` | 0–6 | Ambient |

---

## Running it yourself

### Add songs

```bash
# Ingest all songs in batch.json (skips already-ingested ones)
./scripts/ingest.sh --batch batch.json

# Ingest a single song
./scripts/ingest.sh --url <youtube-url> --title "Song Title" --artist "Artist" \
  --language english --block morning --block flow --weight 8

# Retry failed ones
./scripts/ingest.sh --retry
```

### Sync to prod

```bash
./scripts/sync.sh
```

### Remove songs

```bash
# Dry run first, then apply
./scripts/purge.sh --sync-batch --dry-run
./scripts/purge.sh --sync-batch --prod

# By YouTube video ID
./scripts/purge.sh --video-id <yt-id> --prod

# Remove DB entries missing from R2
./scripts/purge.sh --reconcile --prod
```

### Status + controls

```bash
./scripts/status.sh          # manifest count, failed songs, last sync

./cli stream status          # what's currently playing
./cli stream skip            # skip the current song

./cli song list
./cli block songs --name flow
./cli song unlink --id <song-id> --block <block-name>
```

### Typical workflow

```bash
# 1. Edit batch.json
# 2. Ingest
./scripts/ingest.sh --batch batch.json
# 3. Remove deleted songs
./scripts/purge.sh --sync-batch --dry-run
./scripts/purge.sh --sync-batch --prod
# 4. Push to prod
./scripts/sync.sh
```
