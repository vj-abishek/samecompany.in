# Same Company — Live Stream
> A 24/7 scheduled video stream with block-based programming for working adults, students, and slow-life listeners. Primarily Tamil/South Indian audience. All content is video — audio tracks have artwork burned in, music videos are standardized to same format.

---

## Blocks (preset, never user-created)

| # | Name       | Time          | Music |
|---|------------|---------------|-------|
| 0 | Off-hours  | 12am – 6am    | Looping ambient fallback video — no song picks |
| 1 | Morning    | 6am – 10am    | Soft Tamil songs, calm melodies |
| 2 | Flow       | 10am – 5pm    | Lo-fi instrumental, focus |
| 3 | Evening    | 5pm – 9pm     | Tamil songs — film, indie, mix |
| 4 | Night      | 9pm – 12am    | Slow Tamil, acoustic, chill |

**Off-hours** is a real block but plays a single looping fallback video (set via `FALLBACK_R2_KEY` env). No DB song picks during this window.

---

## Architecture

```
Pre-processing (local machine)
  raw audio/video → ffmpeg → standardized .mp4 → upload to R2 via CLI

R2 (Cloudflare)
  songs/song-name.mp4          ← source video, read-only at runtime
  rj-drops/drop-name.mp4

Fly Machine (single machine, 3 processes)
  1. Go Scheduler  → picks next song, writes R2 presigned URL to FIFO
  2. FFmpeg        → reads FIFO, streams video, writes .ts chunks to /tmp/hls/
  3. Caddy         → serves /tmp/hls/ over HTTP

Listener
  opens https://samecompany.fly.dev/hls/playlist.m3u8 in any HLS player
```

---

## Folder Structure

```
samecompany/
├── cmd/
│   ├── scheduler/
│   │   └── main.go           ← starts scheduler + ffmpeg + caddy
│   └── cli/
│       └── main.go           ← management CLI (songs, blocks)
│
├── internal/
│   ├── db/
│   │   ├── db.go             ← open DB connection, run automigrate
│   │   ├── models.go         ← all GORM models
│   │   └── seed.go           ← seed 5 blocks on startup (including off-hours)
│   │
│   ├── block/
│   │   └── block.go          ← resolve current block from time, detect transitions
│   │
│   ├── scheduler/
│   │   └── scheduler.go      ← pick next song (weighted random, avoid repeats), write to FIFO
│   │
│   ├── processor/
│   │   └── ffmpeg.go         ← start FFmpeg process, restart on crash, manage FIFO
│   │
│   └── r2/
│       ├── upload.go         ← upload file to R2
│       └── presign.go        ← generate presigned URL (1hr expiry)
│
├── frontend/
│   ├── index.html            ← web player UI
│   ├── player.js
│   └── style.css
│
├── Caddyfile
├── Dockerfile
├── fly.toml
├── go.mod
└── PLAN.md
```

---

## Tech Stack

| Concern | Package |
|---------|---------|
| Language | Go |
| ORM | `gorm.io/gorm` |
| SQLite driver | `gorm.io/driver/sqlite` + `modernc.org/sqlite` (no CGO) |
| CLI | `github.com/spf13/cobra` |
| R2 (S3-compatible) | `github.com/aws/aws-sdk-go-v2` |
| Config / env | `github.com/joho/godotenv` |
| Logging | `log/slog` (stdlib) |
| Stream server | Caddy (binary in Docker) |
| Stream engine | FFmpeg (binary in Docker) |

---

## DB Schema

### GORM Timestamps
Every table embeds `gorm.Model` (except join tables and singletons) which gives:
- `ID` — auto increment primary key
- `CreatedAt` — set on insert
- `UpdatedAt` — set on every update
- `DeletedAt` — soft delete (nullable)

---

### Block
```go
type Block struct {
    gorm.Model
    Name      string `gorm:"uniqueIndex;not null"` // off-hours | morning | flow | evening | night
    StartHour int    `gorm:"not null"`
    EndHour   int    `gorm:"not null"`
    IsOffHours bool  `gorm:"default:false"` // true = play fallback loop, skip song picks
    Songs     []Song `gorm:"many2many:block_songs;"`
}

// Seed data
// {ID: 0, Name: "off-hours", StartHour: 0,  EndHour: 6,  IsOffHours: true}
// {ID: 1, Name: "morning",   StartHour: 6,  EndHour: 10, IsOffHours: false}
// {ID: 2, Name: "flow",      StartHour: 10, EndHour: 17, IsOffHours: false}
// {ID: 3, Name: "evening",   StartHour: 17, EndHour: 21, IsOffHours: false}
// {ID: 4, Name: "night",     StartHour: 21, EndHour: 24, IsOffHours: false}
```
Seeded at startup. Never created via CLI or UI.

---

### Song
```go
type Song struct {
    gorm.Model
    Title        string  `gorm:"not null"`
    Artist       string  `gorm:"not null"`
    Language     string  `gorm:"not null"` // tamil | instrumental | english
    DurationSecs int     `gorm:"not null"`
    R2Key        string  `gorm:"uniqueIndex;not null"` // e.g. songs/ar-rahman-roja.mp4
    Blocks       []Block `gorm:"many2many:block_songs;"`
}
```
Everything is an `.mp4` — audio tracks have artwork burned in, music videos are standardized. No `media_type` field needed. A song can belong to any number of blocks.

---

### BlockSong (custom join table with weight)
```go
type BlockSong struct {
    BlockID   uint      `gorm:"primaryKey"`
    SongID    uint      `gorm:"primaryKey"`
    Weight    int       `gorm:"default:5"` // 1–10, higher = plays more often
    CreatedAt time.Time
    UpdatedAt time.Time
}
```
Weight is per block pairing — same song can have weight 8 in Evening, weight 3 in Morning.

---

### RJDrop
```go
type RJDrop struct {
    gorm.Model
    R2Key        string `gorm:"not null"`
    Trigger      string `gorm:"not null"` // block_start | between_songs
    BlockID      *uint                    // nil = plays in any block
    Block        *Block
    DurationSecs int    `gorm:"not null"`
}
```

---

### PlayHistory
```go
type PlayHistory struct {
    ID       uint      `gorm:"primaryKey;autoIncrement"`
    SongID   uint      `gorm:"not null;index"`
    Song     Song
    PlayedAt time.Time `gorm:"autoCreateTime;index"`
}
```
Used to avoid repeating a song within 3 hours.

---

### StreamState (singleton — id always = 1)
```go
type StreamState struct {
    ID            uint      `gorm:"primaryKey"`
    CurrentBlockID uint     `gorm:"not null"`
    CurrentBlock  Block
    CurrentSongID uint      `gorm:"not null"`
    CurrentSong   Song
    SongStartedAt time.Time `gorm:"not null"`
    NextSongID    *uint     // nil until scheduler pre-picks next song
    NextSong      *Song
    UpdatedAt     time.Time
}
```
Crash recovery: on restart, scheduler reads this to know where the stream was.

---

## R2 Structure

```
r2-bucket/
  songs/
    ar-rahman-roja.mp4
    ilaiyaraja-mouna-ragam.mp4
    lofi-rain-001.mp4
  rj-drops/
    morning-intro-01.mp4
    evening-start-01.mp4
    between-songs-01.mp4
```

Naming: `songs/{artist-title-slug}.mp4` — human readable, no spaces.
Block association is in DB, not in the R2 path.

---

## Media Spec (pre-processed before upload)

Everything is a video file. Audio tracks get an artwork image burned in. Music videos are standardized to the same format. Scheduler treats all assets identically.

```
Container:   .mp4
Video codec: H.264 (libx264)
Audio codec: AAC-LC
Resolution:  1280x720
Frame rate:  30fps
Audio rate:  44100 Hz
Audio bitrate: 128kbps
```

**Audio + artwork → video:**
```bash
ffmpeg -loop 1 -i artwork.jpg -i song.mp3 \
  -c:v libx264 -c:a aac -b:a 128k \
  -ar 44100 -r 30 -s 1280x720 \
  -pix_fmt yuv420p -shortest \
  output.mp4
```

**Music video → standardize:**
```bash
ffmpeg -i input.mp4 \
  -c:v libx264 -c:a aac -b:a 128k \
  -ar 44100 -r 30 -s 1280x720 \
  -pix_fmt yuv420p \
  output.mp4
```

---

## CLI Commands

```bash
# Add a song (upload to R2 + create DB record)
# Duration is auto-detected from the .mp4 file using ffprobe — no need to pass it manually
./cli song add --file ./roja.mp4 --title "Roja" --artist "AR Rahman" --language tamil

# Link song to a block
./cli song link --id 42 --block morning --weight 5
./cli song link --id 42 --block evening --weight 8

# Remove from a block
./cli song unlink --id 42 --block morning

# List songs in a block
./cli block songs --name evening

# List all songs
./cli song list
```

---

## FFmpeg Stream Command

```bash
ffmpeg \
  -re \
  -protocol_whitelist file,http,https,tcp,tls,crypto \
  -f concat \
  -safe 0 \
  -i /tmp/playlist.fifo \
  -c:v copy -c:a copy \
  -f hls \
  -hls_time 6 \
  -hls_list_size 10 \
  -hls_flags delete_segments+append_list \
  -hls_segment_filename '/tmp/hls/seg%03d.ts' \
  /tmp/hls/playlist.m3u8
```

Scheduler writes to `/tmp/playlist.fifo`:
```
ffconcat version 1.0
file 'https://r2.../songs/ar-rahman-roja.mp4?presigned...'
file 'https://r2.../songs/lofi-rain-001.mp4?presigned...'   ← written 30s before prev ends
```

---

## Environment Variables

```env
R2_ACCOUNT_ID=
R2_ACCESS_KEY_ID=
R2_SECRET_ACCESS_KEY=
R2_BUCKET_NAME=
R2_PUBLIC_URL=        ← public base URL for presigned URLs
FALLBACK_R2_KEY=      ← r2 key of the off-hours looping video
DB_PATH=./scheduler.db
HLS_DIR=/tmp/hls
FIFO_PATH=/tmp/playlist.fifo
```

---

## Caddy Config

```
:80 {
    root * /tmp/hls
    file_server
    header Access-Control-Allow-Origin *
}
```

---

## Song Pick Algorithm

**Weighted random — no fixed seed.**

Go 1.20+ seeds `math/rand` automatically on startup. No manual seeding needed. Each pick is independent and unpredictable.

### Steps
```
1. Get all songs linked to current block (via block_songs)
2. Exclude songs played in the last 3 hours (from play_history)
3. If all songs were recently played → reset exclusion window to 1 hour (fallback)
4. Sum weights of remaining eligible songs
5. Pick random number between 0 and total_weight
6. Walk list, subtract each weight → select when value drops below 0
```

### Example
```
Block: Evening
Songs:
  AR Rahman - Roja       weight 8  → eligible
  Ilaiyaraja - Mouna     weight 5  → played 1hr ago → excluded
  AR Rahman - Kadhal     weight 6  → eligible
  Lofi Rain 001          weight 2  → eligible
                total eligible = 16

rand(0–16) = 11
  subtract 8 (Roja)     → 3
  subtract 6 (Kadhal)   → -3  ← picked
```

### Go implementation
```go
func weightedPick(songs []SongWithWeight) Song {
    total := 0
    for _, s := range songs {
        total += s.Weight
    }
    r := rand.Intn(total)
    for _, s := range songs {
        r -= s.Weight
        if r < 0 {
            return s.Song
        }
    }
    return songs[len(songs)-1].Song
}
```

### Edge cases
- **All songs excluded** → relax window from 3hrs to 1hr and retry
- **Only 1 eligible song** → play it regardless
- **Block has no songs** → log warning, play fallback video

---

## Scheduler Logic

```
On boot:
  1. AutoMigrate + seed blocks
  2. Read StreamState → if exists, check elapsed time:
       - elapsed < duration → song still in progress, resume (regenerate presigned URL)
       - elapsed >= duration → song already over, pick fresh song for current block
     If no StreamState → start fresh
  3. Determine current block from time
  4. Pick first song (weighted random, exclude last 3hrs plays)
  5. Generate presigned URL
  6. Write ffconcat header + first file to FIFO
  7. Start FFmpeg process
  8. Update StreamState

Every tick (1s):
  elapsed = now - song_started_at
  remaining = song.duration - elapsed

  if remaining <= 30s and next_song_id is nil:
    pick next song
    if block transition coming → queue RJ drop first
    generate presigned URL
    write to FIFO
    update StreamState.next_song_id

  if remaining <= 0:
    log to PlayHistory
    promote next_song to current
    clear next_song_id
    update StreamState
```

---

## Checklist

### Setup
- [ ] `go mod init github.com/abishek/samecompany`
- [ ] Add all dependencies (`go get`)
- [ ] Create folder structure

### DB
- [ ] Write `internal/db/models.go` — all GORM models
- [ ] Write `internal/db/db.go` — open connection, AutoMigrate, SetupJoinTable
- [ ] Write `internal/db/seed.go` — seed 5 blocks (off-hours + 4 active)

### Block Logic
- [ ] Write `internal/block/block.go` — resolve block from current hour
- [ ] Handle midnight edge case (Night ends at 24 = 0)

### R2
- [ ] Write `internal/r2/upload.go` — upload file to R2
- [ ] Write `internal/r2/presign.go` — generate presigned URL

### Scheduler
- [ ] Write `internal/scheduler/scheduler.go`
  - [ ] Weighted random song pick
  - [ ] Exclude recently played (3hr window)
  - [ ] FIFO writer
  - [ ] Block transition detection
  - [ ] StreamState read/write
  - [ ] PlayHistory logging

### FFmpeg Processor
- [ ] Write `internal/processor/ffmpeg.go`
  - [ ] Create FIFO
  - [ ] Start FFmpeg process
  - [ ] Watch process, restart on crash

### CLI
- [ ] Write `cmd/cli/main.go` with cobra
  - [ ] `song add` — upload .mp4 to R2 + create DB record
  - [ ] `song link` — link to block with weight
  - [ ] `song unlink` — remove from block
  - [ ] `song list` — list all songs
  - [ ] `block songs` — list songs in block
  - [ ] `rjdrop add` — upload RJ drop to R2 + create DB record

### Scheduler Binary
- [ ] Write `cmd/scheduler/main.go`
  - [ ] Wire up DB, block, scheduler, processor
  - [ ] Start all 3 processes (scheduler, ffmpeg, caddy)

### Frontend
> ⏭ Skip for now. Build after stream is working end-to-end.
- [ ] Basic `frontend/index.html` with HLS player (hls.js)
- [ ] Show now playing info
- [ ] Block indicator

### Infra
- [ ] Write `.env.example` with all required env vars
- [ ] Write `Dockerfile`
- [ ] Write `Caddyfile`
- [ ] Write `fly.toml`
- [ ] Deploy to Fly
- [ ] Set R2 env vars on Fly (`fly secrets set`)

### Testing
- [ ] Upload 2–3 test songs via CLI
- [ ] Link to blocks
- [ ] Run scheduler locally
- [ ] Verify HLS output at localhost
- [ ] Deploy and verify on Fly URL
