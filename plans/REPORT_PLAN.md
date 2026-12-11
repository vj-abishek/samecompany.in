# Song Report — Implementation Plan

## What it does
Listener clicks a thumbs-down button on the now-playing bar → confirm tap → the current song is recorded as reported in SQLite. No broadcast, no floats — private signal for the DJ agent. DJ agent only acts on songs with ≥ 3 reports.

---

## Abuse prevention
Two layers:
1. **Confirm tap** — button click reveals an inline "Report?" confirmation (same row, monospace, matches existing UI). Eliminates accidental reports.
2. **Threshold ≥ 3** — DJ agent ignores songs with fewer than 3 reports. One bad actor cannot affect the playlist alone.

Combined with the existing 1-per-song-per-fp/IP-per-24h rate limit, the system is robust without adding friction for legitimate users.

---

## Emoji / Icon
Use a plain SVG thumbs-down (inline, no CDN). Same size and opacity style as the existing YouTube icon in the now-playing bar.

---

## Architecture

```
Button click → show inline confirm ("Report?" + ✓ / ✕)
  → Confirm click
  → POST /report {"video_id":"...", "fp":"..."}
  → Go validates video_id non-empty
  → Rate limit: 1 per (video_id:fp/IP) per 24h
      → if exceeded: 204 (silent, button already in reported state)
  → Upsert song_reports (song_id, count, title, artist, last_at)
  → 204
```

No SSE broadcast. No reaction channel. Reports are private.

---

## Files to change

| File | Change |
|---|---|
| `cmd/scheduler/main.go` | `reportLimiter`, `handleReport`, wire to mux |
| `cmd/scheduler/static/index.html` | Thumbs-down button in now-playing bar, click handler, reset on song change |
| DB schema (run at startup) | `CREATE TABLE IF NOT EXISTS song_reports` |

---

## 1. Rate Limiter

Reuse the existing `rateLimiter` struct (already in main.go).

```go
const (
    reportMax    = 1
    reportWindow = 24 * time.Hour  // one report per song per day per fp/IP
)

var reportLimiter = &rateLimiter{buckets: make(map[string][]time.Time)}
```

Cleanup:
```go
startLimiterCleanup(reportLimiter, reportWindow)
```

The bucket key is `video_id + ":" + fp` — combines song and reporter so the same person can report different songs but not the same song twice per day.

---

## 2. POST /report Handler

```go
func handleReport(h *hub.Hub) http.HandlerFunc {
    return func(w http.ResponseWriter, r *http.Request) {
        if r.Method != http.MethodPost {
            http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
            return
        }

        r.Body = http.MaxBytesReader(w, r.Body, 256)

        var payload struct {
            VideoID string `json:"video_id"`
            FP      string `json:"fp"`
        }
        if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
            http.Error(w, "bad request", http.StatusBadRequest)
            return
        }

        if payload.VideoID == "" {
            http.Error(w, "missing video_id", http.StatusBadRequest)
            return
        }

        ip, _, _ := net.SplitHostPort(r.RemoteAddr)
        if realIP := r.Header.Get("X-Real-IP"); realIP != "" {
            ip = realIP
        }

        fp := payload.FP
        if !isHexFP(fp) {
            fp = ip
        }

        // Key = video_id + fp so same person can report different songs
        key := payload.VideoID + ":" + fp
        if !reportLimiter.AllowN(key, reportMax, reportWindow) {
            w.WriteHeader(http.StatusNoContent) // silent — already reported
            return
        }

        // Get song metadata from hub last event
        var np struct {
            Title  string `json:"title"`
            Artist string `json:"artist"`
        }
        if last := h.Last(); last.Name == "now-playing" {
            json.Unmarshal(last.Data, &np) //nolint:errcheck
        }

        select {
        case rpCh <- reportEvent{
            SongID: payload.VideoID,
            Title:  np.Title,
            Artist: np.Artist,
        }:
        default:
        }

        w.WriteHeader(http.StatusNoContent)
    }
}
```

---

## 3. DB Schema + Flusher

```sql
CREATE TABLE IF NOT EXISTS song_reports (
  song_id  TEXT PRIMARY KEY,
  count    INTEGER NOT NULL DEFAULT 0,
  title    TEXT,
  artist   TEXT,
  last_at  INTEGER   -- unix epoch of last report
);
```

One row per song (not per emoji like reactions). Count accumulates.

```go
type reportEvent struct {
    SongID, Title, Artist string
}

var rpCh = make(chan reportEvent, 128)

const upsertReport = `
    INSERT INTO song_reports (song_id, count, title, artist, last_at)
    VALUES (?, 1, ?, ?, unixepoch())
    ON CONFLICT(song_id) DO UPDATE
        SET count=count+1, title=excluded.title,
            artist=excluded.artist, last_at=unixepoch()`

func runReportFlusher(sqlDB *sql.DB) {
    ticker := time.NewTicker(3 * time.Second)
    defer ticker.Stop()
    var buf []reportEvent

    for {
        select {
        case ev := <-rpCh:
            buf = append(buf, ev)
            if len(buf) < 32 {
                continue
            }
        case <-ticker.C:
            if len(buf) == 0 {
                continue
            }
        }
        tx, err := sqlDB.Begin()
        if err != nil {
            continue // keep buf, retry next tick
        }
        for _, ev := range buf {
            tx.Exec(upsertReport, ev.SongID, ev.Title, ev.Artist) //nolint:errcheck
        }
        if err = tx.Commit(); err != nil {
            tx.Rollback() //nolint:errcheck
        }
        buf = buf[:0]
    }
}
```

---

## 4. Caddyfile

```caddy
handle /report {
    reverse_proxy localhost:8081 {
        header_up X-Real-IP {remote_host}
    }
}
```

---

## 5. Frontend — index.html

### Design system rules
All new elements follow the existing conventions:
- `font-family: var(--font-mono)`, `font-size: 0.6rem`, `letter-spacing: 0.1em`, `text-transform: uppercase`
- Colors: `rgba(255,255,255,0.25–0.45)` for inactive, `rgba(255,255,255,0.8)` for active
- No border-radius beyond what already exists
- No backgrounds beyond `rgba(0,0,0,0.88)` with `blur(8px)`

### A. Thumbs-down button + inline confirm (in now-playing bar)

The button lives in `.np-row`, right-aligned via `margin-left: auto`. On click it transitions inline — no modal, no overlay — to a monospace "REPORT? · Y · N" confirmation in the same row. Matches the existing label/separator style.

```html
<!-- add inside .np-row, after the np-link -->
<div id="report-wrap">
  <button id="report-btn">
    <svg width="11" height="11" viewBox="0 0 24 24" fill="none">
      <path d="M17 2H7a2 2 0 0 0-2 2v9a2 2 0 0 0 2 2h3l2 4a1 1 0 0 0 2 0v-4h3a2 2 0 0 0 2-2V4a2 2 0 0 0-2-2Z"
            stroke="currentColor" stroke-width="1.5" stroke-linejoin="round"/>
    </svg>
  </button>
  <span id="report-confirm" hidden>
    <span class="np-sep">·</span>
    <span class="np-label">Report?</span>
    <span class="np-sep">·</span>
    <button id="report-yes">Y</button>
    <span class="np-sep">/</span>
    <button id="report-no">N</button>
  </span>
</div>
```

```css
#report-wrap {
  margin-left: auto; flex-shrink: 0;
  display: flex; align-items: center; gap: 0.4rem;
}
#report-btn {
  background: none; border: none; cursor: pointer;
  color: rgba(255,255,255,0.25);
  padding: 0;
  transition: color 0.15s;
  -webkit-tap-highlight-color: transparent;
  touch-action: manipulation;
  display: flex; align-items: center;
}
#report-btn:hover { color: rgba(255,255,255,0.55); }
#report-btn.reported { color: rgba(255,255,255,0.15); pointer-events: none; }
#report-confirm {
  display: flex; align-items: center; gap: 0.4rem;
  font-family: var(--font-mono); font-size: 0.6rem;
  letter-spacing: 0.1em; text-transform: uppercase;
}
#report-yes, #report-no {
  background: none; border: none; cursor: pointer;
  font: inherit; letter-spacing: inherit; text-transform: inherit;
  color: rgba(255,255,255,0.45);
  padding: 0;
  -webkit-tap-highlight-color: transparent;
  touch-action: manipulation;
  transition: color 0.15s;
}
#report-yes:hover { color: rgba(255,255,255,0.8); }
#report-no:hover  { color: rgba(255,255,255,0.8); }
```

### B. Click handler

```js
let reportedVideoId = '';
let reportConfirmTimer = null;

const reportBtn     = document.getElementById('report-btn');
const reportConfirm = document.getElementById('report-confirm');
const reportYes     = document.getElementById('report-yes');
const reportNo      = document.getElementById('report-no');

function hideConfirm() {
  reportConfirm.hidden = true;
  clearTimeout(reportConfirmTimer);
  reportConfirmTimer = null;
}

reportBtn.addEventListener('click', () => {
  reportConfirm.hidden = false;
  // Auto-dismiss confirm after 4s if no action
  reportConfirmTimer = setTimeout(hideConfirm, 4000);
});

reportNo.addEventListener('click', hideConfirm);

reportYes.addEventListener('click', () => {
  const videoId = npLink.href.includes('youtube')
    ? new URL(npLink.href).searchParams.get('v')
    : '';
  if (!videoId || videoId === reportedVideoId) { hideConfirm(); return; }

  hideConfirm();
  reportedVideoId = videoId;
  reportBtn.classList.add('reported');

  fetch('/report', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ video_id: videoId, fp: RX_FP }),
  }).catch(() => {});
});
```

### C. Reset on song change

In `applyNowPlaying`, after song title updates:
```js
reportedVideoId = '';
reportBtn.classList.remove('reported');
hideConfirm();
```

### D. Hide when no video_id

Button shown only when the YouTube link is active:
```js
reportBtn.style.display = d.video_id ? '' : 'none';
```
Called inside `applyNowPlaying`.

---

## Implementation Order

1. `cmd/scheduler/main.go` — `reportEvent`, `rpCh`, `reportLimiter`, `handleReport`, `runReportFlusher`, wire to mux, schema + cleanup at startup
2. `Caddyfile` — add `/report` block
3. `cmd/scheduler/static/index.html` — button in now-playing bar, CSS, click handler, reset in `applyNowPlaying`

---

## DJ Agent Query

```sql
-- Most reported songs
SELECT song_id, title, artist, count
FROM song_reports
ORDER BY count DESC
LIMIT 20;
```

---

## Edge Cases

| Case | Handling |
|---|---|
| Song has no video_id | Button hidden; confirm never appears |
| Accidental click | Confirm step required — N or 4s timeout dismisses it |
| Same person reports same song twice | `reportLimiter` key = `video_id:fp` → 204 silently; button stays in reported state |
| Song changes while confirm is open | `applyNowPlaying` calls `hideConfirm()` and resets state |
| Song changes while report POST in flight | `video_id` sent in payload — always correct regardless of timing |
| Single bad actor reports many songs | Each song needs ≥ 3 independent reporters before DJ agent acts |
| No FP loaded yet | Falls back to IP as key |
| rpCh full | Non-blocking send — report silently dropped (channel sized 128) |
| Confirm left open | Auto-dismisses after 4s |
