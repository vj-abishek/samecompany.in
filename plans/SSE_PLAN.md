# SSE Live Listener Count — Implementation Plan

## Goal
Replace the 6-second polling loop for `now-playing.json` with a Server-Sent Events (SSE)
connection. Every open browser tab becomes a counted "listener". The player receives
now-playing updates instantly (push) and shows a live listener count overlaid on the player.

---

## Architecture Overview

```
Browser tab
  └── EventSource('/events')
        │  (persistent HTTP connection)
        ▼
Caddy :80
  └── reverse_proxy /events → localhost:8081
        │  (flush_interval -1, no buffering)
        ▼
Go HTTP server :8081
  └── GET /events handler
        │
        ├── hub.Connect()  → registers client channel
        ├── sends initial snapshot (now-playing + count)
        ├── streams events until tab closes
        └── hub.Disconnect()  → deregisters, broadcasts new count
```

---

## Files Changed / Created

| File | Change |
|---|---|
| `internal/hub/hub.go` | **New** — SSE connection hub |
| `cmd/scheduler/main.go` | Add HTTP server + wire hub |
| `internal/scheduler/scheduler.go` | Accept hub, call Broadcast on song change |
| `Caddyfile` | Add `/events` reverse proxy block |
| `cmd/scheduler/static/index.html` | Replace polling with EventSource, add listener count UI |

---

## Step 1 — `internal/hub/hub.go`

### What it does
Manages the set of active SSE client channels. All methods are goroutine-safe.

### Types

```go
type Event struct {
    Name string // SSE event name, e.g. "now-playing", "listeners"
    Data []byte // raw JSON payload
}

type Hub struct {
    mu      sync.RWMutex
    clients map[chan Event]struct{}
    last    Event // last now-playing event, for new-joiner snapshot
}
```

### Methods

| Method | Behaviour |
|---|---|
| `New() *Hub` | Returns a ready hub with empty client map |
| `Connect() chan Event` | Creates a **buffered channel (cap 4)**, registers it, broadcasts updated count, returns channel |
| `Disconnect(chan Event)` | Removes channel from map, closes it, broadcasts updated count |
| `Broadcast(name string, data []byte)` | Sends to every client; uses non-blocking send — slow/stale clients are **dropped, never blocked** |
| `SetLast(e Event)` | Stores last now-playing event so new joiners get an instant snapshot |
| `Count() int` | Returns current client count (read lock) |

### Slow client handling (critical)
```go
select {
case ch <- event:
default:
    // client channel full — drop this event, do not block
}
```
Without this, one slow or disconnected client blocks every other listener.

### No goroutine leak guarantee
`Disconnect` always closes the channel. The SSE handler's read loop exits when
the channel is closed. `defer hub.Disconnect(ch)` in every handler ensures cleanup
even on panic.

---

## Step 2 — HTTP server in `cmd/scheduler/main.go`

### Port
Listen on `SSE_ADDR` env var, default `:8081`. Never conflicts with Caddy on `:80`.

### Handler: `GET /events`

**Headers set immediately:**
```
Content-Type:      text/event-stream
Cache-Control:     no-cache
Connection:        keep-alive
X-Accel-Buffering: no        ← tells Nginx/Caddy: do not buffer this response
```

**On connect:**
1. Assert `http.Flusher` is supported — if not, return 500 (should never happen with Go's `net/http`).
2. `ch := hub.Connect()` — register client.
3. `defer hub.Disconnect(ch)` — guaranteed cleanup.
4. Send snapshot immediately: last now-playing event + current listener count.
5. Flush.

**Main loop:**
```go
for {
    select {
    case <-r.Context().Done():
        return  // client disconnected or server shutting down
    case ev, ok := <-ch:
        if !ok { return }  // hub closed this channel (shutdown)
        writeSSEEvent(w, ev)
        flusher.Flush()
    }
}
```

**SSE wire format:**
```
event: now-playing\n
data: {"title":"...","artist":"...","video_id":"...","show":"morning","reason":"..."}\n
\n
event: listeners\n
data: {"count":3}\n
\n
```

### Keepalive comments
Every 25 seconds, send `: keepalive\n\n` (SSE comment). This:
- Prevents Caddy / load balancers from timing out idle connections
- Tells browser the connection is still alive (avoids spurious reconnect)

```go
keepalive := time.NewTicker(25 * time.Second)
defer keepalive.Stop()

for {
    select {
    case <-r.Context().Done(): return
    case ev, ok := <-ch:
        if !ok { return }
        writeSSEEvent(w, ev)
        flusher.Flush()
    case <-keepalive.C:
        fmt.Fprintf(w, ": keepalive\n\n")
        flusher.Flush()
    }
}
```

### Graceful shutdown
```go
srv := &http.Server{Addr: addr, Handler: mux}

// In shutdown goroutine:
shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
srv.Shutdown(shutdownCtx)
```
When `Shutdown` is called, in-flight SSE handlers receive `r.Context().Done()` and
exit cleanly. No hanging goroutines.

---

## Step 3 — Wire hub into scheduler

### `scheduler.New(...)` signature change
```go
func New(database, s3c, bucket, fallback, hlsDir, videoLookupPath string, h *hub.Hub) *Scheduler
```

### `writeNowPlaying` change
After the atomic file rename (which Caddy continues to serve as fallback), also broadcast:
```go
s.hub.Broadcast("now-playing", data)
s.hub.SetLast(hub.Event{Name: "now-playing", Data: data})
```

Both happen in the same call — file write for the fallback path, broadcast for SSE clients.

### Count broadcast
`hub.Connect` and `hub.Disconnect` already call `hub.Broadcast("listeners", ...)` internally.
No extra wiring needed in the scheduler.

---

## Step 4 — Caddyfile

Add before the catch-all `handle` block:

```caddy
handle /events {
    reverse_proxy localhost:8081 {
        flush_interval -1
        header_up X-Real-IP {remote_host}
    }
}
```

`flush_interval -1` = flush immediately after every write. Without this, Caddy buffers
the response and SSE events are never delivered to the browser.

The existing `/now-playing.json` file-server route stays in place as a fallback
(bots, curl, old cached pages). No conflict — SSE clients never hit it.

---

## Step 5 — `index.html`

### Remove
```js
setInterval(fetchNowPlaying, 6000);
```

### Add: EventSource

```js
let sseRetryDelay = 1000;

function connectSSE() {
  const es = new EventSource('/events');

  es.addEventListener('now-playing', (e) => {
    applyNowPlaying(JSON.parse(e.data));
  });

  es.addEventListener('listeners', (e) => {
    const { count } = JSON.parse(e.data);
    updateListenerCount(count);
  });

  es.onopen = () => { sseRetryDelay = 1000; };

  es.onerror = () => {
    es.close();
    // Exponential backoff, capped at 30s
    setTimeout(connectSSE, Math.min(sseRetryDelay, 30000));
    sseRetryDelay = Math.min(sseRetryDelay * 2, 30000);
  };
}
connectSSE();
```

`applyNowPlaying(d)` = the same update logic currently inside `fetchNowPlaying` — just
extracted into a named function so both the SSE handler and the initial fetch call it.

---

## Step 6 — Listener count overlay (UI)

### Placement
Fixed position, top-right corner of the player. Sits inside the existing `#nav` div
on the right end, after `#show-name`. Inherits `pointer-events: none` from the nav so
it never intercepts clicks on the player.

```html
<!-- inside #nav, after #show-name -->
<span id="listener-count"></span>
```

The nav is already `display: flex; align-items: center; justify-content: space-between`.
The count element floats to the right naturally with `margin-left: auto` or by being
the last flex child.

### Visual design
- Same `JetBrains Mono` font as the LIVE badge and show name — consistent family
- `0.6rem` — matches the other nav labels exactly, never dominates
- `rgba(255,255,255,0.3)` at rest — dim, reads as ambient info not an alert
- No background, no border, no pill shape — pure text, same as `#show-name`
- Format: `4 listening` — just a number and a word, nothing more

### CSS
```css
#listener-count {
  font-family: var(--font-mono);
  font-size: 0.6rem;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: rgba(255,255,255,0.3);
  flex-shrink: 0;
  white-space: nowrap;
}

@keyframes count-bump {
  0%   { color: rgba(255,255,255,0.3); }
  35%  { color: rgba(255,255,255,0.75); }
  100% { color: rgba(255,255,255,0.3); }
}

#listener-count.bump {
  animation: count-bump 400ms ease-out forwards;
}
```

### Animation: increment only
When count goes up, the text briefly brightens to `0.75` opacity and fades back to `0.3`.
No transform, no scale, no movement — just a colour flash. 400ms. Done.

Decrement is silent. Someone leaving is not a moment worth calling attention to.

```js
const listenerCountEl = document.getElementById('listener-count');
let currentCount = 0;

function updateListenerCount(count) {
  const increased = count > currentCount;
  currentCount = count;

  // Hide at 0 or 1 — no one wants to feel alone
  if (count < 2) {
    listenerCountEl.textContent = '';
    return;
  }

  listenerCountEl.textContent = count + ' listening';

  if (increased) {
    // Remove class first to allow re-trigger if bump fires twice quickly
    listenerCountEl.classList.remove('bump');
    void listenerCountEl.offsetWidth; // force reflow
    listenerCountEl.classList.add('bump');
  }
}

listenerCountEl.addEventListener('animationend', () => {
  listenerCountEl.classList.remove('bump');
});
```

### Why `void el.offsetWidth`
If two listeners join within 400ms of each other, the second bump needs to restart
the animation on an element that is already animating. Removing and re-adding the class
alone doesn't do it — the browser sees no state change. Forcing a reflow between the
remove and add causes the browser to fully reset the animation before restarting it.

### Mobile
On narrow screens (`max-width: 600px`) the tagline already hides. The listener count
is short enough (`4 listening` = ~9 chars) to fit on the right side. No special mobile
handling needed.

---

## Edge Cases

### Browser tabs the user backgrounded (iOS)
iOS Safari closes the SSE connection when the tab goes to background. Browser reconnects
when foregrounded. During that window the count drops by 1 then rises again.
**Impact:** cosmetic count fluctuation. No data loss. No fix needed.

### Multiple tabs from same person
Each tab = 1 connection = 1 counted listener. No deduplication by IP or fingerprint.
Intentional — deduplication requires login which is out of scope. Counts are "tabs",
not "people". Acceptable for a radio.

### Deploy / machine restart
All SSE connections close simultaneously. Browser `EventSource` reconnects automatically
with the exponential backoff we added. Listener count drops to 0 then climbs back as
tabs reconnect. The `fetchNowPlaying()` on-connect call ensures now-playing is correct
after reconnect even before the SSE event arrives.

### Hub has no clients (zero listeners)
`hub.Broadcast` iterates an empty map — a no-op. No allocations, no blocked goroutines.
Safe to call at any time.

### Scheduler writes now-playing before any client connects
`hub.SetLast` stores the event. The next client to connect receives it immediately
in their snapshot. No missed updates.

### SSE handler panics
`defer hub.Disconnect(ch)` runs before the panic unwinds. The client channel is removed
and the count is corrected. Go's `net/http` server recovers panics in handlers by default.

### Context cancelled during Shutdown
`srv.Shutdown(shutdownCtx)` with a 5-second timeout. All open SSE handlers receive
`r.Context().Done()` and return. If a handler is stuck (shouldn't be), it is killed at
timeout expiry.

### Caddy not flushing (most common gotcha)
Symptoms: SSE connection established, but no events arrive in browser.
Fix: `flush_interval -1` in Caddy reverse_proxy block + `X-Accel-Buffering: no` header
from Go. Both are in this plan. If this is missed, debugging looks like SSE is broken
when it is actually just buffered.

### now-playing.json still on disk
The Caddy file-server route for `/now-playing.json` stays. It serves as:
- Fallback for the initial `fetchNowPlaying()` page-load call
- Compatibility for any external consumers (bots, curl health checks)
No conflict with SSE. Both paths write/read the same data.

### Two bumps within 400ms (animation collision)
Handled by the `void el.offsetWidth` reflow trick. The second bump fully restarts the
animation rather than being swallowed. Covered above in the animation section.

### count starts at 0 on page load before SSE connects
`currentCount = 0` and element is empty by default. The first `listeners` event from SSE
fires within ~200ms of connect and sets the real count. No flash of wrong state.

---

## What is NOT in scope

- Cross-machine listener count (would need Redis; not needed on single Fly machine)
- Deduplication by user identity (needs login)
- Historical listener count analytics
- Chat / bidirectional messaging over SSE (SSE is server→client only)

---

## Implementation Order

1. `internal/hub/hub.go`
2. `cmd/scheduler/main.go` — HTTP server + `/events` handler
3. `internal/scheduler/scheduler.go` — accept hub, broadcast on song change
4. `Caddyfile` — add `/events` proxy block
5. `cmd/scheduler/static/index.html` — replace poll with EventSource, add count overlay

Each step is independently testable before the next.
