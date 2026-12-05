# Agent Scheduler — AI Song Picker

An AI agent picks the next song to play. It has tools to query play history, the full catalog, its own memory, and can pick from any block — not just the current one — if the vibe fits.

---

## How it works

```
Scheduler calls agent.PickNext(ctx, currentBlock, db)
  │
  ├─ Turn 1: system prompt + "current block is X, pick next song"
  │
  ├─ Agent → recall_notes()          ← read own memory first
  ├─ We execute: last 50 notes from song_notes table
  │
  ├─ Agent → get_history(n=10)       ← see what's been playing
  ├─ We execute: last 10 play_histories → [{title, artist, played_at}, ...]
  │
  ├─ Agent → list_songs(block="")    ← explore catalog (any block)
  ├─ We execute: songs JOIN blocks → [{id, title, artist, block}, ...]
  │
  ├─ Agent → recall_notes(song_id=42) ← optional: dig into a specific song
  │
  ├─ Agent → remember_song(song_id=7, note="...") ← optional: write observation
  │
  ├─ Agent → pick_song(song_id=42, reason="...", gaps="...")  ← ends loop
  └─ We validate the ID in DB → return to scheduler
```

**Max 10 turns.** Any error or exhaustion → silent fallback to `weightedPick`.

Turn budget rough guide:
- 1 recall_notes() call
- 1 get_history() call
- 1–2 list_songs() calls
- 0–2 recall_notes(song_id) calls
- 0–1 remember_song() calls
- 1 pick_song() to end

That's 5–8 turns typically. 10 is the ceiling to prevent runaway cost.

---

## Tools the agent receives

### `recall_notes(song_id? int)`
Reads the agent's own memory from the `song_notes` DB table.
- No `song_id` → returns last 50 notes across all songs (most recent first)
- With `song_id` → returns all notes for that specific song

```json
[
  { "song": "Venmathi", "artist": "Harris Jayaraj", "note": "Tagged morning but has a melancholic undercurrent — try it at night", "written_at": "21:34" },
  { "song": "Munbe Vaa", "artist": "A.R. Rahman", "note": "Hidden gem, rarely played, emotionally strong. Works in evening and night.", "written_at": "20:11" }
]
```

### `get_history(n int)`
Returns the last N songs played, most recent first.
```json
[
  { "title": "Venmathi", "artist": "Harris Jayaraj", "played_at": "21:34" },
  ...
]
```

### `list_songs(block string)`
Songs in the catalog. Pass a block name to filter or empty string for everything.
```json
[
  { "id": 42, "title": "Munbe Vaa", "artist": "A.R. Rahman", "block": "evening" },
  ...
]
```

### `remember_song(song_id int, note string)`
Writes a free-text observation about a song to the `song_notes` table. Persists across sessions — the agent reads these back via `recall_notes()` in future picks.

Good notes to write:
- *"Tagged morning but sounds great for night — slow bridge, melancholic"*
- *"Hidden gem. Hasn't played in weeks. Would surprise a listener."*
- *"Clashes badly after any Harris Jayaraj song — too similar in texture"*
- *"Avoid during flow — too distracting, strong lyrics demand attention"*

### `pick_song(song_id int, reason string, gaps string)`
Finalises the pick. Ends the loop. ID is validated in DB before use.

- `reason` — why this song fits right now
- `gaps` — what's missing from the catalog that would have been a better fit

On every pick, one line is appended to `logs/agent_picks.jsonl`:
```json
{"ts":"21:34","block":"night","song":"Venmathi","artist":"Harris Jayaraj","reason":"Slow tempo fits night wind-down, different artist from last","gaps":"Missing more instrumental tracks for late night"}
```

---

## Agent memory design

Notes live in the `song_notes` SQLite table:

```
song_notes
  id          INTEGER PRIMARY KEY
  song_id     INTEGER  (indexed)
  note        TEXT     (free text — anything the agent wants to say)
  created_at  DATETIME (indexed — most recent first)
```

No `block_context` column. If block context matters, the agent writes it into the note text itself:
> *"Noticed during morning — works better at night"*

This avoids the problem of querying by block and missing cross-block observations.

**Why SQLite over a file:**
- `recall_notes(song_id=42)` → one indexed lookup, instant regardless of table size
- `recall_notes()` → `ORDER BY created_at DESC LIMIT 50`, always fast
- No append race conditions, survives crashes cleanly

---

## Picking philosophy (what the agent should do, any block)

**Scan for monotony first.** Look at the last 5–6 songs in history. Same artist twice? Same energy level three in a row? Same era? Break the pattern — don't just default to what fits, pick what surprises without jarring.

**Use memory before listing songs.** `recall_notes()` first — if the agent previously noted a song as a hidden gem or flagged one as overplayed, that should shape what it reaches for before it even sees the full catalog.

**Night is for discovery.** Listeners are settled, present, and paying attention. Night is the best block to surface a song that hasn't played in weeks, one the agent has previously flagged as underplayed. Daytime listeners are busy — familiar reduces friction. Night listeners are ready for something new.

**Cross-block is a feature, not a cheat.** A morning song with a slow bridge can be perfect for night. An evening song can anchor a heavy flow afternoon. The block tag says where a song *usually* fits — the agent decides where it fits *right now*.

**Write memory after picking.** If the agent noticed anything — a song that felt wrong for this block, a track that could be a hidden gem, two songs that clashed in sequence — write it with `remember_song()`. The notes compound over time into genuine taste.

---

## Files

### `internal/scheduler/agent.go` ✅
### `internal/scheduler/scheduler.go` ✅
### `internal/db/models.go` — `SongNote` model added ✅
### `internal/db/db.go` — `SongNote` in AutoMigrate ✅

**Remaining:**
- [ ] Remove `BlockContext` from `SongNote` model (drop the column, it's noise)
- [ ] Add `remember_song` and `recall_notes` to `agentTools`
- [ ] Wire both in `execTool`
- [ ] Add `writeNote()` / `readNotes()` DB helpers
- [ ] Update system prompt (memory instructions + monotony-breaking + night discovery)
- [ ] Bump max turns from 6 → 10 in `PickNext`

---

## Configuration — 3 env vars

| Env var | Description |
|---------|-------------|
| `AI_API_KEY` | Required. API key for the provider. |
| `AI_BASE_URL` | Base URL of any OpenAI-compatible endpoint. e.g. `https://generativelanguage.googleapis.com/v1beta/openai` for Gemini. |
| `AI_MODEL` | Model name. e.g. `gemini-2.5-flash`. |

If `AI_API_KEY` is not set, the agent is disabled — scheduler falls back to weighted random, no errors.

---

## Safety

| Risk | Mitigation |
|------|-----------|
| API hangs | `context.WithTimeout(15s)` + `http.Client.Timeout=20s` |
| Infinite tool loop | Hard cap: **10 turns** |
| Unknown song_id returned | `db.First` check → fallback to `weightedPick` |
| `AI_API_KEY` absent | `agent` is nil, skipped entirely, zero overhead |
| Any error | `slog.Warn` + fall through to existing `weightedPick` |
| Memory write fails | Log warning, pick still succeeds |
