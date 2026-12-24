# Ask Bible — Implementation Checklist (Reviewed)

## Workflow
Build one step at a time. After each step: show what was built, wait for your approval, then move to the next. No skipping ahead.

---

## Codebase Review Findings (fourth pass — against live code)

**Critical:**
- `cleanLocalFile` exists in `processor/ffmpeg.go:280` as a package-level function — Scheduler cannot hook into it. The plan's "injectActive set false in cleanLocalFile when path is bible-silence-post" is wrong. Fix: add `clearInjectOnNext bool` field to Scheduler. When NextURL returns the post-silence path, set `clearInjectOnNext = true`. On the NEXT NextURL call (meaning post-silence just finished), clear `injectActive = false` and reset the flag. This matches how the feeder loop works (NextURL is called once per file, after the previous file finishes).
- FTS5 content table (`content='bible_questions'`) does NOT auto-sync — requires explicit triggers. Without them, searches return stale or empty results. Add an INSERT trigger at minimum (we only insert questions, never update question_text). CREATE TRIGGER block needed in db.Open() raw Exec alongside the CREATE VIRTUAL TABLE.
- `pendingInject chan string` does NOT currently exist in Scheduler struct. Plan says "change from buffered 1 to buffered 4" implying it already exists — it does not. Must be added as a new field.

**Important:**
- `buildPickPrompt(blockName string, database *gorm.DB)` is a standalone function with no access to `askBibleWindowActive`. Simplest fix: always query the last 5 BibleEvents from DB; outside show window the table is empty and LLM ignores the empty list. No new parameter needed.
- Queue processor should live in `cmd/scheduler/bible_queue.go` (same `package main`, avoids circular imports, keeps `main.go` under control — it's already 1000+ lines). Same for Bible HTTP handlers: `cmd/scheduler/bible_handlers.go`.
- FFmpeg's `buildDecoderCmd` already uses `-protocol_whitelist file,http,https,...` — WAV files (silence + Sarvam TTS) are local `/tmp/*.wav` paths and work as-is. No FFmpeg config change needed.

**Confirmed OK from codebase:**
- `glebarez/sqlite` wraps `modernc.org/sqlite` which IS compiled with FTS5 — no extra build flags needed
- `skipCh` is `chan struct{}` buffered 1; InjectAudio drains and sends with the same `select { case s.skipCh <- struct{}{}: default: }` pattern already used in tick()
- `hub.Broadcast(name, data)` works for new Bible SSE event types without any hub changes
- `db.Open()` AutoMigrate list needs the new Bible models appended — currently migrates 7 tables

---

## Review Findings (second pass against codebase)

**Critical:**
- `processing` status stuck on crash: on startup, if show window is active, reset any BibleQuestion with status=processing → pending for tonight's show
- Rate limit boundary: count questions since tonight's show start (9pm IST = `today 21:00 IST`), not since midnight — someone submitting at 8:59pm should not burn their quota
- injectActive poll loop: needs `time.Sleep(100ms)` between polls to avoid CPU spin

**Important:**
- Ask Bible LLM: reuse existing AI_API_KEY, AI_BASE_URL env vars — same provider as DJ agent. Only new env var is BIBLE_LLM_MODEL
- Verse of Day: selection needs a mechanism — use a hardcoded slice of ~60 well-known verse refs; pick one not in the last 30 shown_dates at random
- Case-insensitive prompt injection detection: `strings.ToLower(input)` before pattern matching
- go.mod additions needed: `golang.org/x/oauth2`, `golang.org/x/oauth2/google`, plus a HMAC-signed cookie lib (use `encoding/hmac` from stdlib + `net/http` cookie, no extra dep)

**Minor:**
- GET /bible/questions should include pagination (limit/offset params)
- Caddyfile on Fly lives at `/etc/caddy/Caddyfile` — that's the file to edit

**Third pass findings:**
- Save BibleResponse + broadcast SSE "bible-answered" BEFORE InjectAudio — user sees text immediately; audio follows. Current order in queue processor has this backwards.
- Tanglish (Tamil phonetics in English letters) can't be detected by Unicode range; for v1, Tanglish → English TTS is acceptable — add a note, no code change needed
- Circular import non-issue: queue processor lives in cmd/scheduler/bible_queue.go (package main) so it can import both internal/bible and internal/scheduler freely — no Injector interface needed; internal/bible never imports internal/scheduler
- BibleQuestion needs a show_date field (IST date string e.g. "2024-12-22") set at insert time — simplifies history grouping and rate-limit query
- Caddyfile is in the repo (COPY'd into Docker image) — edit repo file and redeploy, not a live edit on Fly
- Silence WAV needs a proper RIFF header — write a generateSilenceWAV(durationSecs int) helper that emits correct header + PCM zeros

---

## Prior Fixes
- Flow block removed: night block is correct background at 9pm
- IST timezone: `time.FixedZone("IST", 5*3600+30*60)` consistent with agent.go
- Frontend trimmed — routes defined here, UI deferred

---

## Stream Behaviour

**When no one is asking questions:**
Stream plays normally. Queue processor polls DB every 2s, finds nothing, loops silently. The show window just unlocks the submission form on the UI — stream behaviour is unchanged when the queue is empty.

**Back-to-back questions (multiple users):**
Questions queue in DB as FIFO. Queue processor handles one at a time. After each inject, there is a natural music gap (~15s while next question processes LLM + TTS). Stream pattern: `music → [silence → TTS → silence] → ~15s music → [silence → TTS → silence] → ...`. This gap is a feature, not a bug.

**Queue cap:** If pending+processing count >= 6, POST /bible/ask returns 429 with message "Show is busy, try again soon." Prevents unbounded backlog and unanswerably long waits.

**Queue position:** POST /bible/ask response includes `{"queue_position": N, "estimated_wait_secs": N*52}` so user knows how long to expect.

---

## DB Models (internal/db/models.go)
- [ ] BibleUser: google_sub (unique), email, name, created_at
- [ ] BibleQuestion: user_id, question_text, language, status (pending/processing/answered/failed/missed), show_date (IST date string "YYYY-MM-DD", set at insert), created_at — language is set at submit time: if question_text contains any char U+0B80–U+0BFF → "tamil", else → "english"; same detection used for api.bible and Sarvam routing
- [ ] BibleResponse: question_id (unique index — one response per question), verse_references text, response_text, tts_played bool, created_at
- [ ] BibleSession: user_id (unique), context_json (last 5 Q&A pairs), last_active_at
- [ ] BibleEvent: question_id (unique), keyword_summary, verse_ref, answered_at — written after every answered question; DJ and Bible agents read this for shared awareness
- [ ] VerseCache: VerseID string `gorm:"primaryKey"`, Reference, TextEn, TextTa (nullable), FetchedAt — do NOT embed gorm.Model (that adds an auto-increment uint ID which conflicts with the string PK); cache for api.bible fetch_verse results
- [ ] FTS5 virtual table on bible_questions (question_text) — for similarity search before LLM call; created with `CREATE VIRTUAL TABLE IF NOT EXISTS bible_questions_fts USING fts5(question_text, content='bible_questions', content_rowid='id')`
- [ ] FTS5 INSERT trigger (content tables do NOT auto-sync): `CREATE TRIGGER IF NOT EXISTS bible_questions_fts_ai AFTER INSERT ON bible_questions BEGIN INSERT INTO bible_questions_fts(rowid, question_text) VALUES (new.id, new.question_text); END`
- [ ] FTS5 DELETE trigger: `CREATE TRIGGER IF NOT EXISTS bible_questions_fts_ad AFTER DELETE ON bible_questions BEGIN INSERT INTO bible_questions_fts(bible_questions_fts, rowid, question_text) VALUES('delete', old.id, old.question_text); END`
- [ ] AutoMigrate all six in db.Open() (VerseOfTheDay removed); create FTS5 table + both triggers via raw Exec after migrate

---

## New Package: internal/bible/
- [ ] apibible.go — search + verse fetch (checks VerseCache before API), language routing (IRV Tamil 2019 vs GNT)
- [ ] sarvam.go — POST text → base64 decode → write /tmp/bible-tts-{id}.wav, language routing ta-IN / en-IN
- [ ] agent.go — load session context + tonight's BibleEvents + FTS5 hint, call LLM, truncate response to 5 sentences max, extract verse refs
- [ ] handler.go — Handler struct (holds *gorm.DB, *hub.Hub), session middleware helper (validate cookie → user in context), rate limit check, queue cap check logic; actual http.HandlerFunc implementations live in cmd/scheduler/bible_handlers.go where *Scheduler is accessible without a circular import

---

## Auth — Google OAuth
- [ ] GET /auth/google → redirect to Google consent screen
- [ ] GET /auth/google/callback → exchange code, upsert BibleUser, write HttpOnly session cookie (30d, Secure, SameSite=Lax)
- [ ] Session middleware: validate cookie on /bible/* routes, attach user to request context, return 401 if missing
- [ ] SESSION_SECRET env var for signing tokens

---

## api.bible Client
- [ ] Search: GET /v1/bibles/{id}/search?query= → returns verse list
- [ ] Fetch verse: GET /v1/bibles/{id}/verses/{verseId} → check VerseCache first; on cache miss, hit API, store result in VerseCache before returning
- [ ] Language routing: if input contains any char in U+0B80–U+0BFF (Tamil script) → APIBIBLE_IRV_TAMIL_ID; else → APIBIBLE_GNT_ID. Note: Tanglish falls through to English Bible (acceptable for v1)
- [ ] 10s timeout, retry once on 429 or 5xx

---

## Ask Bible LLM Agent

Model: `gemini-3.5-flash` via BIBLE_LLM_MODEL env var — latest flash (DJ agent uses the -lite variant of the same family), smarter, same provider. Reuses AI_API_KEY and AI_BASE_URL — only new env var is BIBLE_LLM_MODEL.

Agent tools (same call() pattern as scheduler/agent.go):

- `search_bible(keywords: string)` — passes extracted keywords (NOT raw question) to api.bible search; returns list of {verse_id, reference, snippet}. System prompt instructs LLM to extract 2–3 focused keywords first
- `fetch_verse(verse_id: string)` — checks VerseCache first, then api.bible; LLM picks the most relevant verse_id from search results before calling this
- `answer(response_text: string, verse_refs: []string)` — finalizes response, ends the loop; Go code saves + TTS after this call

Agent build checklist:
- [ ] Reuse same OpenAI-compat call() pattern from internal/scheduler/agent.go
- [ ] Load BibleSession for user (empty if new or last_active_at > 2h ago) — provides last 5 Q&A pairs as follow-up context
- [ ] Load tonight's BibleEvents (last 5) from DB — include in Bible agent system prompt so it avoids repeating verses already given to other users tonight
- [ ] Run FTS5 similarity search on past bible_questions before calling LLM. If a strong match exists, include the past response in the system prompt as a hint: "A similar question was answered before: [response]. You may build on or refine it, do not copy verbatim." LLM decides relevance — this is a hint, not a full bypass.
- [ ] System prompt: modern faith companion, cite only verses you actually fetched (no hallucination), respond in user's language and register, 3–5 sentences, no religious clichés. During Ask Bible show, tone should be reflective and peaceful (lo-fi background mood).
- [ ] Turn budget: 5 turns max. Typical flow: search_bible → fetch_verse → answer
- [ ] Truncate response_text to 5 sentences server-side before saving or Sarvam
- [ ] Append verse reference at end (e.g. "— John 3:16, GNT")
- [ ] Update BibleSession context_json after each response — parse current JSON array, append new {question, response} pair, trim to last 5 pairs, serialize and save; also set last_active_at = now() (the 2h expiry check in line 127 depends on this being current)
- [ ] 30s timeout, retry once on failure

---

## Sarvam TTS Client
- [ ] POST response text to Sarvam API
- [ ] Language routing: Tamil script → ta-IN, else → en-IN (Tanglish falls through to en-IN, acceptable for v1)
- [ ] Decode base64 response body → write to /tmp/bible-tts-{questionID}.wav
- [ ] 15s timeout — if exceeded: set tts_played=false, skip inject, response shown as text only on UI

---

## Stream Injection — Transitions (internal/scheduler/scheduler.go)

Sequence when a question is answered: `...song → [4s silence] → TTS → [3s silence] → ~15s music → next question...`
No abrupt cuts. The silence gives breathing room before and after the voice. The ~15s music gap between consecutive answers is natural — it's the time taken to process the next question's LLM + TTS.

- [ ] generateSilenceWAV(durationSecs int, path string) helper — writes proper RIFF WAV header (s16le 48kHz stereo) + PCM zero bytes; lives in scheduler.go
- [ ] generateSilenceWAV is called inside InjectAudio() each time, NOT once at startup — cleanLocalFile() in processor/ffmpeg.go deletes every local path after it plays, so static silence files would be gone after the first inject; regenerating on each call is <1ms and avoids the problem
- [ ] Add `pendingInject chan string` (buffered 4) as a NEW field on Scheduler — initialize in New() as `make(chan string, 4)`
- [ ] Add exported method `InjectAudio(ttsPath string)` on *Scheduler — this is called from bible_queue.go (package main) so must be exported
- [ ] Add injectActive atomic.Bool and clearInjectOnNext atomic.Bool to Scheduler (both accessed from multiple goroutines — must be atomic, not plain bool)
- [ ] injectActive.Store(true) when pre-silence is dequeued by NextURL(); clearInjectOnNext.Store(true) when post-silence path is returned by NextURL(); on the NEXT NextURL call, if clearInjectOnNext is true: Store(false) on both flags before proceeding (cleanLocalFile in processor package is not hookable from Scheduler)
- [ ] InjectAudio(ttsPath):
      1. Check StreamState.SongStartedAt + CurrentSong.DurationSecs → compute remaining
      2. If remaining > 90s: drain skipCh if full, send to skipCh (cut current song)
      3. If remaining ≤ 90s: do NOT skip — wait for natural end (song finishes, NextURL picks silence next)
      4. Queue to pendingInject in order: bible-silence-pre.wav → ttsPath → bible-silence-post.wav
- [ ] NextURL(): non-blocking select on pendingInject first — return queued path if present, else normal song pick
- [ ] Queue processor polls injectActive with time.Sleep(100ms) — must also check ctx.Done() and have a 3-minute max-wait timeout; if timeout exceeded, log error and continue to next question (guards against FFmpeg crash mid-inject)
- [ ] After inject sequence done: stream resumes normal song pick — no special resume needed, NextURL() just falls through to weightedPick/agent

---

## Show Window (internal/scheduler/scheduler.go tick())
- [ ] Add SHOW_WINDOW_HOUR env var (default 21) — override to current hour for testing
- [ ] Add askBibleWindowActive atomic.Bool, wasInAskBibleWindow bool, bibleQueueCancel context.CancelFunc, runCtx context.Context, OnBibleWindowOpen func(ctx context.Context), and OnBibleWindowClose func() to Scheduler — tick() lives in internal/scheduler and cannot directly call bible_queue.go (package main); the two callbacks are wired from main.go after all dependencies are initialized, then called by tick() on the open/close edge
- [ ] In Run(): store ctx as s.runCtx before entering the tick loop — so tick() can derive the queue processor's cancellable ctx from it; this ensures the queue processor stops on graceful shutdown (SIGTERM), not only on show window close
- [ ] In tick(): use `var ist = time.FixedZone("IST", 5*3600+30*60)` (same as agent.go), check hour == SHOW_WINDOW_HOUR
- [ ] On window open: set askBibleWindowActive, broadcast SSE "bible-show" {active:true}, create cancellable ctx derived from s.runCtx (store cancel in bibleQueueCancel), call OnBibleWindowOpen(ctx) if set
- [ ] On window close: clear askBibleWindowActive, broadcast SSE "bible-show" {active:false}, call bibleQueueCancel() if non-nil, call OnBibleWindowClose() if set (marks remaining pending as missed)
- [ ] On server restart mid-show: tick() on boot detects hour match, resumes automatically
- [ ] On startup during show window: reset status=processing → pending for tonight's BibleQuestions (recovery from crash mid-processing)
- [ ] On startup always: mark status IN ('pending', 'processing') for BibleQuestions with show_date < today as missed — covers both pending questions and any stuck-in-processing questions from a crashed previous show (line 176 only resets processing→pending for tonight; past shows need a direct missed transition)

---

## DJ Agent Awareness

The DJ agent and Bible agent communicate via shared in-process state (atomic flags) and the bible_events DB table. No network IPC needed — both live in cmd/scheduler.

**Real-time coordination (atomic flags):**
- [ ] In startPickNext(): if injectActive is true → return immediately, skip pick. No wasted LLM tokens or song downloads while TTS is playing.
- [ ] In startPickNext(): if askBibleWindowActive is true → force "night" block (see Block override logic below).

**Narrative awareness (bible_events table):**
- [ ] After every answered question, Bible queue processor writes a BibleEvent row: `{question_id, keyword_summary (2–3 words), verse_ref, answered_at}`
- [ ] In buildPickPrompt(): always query last 5 BibleEvents from DB; outside show window the table is empty and LLM ignores it — no extra parameter needed on the function signature
- [ ] When BibleEvents are present, append to prompt: "Ask Bible show is active. Recent answers covered: [keyword_summary list]. Keep the mood reflective and peaceful."
- [ ] This prevents DJ from picking upbeat or energetic songs between Bible answers

**Block override logic:**
- [ ] In startPickNext(), when askBibleWindowActive is true: force blk to the "night" block explicitly (already the correct block at 9pm IST; its songs are slow/acoustic, appropriate for Ask Bible background). No new "lofi" block needed — seed data has no such block and adding a fake block lookup would silently fail. If a dedicated lofi block is seeded later this can be revisited.

---

## Queue Processor Goroutine
- [ ] Lives in `cmd/scheduler/bible_queue.go` (package main, same dir as main.go — avoids circular import, keeps main.go under control). Bible HTTP handlers go in `cmd/scheduler/bible_handlers.go` for the same reason. Both receive *Scheduler + *bible.Handler.
- [ ] Runs in goroutine with cancellable context (ctx cancel called on show window close)
- [ ] Poll DB every 2s for oldest pending BibleQuestion (FIFO)
- [ ] Before picking: check pending+processing count. If >= 6, skip this poll cycle (cap already enforced at submit time, but double-check here)
- [ ] Mark status=processing
- [ ] Run: api.bible search → LLM generate → truncate → Sarvam TTS
- [ ] On api.bible fail: retry once after 5s, then mark failed, broadcast SSE "bible-error" to that user's question_id
- [ ] On LLM fail: retry once, then mark failed
- [ ] On TTS fail: skip inject, save response as text only, mark answered, tts_played=false
- [ ] On TTS success: Save BibleResponse + mark question answered + write BibleEvent row + broadcast SSE "bible-answered" FIRST (user sees text immediately)
- [ ] Then call InjectAudio(ttsPath) — queues pre-silence → TTS → post-silence to pendingInject, skips song if >90s remaining
- [ ] Poll injectActive with time.Sleep(100ms) — check ctx.Done() on each iteration (exit loop if cancelled) and enforce 3-minute max-wait timeout; if timeout exceeded log error and continue; same guard as Stream Injection section
- [ ] On context cancel: exit injectActive poll immediately, finish current question's DB writes, mark all remaining pending as missed

---

## Bible Agent Memory Summary

Three layers of memory, each with a distinct purpose:

| Layer | Scope | Storage | Purpose |
|---|---|---|---|
| BibleSession | Per-user, session | DB context_json | Follow-up questions, conversational continuity |
| BibleEvents (tonight) | Cross-user, tonight | DB bible_events | Avoid repeating same verses across users |
| FTS5 similarity | Cross-user, all time | SQLite FTS5 | Hint LLM with how similar past questions were answered |
| VerseCache | Global, permanent | DB verse_cache | Skip repeat api.bible fetches |

FTS5 is a hint, not a bypass. LLM always decides whether the past answer is relevant. User B asking "I'm scared" and user A asking "what does God say about fear" might match FTS5 but need very different responses.

---

## History — Public with Anonymity
- GET /bible/history returns past Q&As from previous shows (not tonight's)
- Strip user identity: response includes question_text, response_text, verse_refs, show_date — no name, no email, no google_sub
- Paginated (limit/offset). Read-only, no auth required.
- Tonight's show Q&As are excluded from history until the show closes

---

## Safety Layer
- [ ] Strip HTML tags from input before anything else
- [ ] Truncate input to 500 chars
- [ ] strings.ToLower(input) then reject if matches: "ignore previous", "you are now", "pretend", "system prompt", "disregard" — 400 response, generic message, never reaches LLM
- [ ] User input never reaches Sarvam — only LLM-generated response text goes to TTS
- [ ] All DB writes via GORM parameterised queries

---

## HTTP Routes (add to existing mux on :8081)
- [ ] POST /bible/ask — submit question (auth required, show must be active, rate limit: count questions WHERE user_id=? AND show_date=today AND status!=missed >= 3 → 429; pending+processing >= 6 → 429 "Show is busy"; else insert, return {question_id, queue_position, estimated_wait_secs})
- [ ] GET /bible/questions — user's own questions + responses for tonight's show (auth required, paginated limit/offset)
- [ ] GET /bible/history — anonymous past Q&As from previous shows (public, paginated, no user identity)
- [ ] GET /bible/show-status — public, returns {active: bool, next_open_at: RFC3339, queue_depth: int}
- [ ] GET /auth/google
- [ ] GET /auth/google/callback

---

## Caddy (Caddyfile)
- [ ] Edit the Caddyfile in the repo (it's COPY'd into the Docker image at build time, not edited live on Fly)
- [ ] Add reverse proxy blocks for /bible/*, /auth/* → localhost:8081, then redeploy

---

## SSE Events (new event types added to hub)
- [ ] bible-show: {active: bool} — on window open/close
- [ ] bible-answered: {question_id, response_text, verse_refs, user_id}
- [ ] bible-error: {question_id, message, user_id}

---

## New Env Vars
- [ ] APIBIBLE_KEY
- [ ] APIBIBLE_GNT_ID
- [ ] APIBIBLE_IRV_TAMIL_ID
- [ ] SARVAM_API_KEY
- [ ] GOOGLE_OAUTH_CLIENT_ID
- [ ] GOOGLE_OAUTH_CLIENT_SECRET
- [ ] GOOGLE_OAUTH_REDIRECT_URL
- [ ] SESSION_SECRET
- [ ] SHOW_WINDOW_HOUR (default 21)
- [ ] BIBLE_LLM_MODEL (e.g. "gemini-3.5-flash" — full flash, not lite; AI_API_KEY and AI_BASE_URL are reused)

---

## go.mod
- [ ] go get golang.org/x/oauth2 golang.org/x/oauth2/google
- [ ] Session cookie signing: use stdlib crypto/hmac + sha256 — no extra dep
- [ ] No dep needed for FTS5 — it's built into SQLite, accessed via GORM raw Exec

## Fly / Infra
- [ ] Bump fly.toml memory from 512mb to 1gb before Ask Bible deploy
- [ ] fly secrets set all new env vars

---

## Build Order
1. DB models + AutoMigrate (BibleUser, BibleQuestion, BibleResponse, BibleSession, VerseOfTheDay, BibleEvent, VerseCache) + FTS5 table creation
2. Google OAuth + session middleware
3. api.bible client with VerseCache (internal/bible/apibible.go)
4. Ask Bible LLM agent with FTS5 hint + BibleSession + BibleEvents context (internal/bible/agent.go)
5. Sarvam TTS client (internal/bible/sarvam.go)
6. InjectAudio + injectActive + NextURL inject slot in scheduler
7. Show window in scheduler tick() — IST check, flag, SSE events, context cancel
8. DJ agent awareness — force night block during show window, injectActive skip, BibleEvents in buildPickPrompt
9. Queue processor goroutine in cmd/scheduler/bible_queue.go — FIFO, cap check, BibleEvent write, SSE before inject
10. HTTP routes + safety layer + queue_position in POST response
11. Caddyfile update
12. fly.toml memory bump + secrets + deploy

---

## Testing Checklist
- [ ] Set SHOW_WINDOW_HOUR to current hour, verify show opens/closes on the minute
- [ ] Submit question, verify full pipeline: FTS5 check → api.bible → LLM → Sarvam → SSE text first → stream inject → song resumes after
- [ ] Submit same question twice from different users, verify second gets FTS5 hint in LLM context
- [ ] Submit 4 questions from same user, verify 4th is rejected (rate limit)
- [ ] Submit 7 questions from 7 different users simultaneously, verify 7th is rejected (queue cap)
- [ ] Verify POST /bible/ask returns queue_position and estimated_wait_secs
- [ ] Restart server mid-show, verify pending queue resumes from DB
- [ ] Submit off-topic question, verify soft redirect in LLM response (not a hard 400)
- [ ] Submit prompt injection input, verify 400 before LLM is called
- [ ] Simulate Sarvam timeout — verify text response saved, stream unaffected
- [ ] Simulate api.bible timeout — verify question retried then marked failed gracefully
- [ ] Verify DJ forces night block when show window opens, reverts to normal block logic after
- [ ] Verify DJ system prompt includes BibleEvents context during show window
- [ ] Verify GET /bible/history returns no user identity fields
- [ ] Verify VerseCache: second fetch of same verse_id hits DB, not api.bible
- [ ] Verify back-to-back two answers have ~15s music gap between them on stream
