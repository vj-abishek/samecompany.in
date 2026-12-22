# Ask Bible — Implementation Checklist (Reviewed)

## Workflow
Build one step at a time. After each step: show what was built, wait for your approval, then move to the next. No skipping ahead.

---

## Review Findings (second pass against codebase)

**Critical:**
- `processing` status stuck on crash: on startup, if show window is active, reset any BibleQuestion with status=processing → pending for tonight's show
- Rate limit boundary: count questions since tonight's show start (9pm IST = `today 21:00 IST`), not since midnight — someone submitting at 8:59pm should not burn their quota
- injectActive poll loop: needs `time.Sleep(100ms)` between polls to avoid CPU spin

**Important:**
- Ask Bible LLM: reuse existing AI_API_KEY, AI_BASE_URL, AI_MODEL env vars — same provider as DJ agent, no extra env vars needed
- Verse of Day: selection needs a mechanism — use a hardcoded slice of ~60 well-known verse refs; pick one not in the last 30 shown_dates at random
- Case-insensitive prompt injection detection: `strings.ToLower(input)` before pattern matching
- go.mod additions needed: `golang.org/x/oauth2`, `golang.org/x/oauth2/google`, plus a HMAC-signed cookie lib (use `encoding/hmac` from stdlib + `net/http` cookie, no extra dep)

**Minor:**
- GET /bible/questions should include pagination (limit/offset params)
- Caddyfile on Fly lives at `/etc/caddy/Caddyfile` — that's the file to edit

**Third pass findings:**
- Save BibleResponse + broadcast SSE "bible-answered" BEFORE InjectAudio — user sees text immediately; audio follows. Current order in queue processor has this backwards.
- Tanglish (Tamil phonetics in English letters) can't be detected by Unicode range; for v1, Tanglish → English TTS is acceptable — add a note, no code change needed
- Circular import risk: internal/bible calling scheduler.InjectAudio() while scheduler starts the queue processor would cycle; fix: start queue processor from cmd/scheduler/main.go, pass a small Injector interface
- BibleQuestion needs a show_date field (IST date string e.g. "2024-12-22") set at insert time — simplifies history grouping and rate-limit query
- Caddyfile is in the repo (COPY'd into Docker image) — edit repo file and redeploy, not a live edit on Fly
- Silence WAV needs a proper RIFF header — write a generateSilenceWAV(durationSecs int) helper that emits correct header + PCM zeros

---

## Prior Fixes
- Flow block removed: night block is correct background at 9pm
- IST timezone: `time.FixedZone("IST", 5*3600+30*60)` consistent with agent.go
- Frontend trimmed — routes defined here, UI deferred

---

## DB Models (internal/db/models.go)
- [ ] BibleUser: google_sub (unique), email, name, created_at
- [ ] BibleQuestion: user_id, question_text, language, status (pending/processing/answered/failed/missed), show_date (IST date string "YYYY-MM-DD", set at insert), created_at
- [ ] BibleResponse: question_id, verse_references text, response_text, tts_played bool, created_at
- [ ] BibleSession: user_id (unique), context_json (last 5 Q&A pairs), last_active_at
- [ ] VerseOfTheDay: verse_ref, verse_text_en, verse_text_ta (nullable), shown_date (unique index)
- [ ] AutoMigrate all five in db.Open()

---

## New Package: internal/bible/
- [ ] apibible.go — search + verse fetch, language routing (IRV Tamil 2019 vs GNT)
- [ ] sarvam.go — POST text → base64 decode → write /tmp/bible-tts-{id}.wav, language routing ta-IN / en-IN
- [ ] agent.go — load session context, call LLM via same OpenAI-compat pattern as scheduler/agent.go, truncate response to 5 sentences max, extract verse refs
- [ ] handler.go — HTTP handlers, session middleware, rate limit check

---

## Auth — Google OAuth
- [ ] GET /auth/google → redirect to Google consent screen
- [ ] GET /auth/google/callback → exchange code, upsert BibleUser, write HttpOnly session cookie (30d, Secure, SameSite=Lax)
- [ ] Session middleware: validate cookie on /bible/* routes, attach user to request context, return 401 if missing
- [ ] SESSION_SECRET env var for signing tokens

---

## api.bible Client
- [ ] Search: GET /v1/bibles/{id}/search?query= → returns verse list
- [ ] Fetch verse: GET /v1/bibles/{id}/verses/{verseId} → full text
- [ ] Language routing: if input contains any char in U+0B80–U+0BFF (Tamil script) → APIBIBLE_IRV_TAMIL_ID; else → APIBIBLE_GNT_ID. Note: Tanglish (Tamil phonetics in English letters) can't be auto-detected — falls through to English Bible, which is acceptable for v1
- [ ] 10s timeout, retry once on 429 or 5xx

---

## Ask Bible LLM Agent

Model: `gemini-3.5-flash` via BIBLE_LLM_MODEL env var — latest flash (DJ agent uses the -lite variant of the same family), smarter, same provider. Reuses AI_API_KEY and AI_BASE_URL — only new env var is BIBLE_LLM_MODEL.

Agent tools (same call() pattern as scheduler/agent.go):

- `search_bible(keywords: string)` — passes extracted keywords (NOT raw question) to api.bible search; returns list of {verse_id, reference, snippet}. System prompt instructs LLM to extract 2–3 focused keywords first (e.g. "fear anxiety trust" not "i am scared what does god say")
- `fetch_verse(verse_id: string)` — fetches full verse text from api.bible; LLM picks the most relevant verse_id from search results before calling this
- `answer(response_text: string, verse_refs: []string)` — finalizes response, ends the loop (like pick_song); Go code then saves + TTS after this call

Agent build checklist:
- [ ] Reuse same OpenAI-compat call() pattern from internal/scheduler/agent.go
- [ ] Load BibleSession for user (empty if new or last_active_at > 2h ago)
- [ ] System prompt: modern faith companion, extract keywords for search, cite only verses you actually fetched (no hallucination), respond in user's language and register, 3–5 sentences, no religious clichés
- [ ] Turn budget: 5 turns max. Typical flow: search_bible → fetch_verse → answer
- [ ] Truncate response_text to 5 sentences server-side before saving or Sarvam
- [ ] Append verse reference at end (e.g. "— John 3:16, GNT")
- [ ] Update BibleSession context_json after each response
- [ ] 30s timeout, retry once on failure

---

## Sarvam TTS Client
- [ ] POST response text to Sarvam API
- [ ] Language routing: Tamil/Tanglish → ta-IN, English → en-IN
- [ ] Decode base64 response body → write to /tmp/bible-tts-{questionID}.wav
- [ ] 15s timeout — if exceeded: set tts_played=false, skip inject, response shown as text only on UI

---

## Stream Injection — Transitions (internal/scheduler/scheduler.go)

Sequence when a question is answered: `...song → [4s silence] → TTS → [3s silence] → ...next song`
No abrupt cuts. The silence gives breathing room before and after the voice.

- [ ] On startup: call generateSilenceWAV(seconds, path) helper — writes proper RIFF WAV header (s16le 48kHz stereo) + PCM zero bytes:
      `/tmp/bible-silence-pre.wav` (4 seconds), `/tmp/bible-silence-post.wav` (3 seconds)
- [ ] Change pendingInject from `chan string (buffered 1)` to `chan string (buffered 4)` — holds the 3-part sequence plus any next-song pre-fetch
- [ ] Add injectActive atomic.Bool — set true when first silence is queued, false when post-silence finishes playing (cleanLocalFile detects "bible-silence-post" prefix)
- [ ] InjectAudio(ttsPath):
      1. Check StreamState.SongStartedAt + CurrentSong.DurationSecs → compute remaining
      2. If remaining > 90s: drain skipCh if full, send to skipCh (cut current song)
      3. If remaining ≤ 90s: do NOT skip — wait for natural end (song finishes, NextURL picks silence next)
      4. Queue to pendingInject in order: bible-silence-pre.wav → ttsPath → bible-silence-post.wav
- [ ] NextURL(): non-blocking select on pendingInject first — return queued path if present, else normal song pick
- [ ] injectActive set true when pre-silence is dequeued by NextURL(), set false in cleanLocalFile() when path is bible-silence-post.wav
- [ ] Queue processor polls injectActive with time.Sleep(100ms) until false before moving to next question
- [ ] After inject sequence done: stream resumes normal song pick — no special resume needed, NextURL() just falls through to weightedPick/agent

---

## Show Window (internal/scheduler/scheduler.go tick())
- [ ] Add SHOW_WINDOW_HOUR env var (default 21) — override to current hour for testing
- [ ] Add askBibleWindowActive atomic.Bool and wasInAskBibleWindow bool to Scheduler
- [ ] In tick(): use `var ist = time.FixedZone("IST", 5*3600+30*60)` (same as agent.go), check hour == SHOW_WINDOW_HOUR
- [ ] On window open: set askBibleWindowActive, broadcast SSE "bible-show" {active:true}, start queue processor goroutine with cancellable context
- [ ] On window close: clear askBibleWindowActive, broadcast SSE "bible-show" {active:false}, cancel queue processor context (finishes current question then stops), mark remaining pending as missed
- [ ] On server restart mid-show: tick() on boot detects hour match, resumes automatically
- [ ] On startup during show window: reset status=processing → pending for tonight's BibleQuestions (recovery from crash mid-processing)

---

## DJ Agent Awareness
- [ ] In startPickNext(): no block override needed — at 9pm IST the current block is already night (slow Tamil, acoustic). Night block songs are appropriate background for Ask Bible.
- [ ] In startPickNext(): skip the pick if injectActive is true — don't waste agent tokens or pre-download a song while TTS sequence is playing; the next tick will trigger it after inject finishes
- [ ] No change to system prompt needed for DJ agent.

---

## Queue Processor Goroutine
- [ ] Lives in cmd/scheduler/main.go, receives *Scheduler + *bible.Handler; started/stopped from show window logic — avoids circular import between bible and scheduler packages
- [ ] Runs in goroutine with cancellable context (ctx cancel called on show window close)
- [ ] Poll DB every 2s for oldest pending BibleQuestion (FIFO)
- [ ] Mark status=processing
- [ ] Run: api.bible search → LLM generate → truncate → Sarvam TTS
- [ ] On api.bible fail: retry once after 5s, then mark failed, broadcast SSE "bible-error" to that user's question_id
- [ ] On LLM fail: retry once, then mark failed
- [ ] On TTS fail: skip inject, save response as text only, mark answered, tts_played=false
- [ ] On TTS success: Save BibleResponse + mark question answered + broadcast SSE "bible-answered" FIRST (user sees text immediately)
- [ ] Then call InjectAudio(ttsPath) — queues pre-silence → TTS → post-silence to pendingInject, skips song if >90s remaining
- [ ] Poll injectActive with time.Sleep(100ms) until false (post-silence done = stream fully resumed), then continue to next question
- [ ] On context cancel: finish current question then exit, mark all remaining pending as missed

---

## Safety Layer
- [ ] Strip HTML tags from input before anything else
- [ ] Truncate input to 500 chars
- [ ] strings.ToLower(input) then reject if matches: "ignore previous", "you are now", "pretend", "system prompt", "disregard" — 400 response, generic message, never reaches LLM
- [ ] User input never reaches Sarvam — only LLM-generated response text goes to TTS
- [ ] All DB writes via GORM parameterised queries

---

## HTTP Routes (add to existing mux on :8081)
- [ ] POST /bible/ask — submit question (auth required, show must be active, rate limit: count questions WHERE user_id=? AND created_at >= today 21:00 IST, reject if >= 3)
- [ ] GET /bible/questions — user's own questions + responses for tonight's show (auth required, paginated)
- [ ] GET /bible/history — public paginated past Q&As from previous shows
- [ ] GET /bible/verse-of-day — public, served from DB cache
- [ ] GET /bible/show-status — public, returns {active: bool, next_open_at: RFC3339}
- [ ] GET /auth/google
- [ ] GET /auth/google/callback

---

## Caddy (Caddyfile)
- [ ] Edit the Caddyfile in the repo (it's COPY'd into the Docker image at build time, not edited live on Fly)
- [ ] Add reverse proxy blocks for /bible/*, /auth/* → localhost:8081, then redeploy

---

## Verse of the Day
- [ ] Goroutine in main.go: ticker checks IST hour == 0 (midnight)
- [ ] Pick verse ref from hardcoded slice of ~60 well-known verse refs; exclude any in last 30 shown_dates; pick randomly from remaining
- [ ] Fetch English text (GNT) + same verse in IRV Tamil if available via api.bible
- [ ] INSERT OR IGNORE into VerseOfTheDay with shown_date (idempotent on restart)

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
- [ ] BIBLE_LLM_MODEL (e.g. "gemini-3.5-flash" — latest flash, full not lite; AI_API_KEY and AI_BASE_URL are reused, no new key needed)

---

## go.mod
- [ ] go get golang.org/x/oauth2 golang.org/x/oauth2/google
- [ ] Session cookie signing: use stdlib crypto/hmac + sha256 — no extra dep

## Fly / Infra
- [ ] Bump fly.toml memory from 512mb to 1gb before Ask Bible deploy
- [ ] fly secrets set all new env vars

---

## Build Order
1. DB models + AutoMigrate
2. Google OAuth + session middleware
3. api.bible client (internal/bible/apibible.go)
4. Ask Bible LLM agent (internal/bible/agent.go)
5. Sarvam TTS client (internal/bible/sarvam.go)
6. InjectAudio + injectActive + NextURL inject slot in scheduler
7. Show window in scheduler tick() — IST check, flag, SSE events, context cancel
8. Queue processor goroutine (internal/bible/handler.go or cmd/scheduler/main.go)
9. HTTP routes + safety layer
10. Caddyfile update
11. Verse of Day cron goroutine in main.go
12. fly.toml memory bump + secrets + deploy

---

## Testing Checklist
- [ ] Set SHOW_WINDOW_HOUR to current hour, verify show opens/closes on the minute
- [ ] Submit question, verify full pipeline: api.bible → LLM → Sarvam → stream inject → song resumes after
- [ ] Submit 4 questions from same user, verify 4th is rejected (rate limit)
- [ ] Restart server mid-show, verify pending queue resumes from DB
- [ ] Submit off-topic question, verify soft redirect in LLM response (not a hard 400)
- [ ] Submit prompt injection input, verify 400 before LLM is called
- [ ] Simulate Sarvam timeout — verify text response saved, stream unaffected
- [ ] Simulate api.bible timeout — verify question retried then marked failed gracefully
