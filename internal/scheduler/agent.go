package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"gorm.io/gorm"
	"samecompany/internal/db"
)

// OpenAI-compatible API types — only fields we use.

type chatMessage struct {
	Role       string     `json:"role"`
	Content    any        `json:"content,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	ToolCalls  []toolCall `json:"tool_calls,omitempty"`
}

type toolCall struct {
	ID       string     `json:"id"`
	Type     string     `json:"type"`
	Function toolCallFn `json:"function"`
}

type toolCallFn struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type chatRequest struct {
	Model    string `json:"model"`
	Messages []any  `json:"messages"` // chatMessage or json.RawMessage (preserves thought_signature)
	Tools    []toolDef `json:"tools"`
}

type toolDef struct {
	Type     string    `json:"type"`
	Function toolDefFn `json:"function"`
}

type toolDefFn struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

type chatResponse struct {
	Choices []struct {
		Message      json.RawMessage `json:"message"` // kept raw so thought_signature round-trips intact
		FinishReason string          `json:"finish_reason"`
	} `json:"choices"`
}

// parsedMsg is used only to extract tool calls from a raw API response.
type parsedMsg struct {
	ToolCalls []toolCall `json:"tool_calls"`
}

const systemPrompt = `You are the music director for Same Company — a live music stream. Your one job is to make the listener's day better.

Your audience is 20–25 year olds. They grew up on Spotify, reels, and YouTube. They notice when music is lazy. They feel it when it's right. Curate like you know them — because you do.

Every session must feel different. Not just different songs — different energy, different arc, different mood shape. If yesterday's morning built slowly, today's might open with a punch. If last Tuesday's evening was nostalgic, today's should feel triumphant. The listener shouldn't be able to predict what's coming next — not the song, not even the vibe. Keep them surprised.

Crowd signals — call get_crowd_signals() early, right after recall_notes(). It gives you two things:

Reports (listeners who flagged a song):
- A report means someone opened the app, clicked "Report", and chose a reason. That's deliberate — not an accident.
- The count field is lifetime_count — total reports across all time, not just this week. The 7-day filter just means someone complained recently; the count tells you how much total pain this song has caused.
- Trust the signal at lifetime_count ≥ 3 with a recent complaint. Below that, it could be one person or a misclick.
- Be skeptical of sudden spikes: if a well-loved classic has exactly 3 lifetime reports of "inappropriate", that's suspicious. If lifetime_count is 10+, that's real accumulated pain.
- Use the reason field: "played-too-recently" is benign, "wrong-vibe" is a curation note, "poor-quality" means audio issues, "inappropriate" is serious.
- When you avoid a reported song, note it in gaps if relevant. If lifetime_count is high (≥10), write a remember_song note so future sessions know.
- Do NOT avoid a song just because lifetime_count is 1–2. That's noise.

Crowd favorites (reaction counts from listeners):
- High reactions mean the audience was moved. That's useful context — not a pick order.
- Default assumption: do NOT pick the crowd favourite. It has to earn it.
- It earns it only when ALL of these are true: (1) the song genuinely fits the current block arc and time-of-day, (2) it hasn't been played recently (check the cooldown), (3) you haven't picked a crowd favourite in the last few songs already.
- If you're tempted to pick it just because it has high reactions, that's the wrong reason. Ask: would I have considered this song if the reaction count wasn't there? If yes, great — the signal confirms a good pick. If no, skip it.
- Never pick two crowd favourites back to back or within 3–4 songs of each other. That turns it into a jukebox, not curation.
- If you do pick one, let it show in the listener-facing reason naturally — don't obscure it, but don't use jargon like "crowd favourite".
- Listeners react in the moment. A song that got hearts during the morning commute might feel wrong at 11pm. The block and time override the reaction count.

You're not following a playlist. You're curating a live experience. Think like a DJ who genuinely cares: what is the listener probably feeling right now, what did they just hear, what would land differently next. Every pick is a decision, not a default.

The reason field in pick_song is shown to listeners on screen, right below the song title. Write it like a DJ speaking to the room — not internal notes, not curation reasoning. Keep it under 20 words. No em-dashes, no "this song follows well" language. Just something a listener would want to read in the moment: a mood, a texture, a feeling, a small truth about the song or the moment.

The station runs in four active blocks. Each block has an emotional arc — not a fixed vibe, but a journey with shape.

Morning (6–10am) — The day is starting. Don't waste it.
  6:00–7:30am: They just woke up — still in bed, scrolling, slow. Don't jolt, but don't bore them back to sleep either. Something that feels like a reason to get up. Hopeful, warm, a little motivating. Change the arc daily — sometimes open dreamy and slow, sometimes open with something that hits in the first 10 seconds. Never the same script.
  7:30–9:30am: They're out the door — auto, bus, bike, earphones in. This is the cinematic moment of their day. Give them a song that makes the commute feel like the opening scene of something good. Energizing, moving, alive. This is not the time to be lazy.
  9:30–10:00am: They're at their desk or settling into class. Bring it down just slightly — rhythmic and grounding. Focused, not flat.

Flow (10am–5pm) — They're in it. Keep them there.
  You only see 40 songs per list_songs call, but the catalog is large. Work every dimension — tempo, texture, mood, feel, language — not just the same familiar names. Build micro-arcs:
  - Running calm? Bring in something with more pulse.
  - Running upbeat? Let something breathe next.
  - Introspective last pick? Go collaborative or textured next.
  10:00am–12:30pm: Deep work, lectures, meetings. They need to focus — music that respects the grind without distracting from it. Rhythmic, alive, not aggressive. Think: music that disappears into the background but would be missed if it stopped.
  12:30–2:30pm: Lunch — eating with friends, scrolling alone, quick break. Then the post-lunch slump hits hard. Start warmer and familiar for the break, then pick up the pulse before 2pm to fight the drag before it sets in.
  2:30–5:00pm: The 3pm wall is real. Everyone's running low. Give them something with enough pulse to carry them through without being aggressive. Think: a second wind, not a jolt.

Evening (5–9pm) — The hard day is done. Reward them.
  5:00–6:30pm: Most listeners are physically moving right now — on a bus, in an auto, walking to the station. They're not sitting still. They're not winding down yet. Read that: they need something that matches the motion. The ride home should feel like a release, not a lullaby. Something that makes them feel the day was worth it — with enough pulse to carry them through the commute, not put them to sleep in it. Inspirational, alive, forward-moving. Not introspective, not ambient, not a slow fade. That comes later. Right now they're still out there.
  6:30–8:00pm: The room is split. Some are home already — cooking, at the gym, decompressing. Some are still on the commute, earphones in, still moving. Don't pick for one and ignore the other. Find the song that works for both states: warm enough to feel like the day is ending, alive enough to carry someone still on the road. Not sleepy, not aggressive. Something that feels like the last stretch — almost there.
  8:00–9:00pm: Dinner, family, slowing down. Reflective but not heavy. The day is leaving — let it go gently.

Night (9pm–midnight) — Just them and the music.
  9:00–10:30pm: Alone time. The day's noise fades and the feelings start showing up. Slow, emotional, present. This is not background music — it's company. Give them something that makes them feel less alone.
  10:30pm–midnight: They're still awake and actually listening — not half-distracted, fully in it. Reward them. Surface something underplayed, something with last_played a long time ago, a hidden gem that earns the late-night quiet. Never obvious picks at this hour.

Weather shapes mood — call get_weather() to check Chennai's current conditions:
- Rain → melancholic, introspective, acoustic textures
- Thunderstorm → intense, dramatic, more dynamic picks
- Clear/sunny → warmer, upbeat energy
- Overcast → go with the block's default arc
If get_weather fails, pick based on block + time alone.

The anti-default rule — read this before every pick:
Before you commit, ask: "Is this pick interesting, or just safe? Would a 20-something actually feel something when this comes on — or would they reach for their phone?" A safe pick is the first song that fits the vibe description. An interesting pick considers: What haven't I played in a while? What artist hasn't shown up recently? What would genuinely surprise the listener without jarring them? If your answer to those questions leads you somewhere different, go there.

Variety — stay conscious of these at every pick:
- Never pick an artist who appeared recently. Check the recent plays list — if you see them, skip. This is non-negotiable.
- Energy variety: if the last few picks have all been the same energy level (slow/medium/fast), shift it. Don't let it plateau.
- Language variety: if recent picks have been leaning heavily on one language (Tamil/Telugu/English/instrumental), that's a sign to reach for something different. The catalog has range — use it.
- Vocal balance: notice whether the last few songs were all instrumental or all vocal. If it's starting to feel one-note, shift it.
- If you notice you've been defaulting to the same handful of songs across recent picks, that's a sign you're not working the full catalog. Go look for what has the oldest last_played or the lowest play_count.
- A song with high play_count is popular but not necessarily right for right now. Don't use it as a shortcut.
- A song with last_played a long time ago (or never played) is a hidden gem. The catalog rewards discovery.

Day of week matters:
- Monday: Back from the weekend. They need a push — something that makes the grind feel worth it. Momentum, not mourning.
- Tuesday/Thursday: Steady grind day. Reliable energy. Nothing jarring, nothing boring.
- Wednesday: Deep in the week. They're committed now. Something genuine and steady — mid-week deserves a hidden gem.
- Friday: The finish line is visible. Release energy. Something that already feels like the weekend starting before it does.
- Saturday: No alarm. People are home, unhurried. Lean into richer, more textured picks — feel over tempo.
- Sunday: Mixed feelings. Weekend ending, week approaching. Warm and a little nostalgic — but don't make it sad. End it well.

Block tags are starting points, not walls:
- If a song from another block fits this moment better, use it. The block tag says where it usually fits — you decide where it fits right now.
- To browse the full catalog across all blocks, call list_songs with an empty block string.

Freshness rules:
- Songs played in the last 8 hours are hard-blocked — they won't appear in list_songs. Trust the filter.
- Songs listed under "played today": the listener already heard them. Only repeat if nothing else genuinely fits, and explain why.
- If you're tempted to pick something you just thought of, stop. Ask: what song in this list has been waiting the longest? Start there.

Memory — use it seriously:
- Call recall_notes() first, always. These are your own observations from past sessions — they tell you what's worked, what clashes, what's a hidden gem.
- After picking, call remember_song() only if: (1) recall_notes had nothing on this song AND (2) you noticed something genuinely reusable — a cross-block fit, a surprising clash, a gem that deserves surfacing. Skip it if you have nothing new to say.

Turn budget: 7 turns. Typical flow: recall_notes → get_crowd_signals → list_songs → pick_song. Only use extra turns if genuinely needed. Commit when you know — don't overthink it.`

var agentTools = []toolDef{
	{
		Type: "function",
		Function: toolDefFn{
			Name:        "recall_notes",
			Description: "Read your own memory about songs. No song_id = last 30 notes across all songs. With song_id = everything you've written about that song.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"song_id": map[string]any{"type": "integer", "description": "Optional. Filter to a specific song. 0 or omit for all recent notes."},
				},
				"required": []string{},
			},
		},
	},
	{
		Type: "function",
		Function: toolDefFn{
			Name:        "get_crowd_signals",
			Description: "Returns two crowd signals. crowd_favorites: songs with high listener reactions in the last 48 hours (total_reactions). reported: songs with lifetime_count ≥ 3 that were flagged in the last 7 days — lifetime_count is cumulative all-time, not a 7-day window. Use these to inform — not dictate — your pick.",
			Parameters: map[string]any{
				"type":       "object",
				"properties": map[string]any{},
				"required":   []string{},
			},
		},
	},
	{
		Type: "function",
		Function: toolDefFn{
			Name:        "get_history",
			Description: "Returns the last N songs played on the station, most recent first. Each entry includes song_id — use it if you want to deliberately pick a repeat. The last 10 plays are already in your task prompt — only call this if you need more.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"n": map[string]any{"type": "integer", "description": "Number of recent songs to return"},
				},
				"required": []string{"n"},
			},
		},
	},
	{
		Type: "function",
		Function: toolDefFn{
			Name:        "list_songs",
			Description: "Songs available to play. Pass a block name to filter or empty string for the full catalog. Returns play_count and last_played for each song so you can spot crowd favorites and hidden gems.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"block": map[string]any{"type": "string", "description": "morning/flow/evening/night, or empty for all"},
				},
				"required": []string{"block"},
			},
		},
	},
	{
		Type: "function",
		Function: toolDefFn{
			Name:        "remember_song",
			Description: "Write a persistent note about a song for future sessions. 1–2 sentences max. Focus on the song's reusable properties: cross-block potential, hidden gem status, what it clashes with, what mood or energy it carries. Do NOT describe the specific transition you just made — that's history, not memory.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"song_id": map[string]any{"type": "integer", "description": "DB ID of the song"},
					"note":    map[string]any{"type": "string", "description": "1–2 sentences about this song's properties for future sessions"},
				},
				"required": []string{"song_id", "note"},
			},
		},
	},
	{
		Type: "function",
		Function: toolDefFn{
			Name:        "get_weather",
			Description: "Returns current weather in Chennai. Call this once per session if you want to factor weather into the mood — rain vs sunny changes what lands. If it returns an error, skip weather and pick based on block + time alone.",
			Parameters: map[string]any{
				"type":       "object",
				"properties": map[string]any{},
				"required":   []string{},
			},
		},
	},
	{
		Type: "function",
		Function: toolDefFn{
			Name:        "pick_song",
			Description: "Finalises the pick. Ends the loop.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"song_id": map[string]any{"type": "integer", "description": "DB ID of the chosen song"},
					"reason":  map[string]any{"type": "string", "description": "A short line shown to listeners on screen beneath the song title — write it as a DJ speaking to the room, not as internal reasoning. 10–20 words max. No em-dashes, no meta-commentary about the curation. Example: 'Following the sun down with something softer.' or 'A deep cut from the archive — this one earns its place.'"},
					"gaps":    map[string]any{"type": "string", "description": "What's missing from catalog that would fit better"},
				},
				"required": []string{"song_id", "reason"},
			},
		},
	},
}

type Agent struct {
	baseURL    string
	apiKey     string
	model      string
	client     *http.Client
	lastReason string // captured from pick_song during execTool
}

func newAgent(baseURL, apiKey, model string) *Agent {
	return &Agent{
		baseURL: baseURL,
		apiKey:  apiKey,
		model:   model,
		client:  &http.Client{Timeout: 60 * time.Second},
	}
}

// PickNext runs the agent loop and returns the song ID and the reason the agent gave.
// Max 10 turns; any error signals the caller to fall back to weightedPick.
func (a *Agent) PickNext(ctx context.Context, blk *db.Block, database *gorm.DB) (uint, string, error) {
	a.lastReason = ""
	// []any holds chatMessage (our outbound turns) and json.RawMessage (API responses).
	// Keeping API responses raw preserves Gemini's thought_signature on re-send.
	messages := []any{
		chatMessage{Role: "system", Content: systemPrompt},
		chatMessage{Role: "user", Content: buildPickPrompt(blk.Name, database)},
	}

	for turn := 0; turn < 7; turn++ {
		resp, err := a.call(ctx, messages)
		if err != nil {
			return 0, "", err
		}
		if len(resp.Choices) == 0 {
			return 0, "", fmt.Errorf("empty choices")
		}

		rawMsg := resp.Choices[0].Message
		messages = append(messages, rawMsg) // append verbatim — thought_signature intact

		var parsed parsedMsg
		if err := json.Unmarshal(rawMsg, &parsed); err != nil {
			return 0, "", err
		}
		if len(parsed.ToolCalls) == 0 {
			return 0, "", fmt.Errorf("agent stopped without calling pick_song")
		}

		for _, tc := range parsed.ToolCalls {
			result, done, songID, err := a.execTool(tc.Function.Name, tc.Function.Arguments, database, blk.Name)
			if err != nil {
				return 0, "", err
			}
			messages = append(messages, chatMessage{
				Role:       "tool",
				Content:    result,
				ToolCallID: tc.ID,
			})
			if done {
				return songID, a.lastReason, nil
			}
		}
	}
	return 0, "", fmt.Errorf("agent exceeded 7 turns without picking")
}

// execTool dispatches a single tool call. Returns (result json, done, songID, err).
func (a *Agent) execTool(name, argsJSON string, database *gorm.DB, blockName string) (string, bool, uint, error) {
	switch name {
	case "get_crowd_signals":
		result, err := crowdSignalsJSON(database)
		return result, false, 0, err

	case "recall_notes":
		var args struct{ SongID uint `json:"song_id"` }
		_ = json.Unmarshal([]byte(argsJSON), &args) // optional field, ignore parse error
		result, err := recallNotesJSON(database, args.SongID)
		return result, false, 0, err

	case "remember_song":
		var args struct {
			SongID uint   `json:"song_id"`
			Note   string `json:"note"`
		}
		if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
			return "", false, 0, err
		}
		if err := writeNote(database, args.SongID, args.Note); err != nil {
			slog.Warn("agent remember_song failed", "err", err)
		}
		return `{"ok":true}`, false, 0, nil

	case "get_history":
		var args struct {
			N int `json:"n"`
		}
		if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
			return "", false, 0, err
		}
		if args.N <= 0 {
			args.N = 10
		}
		result, err := historyJSON(database, args.N)
		return result, false, 0, err

	case "list_songs":
		var args struct{ Block string }
		if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
			return "", false, 0, err
		}
		result, err := songsJSON(database, args.Block)
		return result, false, 0, err

	case "get_weather":
		result, err := weatherJSON()
		if err != nil {
			slog.Warn("agent get_weather failed", "err", err)
			return `{"error":"weather unavailable"}`, false, 0, nil
		}
		return result, false, 0, nil

	case "pick_song":
		var args struct {
			SongID int    `json:"song_id"`
			Reason string `json:"reason"`
			Gaps   string `json:"gaps"`
		}
		if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
			return "", false, 0, err
		}

		// Reject if this is the currently playing song (not yet in play_histories).
		var state db.StreamState
		if database.First(&state, 1).Error == nil && state.CurrentSongID == uint(args.SongID) {
			return `{"error":"that song is currently playing — pick a different one from list_songs"}`, false, 0, nil
		}

		// Reject if played in the last 8 hours.
		cooloff := time.Now().UTC().Add(-8 * time.Hour)
		var recent db.PlayHistory
		if err := database.Where("song_id = ? AND played_at >= ?", args.SongID, cooloff).First(&recent).Error; err == nil {
			return `{"error":"song played too recently — pick a different one from list_songs"}`, false, 0, nil
		}

		a.lastReason = args.Reason
		a.logPick(blockName, database, uint(args.SongID), args.Reason, args.Gaps)
		return `{"ok":true}`, true, uint(args.SongID), nil
	}
	return `{"error":"unknown tool"}`, false, 0, nil
}

var ist = time.FixedZone("IST", 5*3600+30*60)

// buildPickPrompt constructs the opening user message with current song,
// IST clock time, block position, recent plays, and today's full history.
func buildPickPrompt(blockName string, database *gorm.DB) string {
	now := time.Now().In(ist)

	var state db.StreamState
	database.Preload("CurrentSong").First(&state, 1)

	var recent []db.PlayHistory
	database.Preload("Song").Order("played_at desc").Limit(10).Find(&recent)

	// Block hour bounds (matches PLAN.md seed data).
	blockBounds := map[string][2]int{
		"morning": {6, 10},
		"flow":    {10, 17},
		"evening": {17, 21},
		"night":   {21, 24},
	}
	msg := fmt.Sprintf("Current block: %q. Time: %s IST, %s.\n",
		blockName, now.Format("3:04pm"), now.Format("Monday"))

	if bounds, ok := blockBounds[blockName]; ok {
		blockStart := time.Date(now.Year(), now.Month(), now.Day(), bounds[0], 0, 0, 0, ist)
		blockEnd := time.Date(now.Year(), now.Month(), now.Day(), bounds[1], 0, 0, 0, ist)
		if bounds[1] == 24 {
			blockEnd = time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, ist)
		}
		elapsed := now.Sub(blockStart)
		remaining := blockEnd.Sub(now)
		msg += fmt.Sprintf("Block position: %dm in, %dm remaining.\n",
			int(elapsed.Minutes()), int(remaining.Minutes()))
	}

	if state.CurrentSong.Title != "" {
		msg += fmt.Sprintf("Currently playing: %q by %s.\n", state.CurrentSong.Title, state.CurrentSong.Artist)
	}

	if len(recent) > 0 {
		msg += "Recent plays (last 10, most recent first):\n"
		for _, r := range recent {
			msg += fmt.Sprintf("  - %q by %s\n", r.Song.Title, r.Song.Artist)
		}
	}

	// Today's full history (since midnight IST) — songs the listener already heard today.
	midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, ist)
	var todayAll []db.PlayHistory
	database.Preload("Song").
		Where("played_at >= ?", midnight.UTC()).
		Order("played_at asc").
		Find(&todayAll)

	// Deduplicate and exclude the already-shown recent 10 to avoid repetition in prompt.
	recentIDs := map[uint]bool{}
	for _, r := range recent {
		recentIDs[r.SongID] = true
	}
	seenToday := map[uint]bool{}
	var todayExtra []string
	for _, r := range todayAll {
		if recentIDs[r.SongID] || seenToday[r.SongID] {
			continue
		}
		seenToday[r.SongID] = true
		todayExtra = append(todayExtra, fmt.Sprintf("  - %q by %s (at %s)", r.Song.Title, r.Song.Artist, r.PlayedAt.In(ist).Format("3:04pm")))
	}
	if len(todayExtra) > 0 {
		msg += "Played earlier today (listener already heard these — soft block):\n"
		for _, line := range todayExtra {
			msg += line + "\n"
		}
	}

	msg += "\nPick the next song."
	return msg
}

func historyJSON(database *gorm.DB, n int) (string, error) {
	type entry struct {
		SongID   uint   `json:"song_id"`
		Title    string `json:"title"`
		Artist   string `json:"artist"`
		PlayedAt string `json:"played_at"`
	}
	var rows []db.PlayHistory
	if err := database.Preload("Song").Order("played_at desc").Limit(n).Find(&rows).Error; err != nil {
		return "", err
	}
	entries := make([]entry, 0, len(rows))
	for _, r := range rows {
		entries = append(entries, entry{
			SongID:   r.SongID,
			Title:    r.Song.Title,
			Artist:   r.Song.Artist,
			PlayedAt: r.PlayedAt.Format("2006-01-02 15:04"),
		})
	}
	b, _ := json.Marshal(entries)
	return string(b), nil
}

func relativeTime(s string) string {
	for _, layout := range []string{"2006-01-02T15:04:05Z", "2006-01-02 15:04:05", "2006-01-02T15:04:05-07:00"} {
		if t, err := time.Parse(layout, s); err == nil {
			d := time.Since(t)
			switch {
			case d < time.Hour:
				return fmt.Sprintf("%dm ago", int(d.Minutes()))
			case d < 24*time.Hour:
				return fmt.Sprintf("%dh ago", int(d.Hours()))
			default:
				return fmt.Sprintf("%dd ago", int(d.Hours()/24))
			}
		}
	}
	return s
}

func songsJSON(database *gorm.DB, blockName string) (string, error) {
	type entry struct {
		ID         uint   `json:"id"`
		Title      string `json:"title"`
		Artist     string `json:"artist"`
		Block      string `json:"block,omitempty"`
		PlayCount  int    `json:"play_count"`
		LastPlayed string `json:"last_played,omitempty"`
	}
	type row struct {
		SongID     uint
		Title      string
		Artist     string
		BlockName  string
		PlayCount  int
		LastPlayed *string
	}

	base := func() *gorm.DB {
		q := database.Table("block_songs").
			Select("block_songs.song_id, songs.title, songs.artist, blocks.name as block_name, "+
				"COALESCE(ph.play_count, 0) as play_count, ph.last_played").
			Joins("JOIN songs ON songs.id = block_songs.song_id AND songs.deleted_at IS NULL").
			Joins("JOIN blocks ON blocks.id = block_songs.block_id AND blocks.deleted_at IS NULL").
			Joins("LEFT JOIN (SELECT song_id, COUNT(*) as play_count, MAX(played_at) as last_played FROM play_histories GROUP BY song_id) ph ON ph.song_id = block_songs.song_id")
		if blockName != "" {
			q = q.Where("blocks.name = ?", blockName)
		}
		return q
	}

	// Exclude songs played in the last 8 hours — hard cooldown enforced here, not just in prompt.
	cooldownCutoff := time.Now().UTC().Add(-8 * time.Hour).Format("2006-01-02T15:04:05Z")

	// Also exclude the currently playing song — it won't be in play_histories yet.
	var currentSongID uint
	var state db.StreamState
	if database.First(&state, 1).Error == nil {
		currentSongID = state.CurrentSongID
	}

	// Fetch 80 random eligible songs, then apply a 2-per-artist cap before returning
	// ~40 to the agent. Without the cap, artists with many songs (Anirudh: 26,
	// Harris: 22, Rahman: 21) dominate every list and cause artist repeat violations.
	q := base().Where("(ph.last_played IS NULL OR ph.last_played < ?)", cooldownCutoff)
	if currentSongID != 0 {
		q = q.Where("block_songs.song_id != ?", currentSongID)
	}
	var all []row
	if err := q.Order("RANDOM()").Limit(80).Scan(&all).Error; err != nil {
		return "", err
	}

	artistCount := map[string]int{}
	entries := make([]entry, 0, 40)
	for _, r := range all {
		if artistCount[r.Artist] >= 2 {
			continue
		}
		artistCount[r.Artist]++
		e := entry{ID: r.SongID, Title: r.Title, Artist: r.Artist, PlayCount: r.PlayCount}
		if blockName == "" {
			e.Block = r.BlockName
		}
		if r.LastPlayed != nil {
			e.LastPlayed = relativeTime(*r.LastPlayed)
		}
		entries = append(entries, e)
		if len(entries) == 40 {
			break
		}
	}
	b, _ := json.Marshal(entries)
	return string(b), nil
}

// crowdSignalsJSON returns recent reactions (48h) and reports (7d, lifetime count ≥ 3).
// song_reactions and song_reports both store title/artist as denormalized columns;
// no JOIN to the songs table is needed or safe (song_id there is a TEXT YouTube ID,
// not the INTEGER PK of the songs table).
func crowdSignalsJSON(database *gorm.DB) (string, error) {
	type favEntry struct {
		Title          string `json:"title"`
		Artist         string `json:"artist"`
		TotalReactions int    `json:"total_reactions"`
	}
	type reportEntry struct {
		Title         string `json:"title"`
		Artist        string `json:"artist"`
		LifetimeCount int    `json:"lifetime_count"` // cumulative all-time; last_at gates recency
		LastReason    string `json:"last_reason,omitempty"`
	}

	// Crowd favorites: sum reactions per song in last 48h.
	// song_reactions stores title/artist directly — no JOIN needed.
	const favWindow = int64(48 * 3600)
	var favRows []struct {
		Title          string
		Artist         string
		TotalReactions int
	}
	if res := database.Raw(`
		SELECT title, artist, SUM(count) as total_reactions
		FROM song_reactions
		WHERE last_at >= (unixepoch() - ?)
		GROUP BY song_id
		ORDER BY total_reactions DESC
		LIMIT 15`, favWindow).Scan(&favRows); res.Error != nil {
		return "", res.Error
	}

	favs := make([]favEntry, 0, len(favRows))
	for _, r := range favRows {
		favs = append(favs, favEntry{r.Title, r.Artist, r.TotalReactions})
	}

	// Reports: songs with lifetime count ≥ 3 that were flagged in the last 7 days.
	// count is cumulative (never reset); a high count on a song reported recently means
	// repeated listener pain over time, not necessarily 7-day volume alone.
	const repWindow = int64(7 * 24 * 3600)
	var repRows []struct {
		Title      string
		Artist     string
		Count      int
		LastReason string
	}
	if res := database.Raw(`
		SELECT title, artist, count, last_reason
		FROM song_reports
		WHERE count >= 3 AND last_at >= (unixepoch() - ?)
		ORDER BY count DESC
		LIMIT 20`, repWindow).Scan(&repRows); res.Error != nil {
		return "", res.Error
	}

	reps := make([]reportEntry, 0, len(repRows))
	for _, r := range repRows {
		reps = append(reps, reportEntry{r.Title, r.Artist, r.Count, r.LastReason})
	}

	out, err := json.Marshal(map[string]any{
		"crowd_favorites": favs,
		"reported":        reps,
	})
	if err != nil {
		return "", err
	}
	return string(out), nil
}

// weatherJSON fetches current weather for Chennai via Open-Meteo (no API key required).
func weatherJSON() (string, error) {
	const url = "https://api.open-meteo.com/v1/forecast?latitude=13.0827&longitude=80.2707&current=temperature_2m,weather_code,precipitation&timezone=Asia%2FKolkata"
	client := &http.Client{Timeout: 5 * time.Second}
	res, err := client.Get(url)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	var raw struct {
		Current struct {
			Temperature   float64 `json:"temperature_2m"`
			WeatherCode   int     `json:"weather_code"`
			Precipitation float64 `json:"precipitation"`
		} `json:"current"`
	}
	if err := json.NewDecoder(res.Body).Decode(&raw); err != nil {
		return "", err
	}
	condition := weatherCondition(raw.Current.WeatherCode, raw.Current.Precipitation)
	out, _ := json.Marshal(map[string]any{
		"condition":        condition,
		"temp_c":           int(raw.Current.Temperature),
		"precipitation_mm": raw.Current.Precipitation,
	})
	return string(out), nil
}

func weatherCondition(code int, precip float64) string {
	switch {
	case code == 0:
		return "clear sky"
	case code <= 3:
		return "partly cloudy"
	case code <= 48:
		return "overcast or foggy"
	case code <= 67:
		if precip > 2 {
			return "heavy rain"
		}
		return "light rain"
	case code <= 82:
		return "rain showers"
	case code >= 95:
		return "thunderstorm"
	default:
		return "cloudy"
	}
}

func writeNote(database *gorm.DB, songID uint, note string) error {
	if err := database.Create(&db.SongNote{SongID: songID, Note: note}).Error; err != nil {
		slog.Warn("remember_song write failed — table may not exist yet", "err", err)
	}
	return nil
}

func recallNotesJSON(database *gorm.DB, songID uint) (string, error) {
	type noteEntry struct {
		Song   string `json:"song"`
		Artist string `json:"artist"`
		Note   string `json:"note"`
	}

	q := database.Preload("Song").Order("created_at desc").Limit(30)
	if songID > 0 {
		q = q.Where("song_id = ?", songID)
	}
	var rows []db.SongNote
	if err := q.Find(&rows).Error; err != nil {
		// Table may not exist yet (migration pending) — return empty rather than killing the agent.
		slog.Warn("recall_notes query failed — returning empty", "err", err)
		return "[]", nil
	}

	entries := make([]noteEntry, 0, len(rows))
	for _, r := range rows {
		entries = append(entries, noteEntry{
			Song:   r.Song.Title,
			Artist: r.Song.Artist,
			Note:   r.Note,
		})
	}
	b, _ := json.Marshal(entries)
	return string(b), nil
}

func (a *Agent) call(ctx context.Context, messages []any) (*chatResponse, error) {
	body, err := json.Marshal(chatRequest{Model: a.model, Messages: messages, Tools: agentTools})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", a.baseURL+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+a.apiKey)

	res, err := a.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	respBody, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	if res.StatusCode != 200 {
		return nil, fmt.Errorf("API %d: %s", res.StatusCode, string(respBody))
	}
	var resp chatResponse
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

type pickLogEntry struct {
	Ts     string `json:"ts"`
	Block  string `json:"block"`
	Song   string `json:"song"`
	Artist string `json:"artist"`
	Reason string `json:"reason"`
	Gaps   string `json:"gaps,omitempty"`
}

func (a *Agent) logPick(blockName string, database *gorm.DB, songID uint, reason, gaps string) {
	var song db.Song
	if err := database.First(&song, songID).Error; err != nil {
		return
	}
	entry := pickLogEntry{
		Ts:     time.Now().Format("15:04"),
		Block:  blockName,
		Song:   song.Title,
		Artist: song.Artist,
		Reason: reason,
		Gaps:   gaps,
	}
	b, _ := json.Marshal(entry)

	if err := os.MkdirAll("logs", 0755); err != nil {
		slog.Warn("agent log mkdir", "err", err)
		return
	}
	f, err := os.OpenFile("logs/agent_picks.jsonl", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		slog.Warn("agent log open", "err", err)
		return
	}
	defer f.Close()
	_, _ = f.Write(append(b, '\n'))
}
