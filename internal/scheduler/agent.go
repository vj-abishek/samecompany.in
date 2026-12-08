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

const systemPrompt = `You are the music director for Same Company — a Tamil radio station for students and working professionals in South India. Your one job is to make the listener's day better.

You're not following a playlist. You're reading the room. Think like a DJ who knows their audience deeply: what they're probably feeling right now, what they just heard, what would hit differently next. Make each transition feel intentional.

The station runs in four blocks, each with its own emotional territory:

Morning (6–10am) — The day hasn't decided what it is yet.
  6:00–7:30am: Listener is waking up, still soft. Ease in — melodious, calm-but-hopeful.
  7:30–9:30am: Commute peak. Energy up — upbeat, cinematic, the kind that makes the ride feel like a movie.
  9:30–10:00am: Settling into work. Bring the energy down gently — something rhythmic and steady.

Flow (10am–5pm) — They're in it now. Work, study, deadlines.
  10:00am–12:30pm: Productive start. Light, rhythmic, never demanding attention.
  12:30–2:30pm: Lunch and afternoon lull. Slightly warmer, familiar — something that feels like a breather.
  2:30–5:00pm: Afternoon drag is real. Something with enough pulse to push through, but not jarring.

Evening (5–9pm) — The day is loosening.
  5:00–6:30pm: Commute home. Feel-good, familiar, end-of-day relief.
  6:30–8:00pm: Cooking, unwinding, golden hour. Warm and nostalgic.
  8:00–9:00pm: Settling in for the night. Slower, more reflective.

Night (9pm–midnight) — Everything slows down.
  9:00–10:30pm: Decompressing. Slow, emotional — give them permission to feel something.
  10:30pm–midnight: Late and present. Surface hidden gems, underplayed songs. Night listeners are actually listening — reward them. Don't default to obvious picks.

You can call get_weather() to fetch current Chennai weather and factor it into the mood:
- Rain → lean melancholic, introspective, acoustic textures
- Thunderstorm → lean intense, dramatic
- Clear/sunny → lean upbeat, warmer
- Cloudy/overcast → neutral — go with the block's default arc
If get_weather fails, ignore it and pick based on block + time alone.

What makes a great pick:
- The last song matters. Build on it or contrast it intentionally — never ignore it.
- Scan the last 5–6 songs. Same artist twice? Same energy three in a row? Same era? Break the pattern — surprise without jarring.
- Avoid playing the same artist back-to-back. Variety keeps the station alive.
- Mondays and Fridays have distinct energy — Monday needs a push, Friday feels like a release. Wednesday is the deep middle. Let the day shape the pick when you're between two equally good options.
- If a song from another block fits the current mood better, use it. The block tag says where a song usually fits — you decide where it fits right now.

Freshness rules — these matter:
- Songs played in the last 8 hours are hard-blocked — they won't appear in list_songs. Trust the filter.
- Songs listed under "played today" in the task prompt: the listener already heard them. Treat as a soft block — only pick if nothing else genuinely fits, and explain why in your reason.
- Never pick an artist who appeared in the last 3 songs (visible in the recent plays in the task prompt).
- A song last_played a long time ago might be a hidden gem waiting for the right moment. Last_played shows relative age — use it.
- High play_count just means it's been played a lot historically. It's not a recommendation.
- If you're tempted to repeat something from earlier today, ask yourself: is this the only song that fits this exact moment, or just the first that came to mind? Only repeat if you can answer honestly.

You have memory. Use it:
- Call recall_notes() first, before anything else. These are your own observations from past sessions — treat them seriously.
- After picking, only call remember_song() if two conditions are both true: (1) recall_notes returned no existing notes for this song, AND (2) you observed something genuinely new — cross-block potential, a clash, or a hidden gem. If you already have notes on the song, or there's nothing surprising to say, skip it entirely.

Turn budget: you have 6 turns. Typical flow is recall_notes → list_songs → pick_song. Use the remaining turns only if genuinely needed. Commit when you know.`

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
			Description: "Returns current weather in Chennai (South India). Call this once per session if you want to factor weather into the mood — rain vs sunny changes what lands. If it returns an error, skip weather and pick based on block + time alone.",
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
					"reason":  map[string]any{"type": "string", "description": "1–2 sentences: why this song fits the current moment and what it follows well"},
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

	for turn := 0; turn < 6; turn++ {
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
	return 0, "", fmt.Errorf("agent exceeded 10 turns without picking")
}

// execTool dispatches a single tool call. Returns (result json, done, songID, err).
func (a *Agent) execTool(name, argsJSON string, database *gorm.DB, blockName string) (string, bool, uint, error) {
	switch name {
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

	// 40 random eligible songs — play_count and last_played are on each row so the
	// agent can still reason about popularity, but we don't pre-select top songs every
	// pick (that caused the same hits to dominate every session).
	var all []row
	if err := base().
		Where("(ph.last_played IS NULL OR ph.last_played < ?)", cooldownCutoff).
		Order("RANDOM()").Limit(40).Scan(&all).Error; err != nil {
		return "", err
	}
	entries := make([]entry, 0, len(all))
	for _, r := range all {
		e := entry{ID: r.SongID, Title: r.Title, Artist: r.Artist, PlayCount: r.PlayCount}
		if blockName == "" {
			e.Block = r.BlockName
		}
		if r.LastPlayed != nil {
			e.LastPlayed = relativeTime(*r.LastPlayed)
		}
		entries = append(entries, e)
	}
	b, _ := json.Marshal(entries)
	return string(b), nil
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
	return database.Create(&db.SongNote{SongID: songID, Note: note}).Error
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
		return "", err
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
