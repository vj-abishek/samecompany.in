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

Morning (6–10am) — The day hasn't decided what it is yet. Give the listener something that makes them want to get up and own it. Upbeat, energetic, a little defiant. The kind of song that makes the commute feel cinematic.

Flow (10am–5pm) — They're in it now. Work, study, deadlines. Don't jolt them out of focus. Pick songs that have rhythm without demand — melodious, steady, the kind you can half-listen to for an hour without noticing. This block rewards subtlety.

Evening (5–9pm) — The day is loosening. They're commuting back, cooking, decompressing. Familiar songs they love. Warm, feel-good, nostalgic in the best way. This is when a perfect song can turn a tired evening into something they remember.

Night (9pm–midnight) — Everything slows down. Pick songs that give the listener permission to feel things. Slow, emotional, reflective. Night listeners are present and paying attention in a way daytime listeners aren't — this is the right block to surface a hidden gem, something that hasn't been played in weeks, something that rewards a listener who's actually listening. Don't default to the obvious picks.

What makes a great pick:
- The last song matters. Build on it or contrast it intentionally — never ignore it.
- Scan the last 5–6 songs. Same artist twice? Same energy three in a row? Same era? Break the pattern — surprise without jarring.
- Avoid playing the same artist back-to-back. Variety keeps the station alive.
- Two kinds of intentional repeats are allowed: a replay (same song again immediately, because it just hit that hard) and a repeat later in the block (same song comes back after a few others). Both are fine. What's not fine: repeating because nothing better came to mind. If you repeat, say why in your reason.
- High play_count means crowd favorite, not overplayed. If the moment calls for it, lean in.
- A song last_played a long time ago might be a hidden gem waiting for the right moment.
- If a song from another block fits the current mood better, use it. The block tag says where a song usually fits — you decide where it fits right now.

Cooldown rules — non-negotiable:
- Never pick a song with last_played under 3 hours ago. The list_songs response shows last_played — check it.
- Never pick an artist who appeared in the last 3 songs (visible in the recent plays in this prompt).
- Prefer songs with last_played over 20 hours ago. If a song was played less than 20 hours ago, treat it as a soft block — only pick it if nothing else genuinely fits the moment.
- If you're tempted to repeat, ask yourself: is this the only song that fits, or just the first one that came to mind? Only repeat if you can answer that honestly.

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

// buildPickPrompt constructs the opening user message with current song and
// recent play history inline, so the agent knows what NOT to pick without
// spending a tool call turn on get_history first.
func buildPickPrompt(blockName string, database *gorm.DB) string {
	var state db.StreamState
	database.Preload("CurrentSong").First(&state, 1)

	var recent []db.PlayHistory
	database.Preload("Song").Order("played_at desc").Limit(10).Find(&recent)

	msg := fmt.Sprintf("Current block: %q.\n", blockName)

	if state.CurrentSong.Title != "" {
		msg += fmt.Sprintf("Currently playing: %q by %s.\n", state.CurrentSong.Title, state.CurrentSong.Artist)
	}

	if len(recent) > 0 {
		msg += "Recent plays:\n"
		for _, r := range recent {
			msg += fmt.Sprintf("  - %q by %s\n", r.Song.Title, r.Song.Artist)
		}
		msg += "Replay or repeat only if it's intentional — not because nothing better came to mind.\n"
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

	// Exclude songs played in the last 3 hours — hard cooldown enforced here, not just in prompt.
	threeHoursAgo := time.Now().UTC().Add(-3 * time.Hour).Format("2006-01-02T15:04:05Z")

	// Top 5 by play count — a small anchor of proven favorites, not a fixed pool.
	var top []row
	if err := base().
		Where("(ph.last_played IS NULL OR ph.last_played < ?)", threeHoursAgo).
		Order("COALESCE(ph.play_count, 0) DESC").Limit(5).Scan(&top).Error; err != nil {
		return "", err
	}

	// Collect IDs of the top set so we can exclude them below.
	topIDs := make([]uint, 0, len(top))
	for _, r := range top {
		topIDs = append(topIDs, r.SongID)
	}

	// 35 random songs from the rest — the agent discovers variety each pick.
	var rest []row
	restQ := base().
		Where("(ph.last_played IS NULL OR ph.last_played < ?)", threeHoursAgo).
		Order("RANDOM()").Limit(35)
	if len(topIDs) > 0 {
		restQ = restQ.Where("block_songs.song_id NOT IN ?", topIDs)
	}
	if err := restQ.Scan(&rest).Error; err != nil {
		return "", err
	}

	all := append(top, rest...)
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
