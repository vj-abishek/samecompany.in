package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"gorm.io/gorm"

	"samecompany/internal/block"
	"samecompany/internal/db"
	"samecompany/internal/hub"
	"samecompany/internal/r2"
)

type Scheduler struct {
	db            *gorm.DB
	s3c           *s3.Client
	presign       *s3.PresignClient
	bucket        string
	fallback      string
	hlsDir        string
	videoLookup   map[string]string // r2_key → youtube video_id
	lastHeartbeat time.Time
	lastBlockName string
	skipCh           chan struct{}
	preWarmCh        chan string
	preWarmForSongID uint
	agent            *Agent
	hub              *hub.Hub
	pickInFlight     atomic.Bool

	// pre-download: next song is fetched to local disk while current song plays
	preDL struct {
		mu     sync.Mutex
		path   string // local file path when ready, "" otherwise
		songID uint
		done   chan struct{} // closed when download completes
		reason string       // agent's reason for picking the next song
	}
}

func New(database *gorm.DB, s3c *s3.Client, bucket, fallbackKey, hlsDir, videoLookupPath string, h *hub.Hub) *Scheduler {
	s := &Scheduler{
		hub:      h,
		db:       database,
		s3c:      s3c,
		presign:  s3.NewPresignClient(s3c),
		bucket:   bucket,
		fallback: fallbackKey,
		hlsDir:   hlsDir,
		skipCh:    make(chan struct{}, 1),
		preWarmCh: make(chan string, 1),
	}
	s.loadVideoLookup(videoLookupPath)
	if key := os.Getenv("AI_API_KEY"); key != "" {
		baseURL := os.Getenv("AI_BASE_URL")
		model := os.Getenv("AI_MODEL")
		if baseURL != "" && model != "" {
			s.agent = newAgent(baseURL, key, model)
			slog.Info("agent picker enabled", "model", model)
		} else {
			slog.Warn("AI_API_KEY set but AI_BASE_URL/AI_MODEL missing — agent disabled")
		}
	}
	return s
}

func (s *Scheduler) loadVideoLookup(path string) {
	data, err := os.ReadFile(path)
	if err != nil {
		slog.Warn("video_lookup.json not found — YouTube links unavailable in player", "path", path)
		return
	}
	if err := json.Unmarshal(data, &s.videoLookup); err != nil {
		slog.Warn("video_lookup.json parse error", "err", err)
		return
	}
	slog.Info("loaded video lookup", "entries", len(s.videoLookup))
}

func (s *Scheduler) consumeNextReason() string {
	s.preDL.mu.Lock()
	defer s.preDL.mu.Unlock()
	r := s.preDL.reason
	s.preDL.reason = ""
	return r
}

func (s *Scheduler) writeNowPlaying(song db.Song, show, reason string) {
	type nowPlaying struct {
		Title   string `json:"title"`
		Artist  string `json:"artist"`
		VideoID string `json:"video_id,omitempty"`
		Show    string `json:"show,omitempty"`
		Reason  string `json:"reason,omitempty"`
	}
	np := nowPlaying{Title: song.Title, Artist: song.Artist, Show: show, Reason: reason}
	if s.videoLookup != nil {
		np.VideoID = s.videoLookup[song.R2Key]
	}
	data, err := json.Marshal(np)
	if err != nil {
		slog.Error("now-playing marshal", "err", err)
		return
	}
	dest := filepath.Join(s.hlsDir, "now-playing.json")
	tmp := dest + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		slog.Error("now-playing write", "err", err)
		return
	}
	if err := os.Rename(tmp, dest); err != nil {
		slog.Error("now-playing rename", "err", err)
	}
	if s.hub != nil {
		s.hub.Broadcast("now-playing", data)
		s.hub.SetLast(hub.Event{Name: "now-playing", Data: data})
	}
}

// SkipCh returns the channel FFmpeg listens on to kill the current song.
func (s *Scheduler) SkipCh() <-chan struct{} {
	return s.skipCh
}

// PreWarmCh returns the channel FFmpeg listens on to start the next song early.
func (s *Scheduler) PreWarmCh() <-chan string {
	return s.preWarmCh
}

type songWithWeight struct {
	song   db.Song
	weight int
}

// Run ticks every second to track state and emit heartbeats.
// Song URL selection happens in NextURL, called by the FFmpeg loop.
func (s *Scheduler) Run(ctx context.Context) error {
	now := time.Now()
	currentBlock, err := block.Current(s.db, now)
	if err != nil {
		return fmt.Errorf("resolve block: %w", err)
	}
	s.lastBlockName = currentBlock.Name
	slog.Info("scheduler started", "block", currentBlock.Name, "off_hours", currentBlock.IsOffHours)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := s.tick(ctx); err != nil {
				slog.Error("scheduler tick error", "err", err)
			}
		}
	}
}

// NextURL is called by the FFmpeg loop each time it needs a song to play.
// It reads DB state, advances to the next song if the current one is done,
// and returns a fresh presigned URL.
func (s *Scheduler) NextURL(ctx context.Context) (string, error) {
	now := time.Now()

	currentBlock, err := block.Current(s.db, now)
	if err != nil {
		return "", fmt.Errorf("resolve block: %w", err)
	}

	if currentBlock.IsOffHours {
		slog.Info("queuing fallback (off-hours)", "r2_key", s.fallback)
		return r2.PresignURL(ctx, s.presign, s.bucket, s.fallback)
	}

	var state db.StreamState
	stateErr := s.db.Preload("CurrentSong").Preload("NextSong").First(&state, 1).Error

	if stateErr != nil {
		slog.Info("no prior state — starting fresh")
		return s.startFreshURL(ctx, currentBlock, now)
	}

	elapsed := now.Sub(state.SongStartedAt)

	// Advance whenever elapsed >= 15 s. This covers three cases:
	//   1. Natural end: FFmpeg finished the song (~elapsed ≈ duration).
	//   2. Crash/restart mid-song: elapsed reflects time since the song
	//      started before the crash — skip to the next song instead of
	//      replaying from the beginning.
	//   3. DurationSecs slightly too long: FFmpeg finishes a few seconds
	//      before elapsed reaches duration; still advances.
	// The only time we do NOT advance is when elapsed < 15 s, which means
	// tick() just handled this transition moments ago — returning the song
	// tick() already queued rather than double-advancing.
	if state.CurrentSongID == 0 || elapsed >= 15*time.Second {
		if state.NextSongID != nil {
			var nextSong db.Song
			if err := s.db.First(&nextSong, *state.NextSongID).Error; err != nil {
				return s.startFreshURL(ctx, currentBlock, now)
			}
			if state.CurrentSongID != 0 {
				s.db.Create(&db.PlayHistory{SongID: state.CurrentSongID, PlayedAt: now})
			}
			state.CurrentSong = nextSong
			state.CurrentSongID = nextSong.ID
			state.SongStartedAt = now
			state.NextSongID = nil
			state.NextSong = nil
			state.CurrentBlockID = currentBlock.ID
			s.db.Save(&state)
			dur := time.Duration(nextSong.DurationSecs) * time.Second
			slog.Info("now playing", "song", nextSong.Title, "artist", nextSong.Artist, "block", currentBlock.Name, "duration", dur.Round(time.Second))
			s.writeNowPlaying(nextSong, currentBlock.Name, s.consumeNextReason())
		} else {
			// Record current song as played before picking a fresh one — otherwise
			// pickSong's cycle-reset exclusion can't see it and may re-pick the same song.
			if state.CurrentSongID != 0 {
				s.db.Create(&db.PlayHistory{SongID: state.CurrentSongID, PlayedAt: now})
			}
			return s.startFreshURL(ctx, currentBlock, now)
		}
	}

	// Reset timing so the scheduler stays in sync with this FFmpeg process start.
	// NextURL is called once per song at FFmpeg startup; without this, a restart
	// mid-song leaves SongStartedAt stale and cascades into wrong advance timing.
	state.SongStartedAt = now
	state.NextSongID = nil
	if err := s.db.Save(&state).Error; err != nil {
		slog.Error("reset SongStartedAt", "err", err)
	}
	slog.Info("queuing to FFmpeg", "song", state.CurrentSong.Title, "artist", state.CurrentSong.Artist, "r2_key", state.CurrentSong.R2Key)

	// Use pre-downloaded local file if ready — avoids R2 network startup lag.
	// If the download is still in progress, wait up to 2s before falling back
	// to a presigned URL so a nearly-finished download isn't wasted.
	s.preDL.mu.Lock()
	downloading := s.preDL.songID == state.CurrentSong.ID && s.preDL.path == "" && s.preDL.done != nil
	doneCh := s.preDL.done
	s.preDL.mu.Unlock()
	if downloading {
		select {
		case <-doneCh:
		case <-time.After(2 * time.Second):
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	if local := s.consumePreDownload(state.CurrentSong.ID); local != "" {
		slog.Info("using pre-downloaded file", "path", local)
		return local, nil
	}

	return r2.PresignURL(ctx, s.presign, s.bucket, state.CurrentSong.R2Key)
}

func (s *Scheduler) startFreshURL(ctx context.Context, blk *db.Block, now time.Time) (string, error) {
	song, err := s.pickSong(blk.ID)
	if err != nil {
		slog.Warn("no songs in block — playing fallback", "block", blk.Name)
		if saveErr := s.saveFallbackState(blk.ID, now); saveErr != nil {
			slog.Error("saveFallbackState", "err", saveErr)
		}
		return r2.PresignURL(ctx, s.presign, s.bucket, s.fallback)
	}

	dur := time.Duration(song.DurationSecs) * time.Second
	slog.Info("now playing", "song", song.Title, "artist", song.Artist, "block", blk.Name, "duration", dur.Round(time.Second))
	if saveErr := s.saveState(blk.ID, song.ID, now); saveErr != nil {
		slog.Error("saveState", "err", saveErr)
	}
	s.writeNowPlaying(*song, blk.Name, "")
	return r2.PresignURL(ctx, s.presign, s.bucket, song.R2Key)
}

func (s *Scheduler) tick(ctx context.Context) error {
	var state db.StreamState
	if err := s.db.Preload("CurrentSong").Preload("NextSong").First(&state, 1).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		return err
	}

	now := time.Now()
	elapsed := now.Sub(state.SongStartedAt)

	currentBlock, err := block.Current(s.db, now)
	if err != nil {
		return err
	}

	if currentBlock.Name != s.lastBlockName {
		slog.Info("block changed", "from", s.lastBlockName, "to", currentBlock.Name, "off_hours", currentBlock.IsOffHours)
		s.lastBlockName = currentBlock.Name
	}

	// Skip requested via CLI — kill current FFmpeg and clear the flag
	if state.SkipRequested {
		slog.Info("skip requested — interrupting current song")
		if state.CurrentSongID != 0 {
			s.db.Create(&db.PlayHistory{SongID: state.CurrentSongID, PlayedAt: now})
		}
		state.SkipRequested = false
		state.SongStartedAt = time.Time{}
		state.NextSongID = nil
		if err := s.db.Save(&state).Error; err != nil {
			return err
		}
		select {
		case s.skipCh <- struct{}{}:
		default:
		}
		return nil
	}

	// Fallback mode
	if state.CurrentSongID == 0 {
		s.emitHeartbeat(now, heartbeatFallback{
			file:    s.fallback,
			block:   currentBlock.Name,
			elapsed: elapsed,
			requeue: 45*time.Minute - elapsed,
		})
		return nil
	}

	remaining := time.Duration(state.CurrentSong.DurationSecs)*time.Second - elapsed

	s.emitHeartbeat(now, heartbeatSong{
		song:      state.CurrentSong.Title,
		artist:    state.CurrentSong.Artist,
		block:     currentBlock.Name,
		elapsed:   elapsed,
		remaining: remaining,
		next:      state.NextSong,
	})

	if currentBlock.IsOffHours {
		return nil
	}

	// Pre-pick next song as soon as the current one starts playing.
	// This gives the full song duration as lead time — critical for short songs
	// where a 30s window would leave no room for the agent + pre-download.
	if state.NextSongID == nil {
		s.startPickNext(currentBlock, state.CurrentSongID)
	}

	// Pre-warm: start FFmpeg B ~15s early so it has segments ready when A exits.
	// Only fires once per song (tracked by preWarmForSongID) and only when the
	// pre-downloaded file is already on disk.
	if s.preWarmForSongID != state.CurrentSongID && remaining > 0 && remaining <= 15*time.Second && state.NextSongID != nil {
		if path := s.peekPreDownload(*state.NextSongID); path != "" {
			s.preWarmForSongID = state.CurrentSongID
			select {
			case s.preWarmCh <- path:
				slog.Info("pre-warm: starting next ffmpeg early", "song_id", *state.NextSongID, "remaining", remaining.Round(time.Second))
			default:
			}
		}
	}

	// Update current song in DB when it's done (NextURL also does this, but keeping
	// DB in sync helps heartbeats show the right song)
	if remaining <= 0 && state.NextSongID != nil {
		s.db.Create(&db.PlayHistory{SongID: state.CurrentSongID, PlayedAt: now})
		var nextSong db.Song
		s.db.First(&nextSong, *state.NextSongID)
		state.CurrentSong = nextSong // keep association in sync so GORM doesn't derive FK from stale object
		state.CurrentSongID = nextSong.ID
		state.SongStartedAt = now
		state.NextSongID = nil
		state.NextSong = nil
		state.CurrentBlockID = currentBlock.ID
		if err := s.db.Save(&state).Error; err != nil {
			return err
		}
		dur := time.Duration(nextSong.DurationSecs) * time.Second
		slog.Info("now playing", "song", nextSong.Title, "artist", nextSong.Artist, "block", currentBlock.Name, "duration", dur.Round(time.Second))
		s.writeNowPlaying(nextSong, currentBlock.Name, s.consumeNextReason())
	}

	return nil
}

type heartbeatFallback struct {
	file    string
	block   string
	elapsed time.Duration
	requeue time.Duration
}

type heartbeatSong struct {
	song      string
	artist    string
	block     string
	elapsed   time.Duration
	remaining time.Duration
	next      *db.Song
}

func (s *Scheduler) emitHeartbeat(now time.Time, info any) {
	if now.Sub(s.lastHeartbeat) < 60*time.Second {
		return
	}
	s.lastHeartbeat = now

	switch h := info.(type) {
	case heartbeatFallback:
		requeue := h.requeue
		if requeue < 0 {
			requeue = 0
		}
		slog.Info("stream status",
			"mode", "fallback",
			"file", h.file,
			"block", h.block,
			"elapsed", h.elapsed.Round(time.Second),
			"next_requeue_in", requeue.Round(time.Second),
		)
	case heartbeatSong:
		remaining := h.remaining
		if remaining < 0 {
			remaining = 0
		}
		args := []any{
			"mode", "song",
			"song", h.song,
			"artist", h.artist,
			"block", h.block,
			"elapsed", h.elapsed.Round(time.Second),
			"remaining", remaining.Round(time.Second),
		}
		if h.next != nil {
			args = append(args, "next", h.next.Title, "next_artist", h.next.Artist)
		}
		slog.Info("stream status", args...)
	}
}

// startPickNext selects the next song in the background (agent if available,
// else weightedPick) and writes NextSongID to DB, then starts the pre-download.
// The pickInFlight flag prevents duplicate goroutines across consecutive ticks.
// forSongID is the CurrentSongID at the time of the call; the goroutine aborts
// if the song has already advanced by the time it tries to commit.
func (s *Scheduler) startPickNext(blk *db.Block, forSongID uint) {
	if !s.pickInFlight.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer s.pickInFlight.Store(false)

		var song *db.Song
		if s.agent != nil {
			aCtx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			defer cancel()
			if id, agentReason, err := s.agent.PickNext(aCtx, blk, s.db); err == nil {
				var s2 db.Song
				if s.db.First(&s2, id).Error == nil {
					song = &s2
					slog.Info("agent picked", "song", s2.Title, "artist", s2.Artist)
					s.preDL.mu.Lock()
					s.preDL.reason = agentReason
					s.preDL.mu.Unlock()
				} else {
					slog.Warn("agent returned unknown song_id, falling back", "id", id)
				}
			} else {
				slog.Warn("agent pick failed, falling back", "err", err)
			}
		}

		if song == nil {
			var err error
			song, err = s.pickSong(blk.ID)
			if err != nil {
				slog.Warn("block exhausted — fallback will play next", "block", blk.Name)
				return
			}
		}

		// Re-read state from DB; NextURL may have already set NextSongID or
		// advanced to a different song while the agent was thinking.
		var state db.StreamState
		if err := s.db.First(&state, 1).Error; err != nil {
			return
		}
		if state.NextSongID != nil {
			return
		}
		if state.CurrentSongID != forSongID {
			slog.Warn("discarding stale agent pick — song already advanced", "picked_for", forSongID, "current", state.CurrentSongID)
			return
		}
		state.NextSongID = &song.ID
		if err := s.db.Save(&state).Error; err != nil {
			slog.Error("startPickNext save state", "err", err)
			return
		}
		slog.Info("next up", "song", song.Title, "artist", song.Artist)
		s.startPreDownload(context.Background(), song.ID, song.R2Key)
	}()
}

// startPreDownload downloads r2Key to a temp file in the background.
// If a previous download for a different song is pending, it's abandoned.
func (s *Scheduler) startPreDownload(ctx context.Context, songID uint, r2Key string) {
	s.preDL.mu.Lock()
	defer s.preDL.mu.Unlock()

	// Already downloading this song
	if s.preDL.songID == songID && s.preDL.done != nil {
		return
	}

	// Clean up previous temp file if any
	if s.preDL.path != "" {
		os.Remove(s.preDL.path)
		s.preDL.path = ""
	}

	done := make(chan struct{})
	s.preDL.songID = songID
	s.preDL.done = done
	s.preDL.path = ""

	go func() {
		defer close(done)
		dest := fmt.Sprintf("/tmp/samecompany-next-%d.mp4", songID)
		slog.Info("pre-downloading next song", "r2_key", r2Key, "dest", dest)
		if err := r2.Download(ctx, s.s3c, s.bucket, r2Key, dest); err != nil {
			slog.Error("pre-download failed — will use R2 URL instead", "err", err)
			return
		}
		s.preDL.mu.Lock()
		if s.preDL.songID == songID { // still the same song
			s.preDL.path = dest
		} else {
			os.Remove(dest) // song changed while we were downloading
		}
		s.preDL.mu.Unlock()
		slog.Info("pre-download complete", "r2_key", r2Key)
	}()
}

// peekPreDownload returns the pre-downloaded path for songID without consuming it.
// Returns "" if the download is not yet complete.
func (s *Scheduler) peekPreDownload(songID uint) string {
	s.preDL.mu.Lock()
	defer s.preDL.mu.Unlock()
	if s.preDL.songID == songID && s.preDL.path != "" {
		return s.preDL.path
	}
	return ""
}

// consumePreDownload returns the pre-downloaded local file path for songID
// and clears it. Returns "" if not ready, triggering R2 URL fallback.
func (s *Scheduler) consumePreDownload(songID uint) string {
	s.preDL.mu.Lock()
	defer s.preDL.mu.Unlock()
	if s.preDL.songID != songID || s.preDL.path == "" {
		return ""
	}
	path := s.preDL.path
	s.preDL.path = ""
	s.preDL.songID = 0
	s.preDL.done = nil
	return path
}

func (s *Scheduler) pickSong(blockID uint) (*db.Song, error) {
	// Count how many songs are in this block
	var total int64
	s.db.Table("block_songs").Where("block_id = ?", blockID).Count(&total)
	if total == 0 {
		return nil, fmt.Errorf("no songs in block %d", blockID)
	}

	// Exclude the last (total-1) songs played from this block so we cycle
	// through all songs before any repeats.
	exclude := int(total) - 1
	songs, err := s.eligibleSongs(blockID, exclude)
	if err != nil {
		return nil, err
	}
	if len(songs) == 0 {
		// Whole cycle done — restart but exclude the last played song so the
		// same track never plays twice in a row across a cycle boundary.
		songs, err = s.eligibleSongs(blockID, 1)
		if err != nil {
			return nil, err
		}
		if len(songs) == 0 {
			// Only one song in the block — no choice but to repeat it
			songs, err = s.eligibleSongs(blockID, 0)
			if err != nil {
				return nil, err
			}
		}
	}
	if len(songs) == 0 {
		return nil, fmt.Errorf("no songs available for block %d", blockID)
	}
	picked := weightedPick(songs)
	return &picked.song, nil
}

// eligibleSongs returns songs in blockID excluding the last `excludeN` played ones.
// Pass 0 to skip exclusion entirely (full cycle reset).
func (s *Scheduler) eligibleSongs(blockID uint, excludeN int) ([]songWithWeight, error) {
	var recentIDs []uint
	if excludeN > 0 {
		s.db.Model(&db.PlayHistory{}).
			Select("song_id").
			Order("played_at desc").
			Limit(excludeN).
			Pluck("song_id", &recentIDs)
	}

	var rows []struct {
		SongID uint
		Weight int
	}
	query := s.db.Table("block_songs").
		Select("song_id, weight").
		Where("block_id = ?", blockID)
	if len(recentIDs) > 0 {
		query = query.Where("song_id NOT IN ?", recentIDs)
	}
	if err := query.Scan(&rows).Error; err != nil {
		return nil, err
	}

	var result []songWithWeight
	for _, row := range rows {
		var song db.Song
		if err := s.db.First(&song, row.SongID).Error; err != nil {
			continue
		}
		result = append(result, songWithWeight{song: song, weight: row.Weight})
	}
	return result, nil
}

func weightedPick(songs []songWithWeight) songWithWeight {
	total := 0
	for _, s := range songs {
		total += s.weight
	}
	r := rand.Intn(total)
	for _, s := range songs {
		r -= s.weight
		if r < 0 {
			return s
		}
	}
	return songs[len(songs)-1]
}

func (s *Scheduler) saveState(blockID, songID uint, startedAt time.Time) error {
	return s.db.Save(&db.StreamState{
		ID:             1,
		CurrentBlockID: blockID,
		CurrentSongID:  songID,
		SongStartedAt:  startedAt,
	}).Error
}

func (s *Scheduler) saveFallbackState(blockID uint, startedAt time.Time) error {
	return s.db.Save(&db.StreamState{
		ID:             1,
		CurrentBlockID: blockID,
		CurrentSongID:  0,
		SongStartedAt:  startedAt,
	}).Error
}
