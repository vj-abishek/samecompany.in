package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"gorm.io/gorm"

	"samecompany/internal/block"
	"samecompany/internal/db"
	"samecompany/internal/r2"
)

type Scheduler struct {
	db            *gorm.DB
	presign       *s3.PresignClient
	bucket        string
	fallback      string
	lastHeartbeat time.Time
	lastBlockName string
}

func New(database *gorm.DB, s3c *s3.Client, bucket, fallbackKey string) *Scheduler {
	return &Scheduler{
		db:       database,
		presign:  s3.NewPresignClient(s3c),
		bucket:   bucket,
		fallback: fallbackKey,
	}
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
	duration := time.Duration(state.CurrentSong.DurationSecs) * time.Second

	// Advance to next song if current is done
	if state.CurrentSongID == 0 || elapsed >= duration {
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
		} else {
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

	// Pre-pick next song 30s before current ends (save to DB only — NextURL will queue it)
	if remaining <= 30*time.Second && state.NextSongID == nil {
		next, err := s.pickSong(currentBlock.ID)
		if err != nil {
			slog.Warn("block exhausted — fallback will play next", "block", currentBlock.Name)
			return nil
		}
		state.NextSongID = &next.ID
		if err := s.db.Save(&state).Error; err != nil {
			return err
		}
		slog.Info("next up", "song", next.Title, "artist", next.Artist, "in", remaining.Round(time.Second))
	}

	// Update current song in DB when it's done (NextURL also does this, but keeping
	// DB in sync helps heartbeats show the right song)
	if remaining <= 0 && state.NextSongID != nil {
		s.db.Create(&db.PlayHistory{SongID: state.CurrentSongID, PlayedAt: now})
		var nextSong db.Song
		s.db.First(&nextSong, *state.NextSongID)
		state.CurrentSongID = *state.NextSongID
		state.SongStartedAt = now
		state.NextSongID = nil
		state.NextSong = nil
		state.CurrentBlockID = currentBlock.ID
		if err := s.db.Save(&state).Error; err != nil {
			return err
		}
		dur := time.Duration(nextSong.DurationSecs) * time.Second
		slog.Info("now playing", "song", nextSong.Title, "artist", nextSong.Artist, "block", currentBlock.Name, "duration", dur.Round(time.Second))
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
		// Whole cycle done — start over with no exclusions
		songs, err = s.eligibleSongs(blockID, 0)
		if err != nil {
			return nil, err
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
