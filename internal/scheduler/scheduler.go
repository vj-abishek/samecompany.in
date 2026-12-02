package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"gorm.io/gorm"

	"samecompany/internal/block"
	"samecompany/internal/db"
	"samecompany/internal/r2"
)

type Scheduler struct {
	db            *gorm.DB
	s3Client      *s3.Client
	presign       *s3.PresignClient
	bucket        string
	fifo          string
	fallback      string
	fifoW         *os.File // kept open for the lifetime of the scheduler
	lastHeartbeat time.Time
	lastBlockName string
}

func New(database *gorm.DB, s3c *s3.Client, bucket, fifoPath, fallbackKey string) *Scheduler {
	return &Scheduler{
		db:       database,
		s3Client: s3c,
		presign:  s3.NewPresignClient(s3c),
		bucket:   bucket,
		fifo:     fifoPath,
		fallback: fallbackKey,
	}
}

type songWithWeight struct {
	song   db.Song
	weight int
}

func (s *Scheduler) Run(ctx context.Context, restartCh <-chan struct{}) error {
	if err := s.openFIFO(ctx); err != nil {
		return err
	}
	defer s.fifoW.Close()

	if err := s.boot(ctx); err != nil {
		return fmt.Errorf("boot: %w", err)
	}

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
		case <-restartCh:
			if err := s.reinitFIFO(ctx); err != nil {
				slog.Error("fifo reinit error", "err", err)
			}
		}
	}
}

// openFIFO opens the FIFO for writing and writes the ffconcat header.
// It polls with O_NONBLOCK so ctx cancellation is always respected.
func (s *Scheduler) openFIFO(ctx context.Context) error {
	slog.Info("waiting for FFmpeg to open FIFO read end", "path", s.fifo)
	for {
		f, err := os.OpenFile(s.fifo, os.O_WRONLY|syscall.O_NONBLOCK, os.ModeNamedPipe)
		if err == nil {
			s.fifoW = f
			break
		}
		if !errors.Is(err, syscall.ENXIO) {
			return fmt.Errorf("open fifo: %w", err)
		}
		// No reader yet — wait a bit, then retry
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	slog.Info("FIFO open — writing concat header")
	if _, err := fmt.Fprintln(s.fifoW, "ffconcat version 1.0"); err != nil {
		return fmt.Errorf("write fifo header: %w", err)
	}
	return nil
}

// reinitFIFO is called after FFmpeg restarts. It re-opens the FIFO write end,
// re-sends the ffconcat header, and re-queues the current song or fallback.
func (s *Scheduler) reinitFIFO(ctx context.Context) error {
	slog.Info("FFmpeg restarted — re-initializing FIFO")
	s.fifoW.Close()
	s.fifoW = nil

	if err := s.openFIFO(ctx); err != nil {
		return err
	}

	var state db.StreamState
	if err := s.db.Preload("CurrentSong").First(&state, 1).Error; err != nil {
		return s.writeOffHours(ctx)
	}
	if state.CurrentSongID == 0 {
		return s.writeOffHours(ctx)
	}
	url, err := r2.PresignURL(ctx, s.presign, s.bucket, state.CurrentSong.R2Key)
	if err != nil {
		return err
	}
	return s.writeToFIFO(url)
}

func (s *Scheduler) boot(ctx context.Context) error {
	now := time.Now()

	currentBlock, err := block.Current(s.db, now)
	if err != nil {
		return fmt.Errorf("resolve block: %w", err)
	}

	s.lastBlockName = currentBlock.Name
	slog.Info("boot", "block", currentBlock.Name, "off_hours", currentBlock.IsOffHours)

	var state db.StreamState
	stateErr := s.db.Preload("CurrentSong").Preload("CurrentBlock").First(&state, 1).Error

	if stateErr != nil {
		slog.Info("no prior state — starting fresh")
		return s.startFresh(ctx, currentBlock, now)
	}

	if currentBlock.IsOffHours {
		slog.Info("off-hours block active — playing fallback", "file", s.fallback)
		return s.writeOffHours(ctx)
	}

	elapsed := now.Sub(state.SongStartedAt)
	duration := time.Duration(state.CurrentSong.DurationSecs) * time.Second
	remaining := duration - elapsed

	if elapsed < duration {
		slog.Info("resuming song in progress",
			"song", state.CurrentSong.Title,
			"artist", state.CurrentSong.Artist,
			"remaining", remaining.Round(time.Second),
		)
		url, err := r2.PresignURL(ctx, s.presign, s.bucket, state.CurrentSong.R2Key)
		if err != nil {
			return err
		}
		return s.writeToFIFO(url)
	}

	slog.Info("previous song already finished — starting fresh")
	return s.startFresh(ctx, currentBlock, now)
}

func (s *Scheduler) startFresh(ctx context.Context, blk *db.Block, now time.Time) error {
	if blk.IsOffHours {
		slog.Info("playing fallback (off-hours)", "block", blk.Name, "file", s.fallback)
		if err := s.writeOffHours(ctx); err != nil {
			return err
		}
		return s.saveFallbackState(blk.ID, now)
	}

	song, err := s.pickSong(blk.ID)
	if err != nil {
		slog.Warn("no songs in block — playing fallback",
			"block", blk.Name,
			"file", s.fallback,
		)
		if err := s.writeOffHours(ctx); err != nil {
			return err
		}
		return s.saveFallbackState(blk.ID, now)
	}

	dur := time.Duration(song.DurationSecs) * time.Second
	slog.Info("now playing",
		"song", song.Title,
		"artist", song.Artist,
		"block", blk.Name,
		"duration", dur.Round(time.Second),
	)

	url, err := r2.PresignURL(ctx, s.presign, s.bucket, song.R2Key)
	if err != nil {
		return err
	}

	if err := s.writeToFIFO(url); err != nil {
		return err
	}

	return s.saveState(blk.ID, song.ID, now)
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

	// Log block changes
	if currentBlock.Name != s.lastBlockName {
		slog.Info("block changed", "from", s.lastBlockName, "to", currentBlock.Name, "off_hours", currentBlock.IsOffHours)
		s.lastBlockName = currentBlock.Name
	}

	// Fallback mode (CurrentSongID=0)
	if state.CurrentSongID == 0 {
		s.emitHeartbeat(now, heartbeatFallback{
			file:    s.fallback,
			block:   currentBlock.Name,
			elapsed: elapsed,
			requeue: 45*time.Minute - elapsed,
		})

		if elapsed >= 45*time.Minute {
			slog.Info("re-queuing fallback", "file", s.fallback, "block", currentBlock.Name)
			if err := s.writeOffHours(ctx); err != nil {
				return err
			}
			state.SongStartedAt = now
			return s.db.Save(&state).Error
		}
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

	// Pre-pick next song 30s before current ends
	if remaining <= 30*time.Second && state.NextSongID == nil {
		next, err := s.pickSong(currentBlock.ID)
		if err != nil {
			slog.Warn("block exhausted — queuing fallback", "block", currentBlock.Name, "file", s.fallback)
			return s.writeOffHours(ctx)
		}

		url, err := r2.PresignURL(ctx, s.presign, s.bucket, next.R2Key)
		if err != nil {
			return err
		}
		if err := s.writeToFIFO(url); err != nil {
			return err
		}

		state.NextSongID = &next.ID
		if err := s.db.Save(&state).Error; err != nil {
			return err
		}
		slog.Info("next up",
			"song", next.Title,
			"artist", next.Artist,
			"in", remaining.Round(time.Second),
		)
	}

	// Promote next to current when time is up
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
		slog.Info("now playing",
			"song", nextSong.Title,
			"artist", nextSong.Artist,
			"block", currentBlock.Name,
			"duration", dur.Round(time.Second),
		)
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
	songs, err := s.eligibleSongs(blockID, 3*time.Hour)
	if err != nil {
		return nil, err
	}
	if len(songs) == 0 {
		songs, err = s.eligibleSongs(blockID, time.Hour)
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

func (s *Scheduler) eligibleSongs(blockID uint, window time.Duration) ([]songWithWeight, error) {
	cutoff := time.Now().Add(-window)

	var recentIDs []uint
	s.db.Model(&db.PlayHistory{}).
		Where("played_at > ?", cutoff).
		Pluck("song_id", &recentIDs)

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

func (s *Scheduler) writeOffHours(ctx context.Context) error {
	url, err := r2.PresignURL(ctx, s.presign, s.bucket, s.fallback)
	if err != nil {
		return fmt.Errorf("presign fallback %s: %w", s.fallback, err)
	}
	return s.writeToFIFO(url)
}

func (s *Scheduler) writeToFIFO(url string) error {
	_, err := fmt.Fprintf(s.fifoW, "file '%s'\n", url)
	return err
}

func (s *Scheduler) saveState(blockID, songID uint, startedAt time.Time) error {
	return s.db.Save(&db.StreamState{
		ID:             1,
		CurrentBlockID: blockID,
		CurrentSongID:  songID,
		SongStartedAt:  startedAt,
	}).Error
}

// saveFallbackState records that we are playing the fallback video.
// CurrentSongID=0 is the sentinel for fallback mode; tick re-queues every 45 min.
func (s *Scheduler) saveFallbackState(blockID uint, startedAt time.Time) error {
	return s.db.Save(&db.StreamState{
		ID:             1,
		CurrentBlockID: blockID,
		CurrentSongID:  0,
		SongStartedAt:  startedAt,
	}).Error
}
