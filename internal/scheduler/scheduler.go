package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"gorm.io/gorm"

	"samecompany/internal/block"
	"samecompany/internal/db"
	"samecompany/internal/r2"
)

type Scheduler struct {
	db       *gorm.DB
	s3Client *s3.Client
	presign  *s3.PresignClient
	bucket   string
	fifo     string
	fallback string
	fifoW    *os.File // kept open for the lifetime of the scheduler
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

// openFIFO opens the FIFO for writing (blocks until FFmpeg opens the read end)
// and writes the ffconcat header.
func (s *Scheduler) openFIFO(ctx context.Context) error {
	f, err := os.OpenFile(s.fifo, os.O_WRONLY, os.ModeNamedPipe)
	if err != nil {
		return fmt.Errorf("open fifo: %w", err)
	}
	s.fifoW = f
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

	var state db.StreamState
	stateErr := s.db.Preload("CurrentSong").Preload("CurrentBlock").First(&state, 1).Error

	if stateErr != nil {
		// No prior state — start fresh
		return s.startFresh(ctx, currentBlock, now)
	}

	if currentBlock.IsOffHours {
		return s.writeOffHours(ctx)
	}

	elapsed := now.Sub(state.SongStartedAt)
	duration := time.Duration(state.CurrentSong.DurationSecs) * time.Second

	if elapsed < duration {
		// Resume song still in progress
		url, err := r2.PresignURL(ctx, s.presign, s.bucket, state.CurrentSong.R2Key)
		if err != nil {
			return err
		}
		return s.writeToFIFO(url)
	}

	// Song already over — pick fresh
	return s.startFresh(ctx, currentBlock, now)
}

func (s *Scheduler) startFresh(ctx context.Context, blk *db.Block, now time.Time) error {
	if blk.IsOffHours {
		if err := s.writeOffHours(ctx); err != nil {
			return err
		}
		return s.saveFallbackState(blk.ID, now)
	}

	song, err := s.pickSong(blk.ID)
	if err != nil {
		slog.Warn("block exhausted, playing fallback", "block", blk.Name)
		if err := s.writeOffHours(ctx); err != nil {
			return err
		}
		return s.saveFallbackState(blk.ID, now)
	}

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
	if err := s.db.Preload("CurrentSong").First(&state, 1).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil // no state yet — still booting or fallback not yet saved
		}
		return err
	}

	now := time.Now()
	elapsed := now.Sub(state.SongStartedAt)

	// Fallback mode (CurrentSongID=0): re-queue the fallback URL every 45 min
	// so FFmpeg always has a next entry before the current one ends.
	if state.CurrentSongID == 0 {
		if elapsed >= 45*time.Minute {
			slog.Info("re-queuing fallback", "elapsed", elapsed.Round(time.Minute))
			if err := s.writeOffHours(ctx); err != nil {
				return err
			}
			state.SongStartedAt = now
			return s.db.Save(&state).Error
		}
		return nil
	}

	remaining := time.Duration(state.CurrentSong.DurationSecs)*time.Second - elapsed

	currentBlock, err := block.Current(s.db, now)
	if err != nil {
		return err
	}

	if currentBlock.IsOffHours {
		return nil
	}

	// Pre-pick next song 30s before current ends
	if remaining <= 30*time.Second && state.NextSongID == nil {
		next, err := s.pickSong(currentBlock.ID)
		if err != nil {
			// Block exhausted — queue fallback, next tick will retry the block
			slog.Warn("block exhausted, queuing fallback", "block", currentBlock.Name)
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
		slog.Info("queued next song", "title", next.Title, "artist", next.Artist)
	}

	// Promote next to current when time is up
	if remaining <= 0 && state.NextSongID != nil {
		s.db.Create(&db.PlayHistory{SongID: state.CurrentSongID, PlayedAt: now})

		state.CurrentSongID = *state.NextSongID
		state.SongStartedAt = now
		state.NextSongID = nil
		state.NextSong = nil
		state.CurrentBlockID = currentBlock.ID

		if err := s.db.Save(&state).Error; err != nil {
			return err
		}
		slog.Info("promoted next song to current", "song_id", state.CurrentSongID)
	}

	return nil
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
		return err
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
