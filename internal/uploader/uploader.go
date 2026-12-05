package uploader

import (
	"bufio"
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Config controls the uploader's behaviour. All fields are required unless noted.
type Config struct {
	// HLSDir is where FFmpeg writes .ts and playlist.m3u8 locally.
	HLSDir string
	// Bucket is the R2 bucket name.
	Bucket string
	// Prefix is the R2 key prefix for all HLS objects, e.g. "hls/".
	// Must end with "/".
	Prefix string
	// WindowSize is the -hls_list_size value passed to FFmpeg.
	// Used to calculate the grace period before R2 segment deletion.
	WindowSize int
	// RetainExtra is how many extra segments to keep in R2 beyond the window
	// to cover players still holding an older playlist.
	RetainExtra int
	// SegmentSeconds is the -hls_time value passed to FFmpeg (default 6).
	// Used to compute the R2 deletion grace period accurately.
	SegmentSeconds int
	// RetryMax is the maximum number of PUT attempts per object (default 3).
	RetryMax int
	// RetryDelay is the base delay for exponential backoff (default 1s).
	RetryDelay time.Duration
}

func (c *Config) setDefaults() {
	if c.RetryMax == 0 {
		c.RetryMax = 3
	}
	if c.RetryDelay == 0 {
		c.RetryDelay = time.Second
	}
	if c.WindowSize == 0 {
		c.WindowSize = 10
	}
	if c.RetainExtra == 0 {
		c.RetainExtra = 3
	}
	if c.SegmentSeconds == 0 {
		c.SegmentSeconds = 6
	}
}

// Uploader watches the local HLS directory for new segments produced by FFmpeg
// and mirrors them to R2. It guarantees that the R2 playlist.m3u8 is only
// updated after the segments it references have been confirmed in R2.
type Uploader struct {
	cfg Config
	s3c *s3.Client

	mu          sync.Mutex
	seenLocal   map[string]bool    // .ts filenames seen on local disk
	uploadedSeq []string           // segment names uploaded to R2, in order
	deleteAt    map[string]time.Time // segment name → earliest R2 deletion time

	// metrics
	lastUploadLatency time.Duration
	uploadErrors      int
	lastSegmentAt     time.Time

}

func New(cfg Config, s3c *s3.Client) *Uploader {
	cfg.setDefaults()
	return &Uploader{
		cfg:       cfg,
		s3c:       s3c,
		seenLocal: make(map[string]bool),
		deleteAt:  make(map[string]time.Time),
	}
}

// Run polls the HLS directory every 500ms, uploading new segments and updating
// the R2 playlist after each confirmed segment upload. It also runs R2 cleanup
// every 5s to delete expired segments. Blocks until ctx is cancelled.
func (u *Uploader) Run(ctx context.Context) {
	pollTicker := time.NewTicker(500 * time.Millisecond)
	defer pollTicker.Stop()
	cleanTicker := time.NewTicker(5 * time.Second)
	defer cleanTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			u.shutdown(context.Background())
			return
		case <-pollTicker.C:
			u.poll(ctx)
		case <-cleanTicker.C:
			u.cleanR2(ctx)
		}
	}
}

// Metrics returns current uploader health data for the /healthz endpoint.
func (u *Uploader) Metrics() (uploadErrors int, lastSegmentAge time.Duration, queueDepth int) {
	u.mu.Lock()
	defer u.mu.Unlock()
	errors := u.uploadErrors
	var age time.Duration
	if !u.lastSegmentAt.IsZero() {
		age = time.Since(u.lastSegmentAt)
	}
	pending := 0
	for _, deadline := range u.deleteAt {
		if deadline.IsZero() {
			pending++
		}
	}
	return errors, age, len(u.uploadedSeq)
}

func (u *Uploader) poll(ctx context.Context) {
	entries, err := os.ReadDir(u.cfg.HLSDir)
	if err != nil {
		slog.Warn("uploader: readdir failed", "dir", u.cfg.HLSDir, "err", err)
		return
	}

	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".ts") {
			continue
		}
		u.mu.Lock()
		seen := u.seenLocal[name]
		u.mu.Unlock()
		if seen {
			continue
		}

		start := time.Now()
		if err := u.uploadSegment(ctx, name); err != nil {
			slog.Error("uploader: segment upload failed", "seg", name, "err", err)
			u.mu.Lock()
			u.uploadErrors++
			u.mu.Unlock()
			continue
		}

		u.mu.Lock()
		u.seenLocal[name] = true
		u.uploadedSeq = append(u.uploadedSeq, name)
		u.lastUploadLatency = time.Since(start)
		u.lastSegmentAt = time.Now()
		u.mu.Unlock()

		slog.Debug("uploader: segment uploaded", "seg", name, "latency", time.Since(start).Round(time.Millisecond))

		// Upload playlist only after the segment is confirmed in R2.
		if err := u.uploadPlaylist(ctx); err != nil {
			slog.Warn("uploader: playlist upload failed", "err", err)
		}

		u.scheduleExpiredSegments()
	}

}

func (u *Uploader) uploadSegment(ctx context.Context, name string) error {
	path := filepath.Join(u.cfg.HLSDir, name)
	return u.putObject(ctx, path, u.cfg.Prefix+name, "video/MP2T", "public, max-age=31536000, immutable")
}

// uploadPlaylist reads the local playlist and uploads it to R2 — but only if
// every segment it references has already been confirmed in R2. If the playlist
// contains a segment not yet uploaded (race: FFmpeg wrote the next segment and
// updated playlist.m3u8 before we could upload it), we skip this cycle. The
// next poll (500ms later) will retry after uploading the missing segment.
func (u *Uploader) uploadPlaylist(ctx context.Context) error {
	path := filepath.Join(u.cfg.HLSDir, "playlist.m3u8")
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}

	u.mu.Lock()
	for _, seg := range playlistSegments(data) {
		if !u.seenLocal[seg] {
			u.mu.Unlock()
			slog.Debug("uploader: playlist references unconfirmed segment, deferring", "seg", seg)
			return nil
		}
	}
	u.mu.Unlock()

	r := bytes.NewReader(data)
	_, err = u.s3c.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(u.cfg.Bucket),
		Key:           aws.String(u.cfg.Prefix + "playlist.m3u8"),
		Body:          r,
		ContentLength: aws.Int64(int64(len(data))),
		ContentType:   aws.String("application/vnd.apple.mpegurl"),
		CacheControl:  aws.String("public, max-age=2, s-maxage=2"),
	})
	return err
}

// playlistSegments returns the basename of every .ts segment in a playlist.
func playlistSegments(data []byte) []string {
	var segs []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasSuffix(line, ".ts") {
			segs = append(segs, filepath.Base(line))
		}
	}
	return segs
}

// putObject uploads a local file to R2 with retries and exponential backoff.
func (u *Uploader) putObject(ctx context.Context, localPath, r2Key, contentType, cacheControl string) error {
	f, err := os.Open(localPath)
	if err != nil {
		return err
	}
	defer f.Close()

	var lastErr error
	for attempt := 0; attempt < u.cfg.RetryMax; attempt++ {
		if attempt > 0 {
			if _, err := f.Seek(0, 0); err != nil {
				return err
			}
			delay := u.cfg.RetryDelay * time.Duration(1<<uint(attempt-1))
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
			slog.Warn("uploader: retrying PUT", "key", r2Key, "attempt", attempt+1)
		}

		_, lastErr = u.s3c.PutObject(ctx, &s3.PutObjectInput{
			Bucket:       aws.String(u.cfg.Bucket),
			Key:          aws.String(r2Key),
			Body:         f,
			ContentType:  aws.String(contentType),
			CacheControl: aws.String(cacheControl),
		})
		if lastErr == nil {
			return nil
		}
	}
	return lastErr
}

// scheduleExpiredSegments marks segments that have left the current playlist window
// for deletion from R2 after the safety grace period.
func (u *Uploader) scheduleExpiredSegments() {
	current := u.currentPlaylistSegments()
	if len(current) == 0 {
		return
	}

	// Keep each segment in R2 for (window + extra) full segment durations after
	// it leaves the playlist, plus 60s safety margin for slow/buffering clients.
	// Example with defaults: (10+3)*6 + 60 = 138s grace → ~3 min total R2 life.
	grace := time.Duration(u.cfg.WindowSize+u.cfg.RetainExtra)*time.Duration(u.cfg.SegmentSeconds)*time.Second + 60*time.Second

	u.mu.Lock()
	defer u.mu.Unlock()
	for _, seg := range u.uploadedSeq {
		if _, inPlaylist := current[seg]; inPlaylist {
			continue
		}
		if _, already := u.deleteAt[seg]; !already {
			u.deleteAt[seg] = time.Now().Add(grace)
		}
	}
}

// currentPlaylistSegments parses the local playlist and returns a set of segment basenames.
func (u *Uploader) currentPlaylistSegments() map[string]struct{} {
	path := filepath.Join(u.cfg.HLSDir, "playlist.m3u8")
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()

	result := make(map[string]struct{})
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if strings.HasSuffix(line, ".ts") {
			result[filepath.Base(line)] = struct{}{}
		}
	}
	return result
}

// cleanR2 deletes from R2 any segments whose grace period has elapsed.
func (u *Uploader) cleanR2(ctx context.Context) {
	u.mu.Lock()
	var toDelete []string
	for seg, deadline := range u.deleteAt {
		if time.Now().After(deadline) {
			toDelete = append(toDelete, seg)
		}
	}
	u.mu.Unlock()

	for _, seg := range toDelete {
		_, err := u.s3c.DeleteObject(ctx, &s3.DeleteObjectInput{
			Bucket: aws.String(u.cfg.Bucket),
			Key:    aws.String(u.cfg.Prefix + seg),
		})
		if err != nil {
			slog.Warn("uploader: R2 delete failed", "seg", seg, "err", err)
			continue
		}
		slog.Debug("uploader: deleted old segment from R2", "seg", seg)

		u.mu.Lock()
		delete(u.deleteAt, seg)
		// Prune from uploadedSeq to keep it bounded.
		for i, s := range u.uploadedSeq {
			if s == seg {
				u.uploadedSeq = append(u.uploadedSeq[:i], u.uploadedSeq[i+1:]...)
				break
			}
		}
		delete(u.seenLocal, seg)
		u.mu.Unlock()
	}
}

// shutdown is intentionally a no-op: the last R2 playlist and segments uploaded
// during normal operation are consistent (playlist only references confirmed R2
// segments). Uploading a new playlist on shutdown would reference segments whose
// uploads were just canceled by ctx, causing 404s for active players.
// R2 lifecycle rules handle cleanup of orphaned segments from previous runs.
func (u *Uploader) shutdown(_ context.Context) {
	slog.Info("uploader: shutdown — leaving R2 state intact for new instance")
}
