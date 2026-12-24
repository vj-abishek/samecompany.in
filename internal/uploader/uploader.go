package uploader

import (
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

// Config controls the uploader's behaviour.
type Config struct {
	// HLSDir is where FFmpeg writes .ts and playlist.m3u8 locally.
	HLSDir string
	// Bucket is the R2 bucket name.
	Bucket string
	// Prefix is the R2 key prefix for all HLS objects, e.g. "hls/".
	// Must end with "/".
	Prefix string
	// PublicBase is the public HTTPS base URL for the HLS bucket (e.g. https://cdn.samecompany.in/hls).
	// When set, segment URLs in the uploaded playlist are rewritten to absolute URLs
	// so devices like Amazon Echo that don't resolve relative HLS paths can play the stream.
	PublicBase string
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
}

// Uploader watches the local HLS directory for new segments produced by FFmpeg
// and mirrors them to R2. Segment cleanup is handled by R2 lifecycle rules (1-day TTL).
type Uploader struct {
	cfg Config
	s3c *s3.Client

	mu                  sync.Mutex
	seenLocal           map[string]bool
	discontinuityBefore map[string]bool // segments that need #EXT-X-DISCONTINUITY prepended

	// metrics
	lastUploadLatency time.Duration
	uploadErrors      int
	lastSegmentAt     time.Time
}

func New(cfg Config, s3c *s3.Client) *Uploader {
	cfg.setDefaults()
	return &Uploader{
		cfg:                 cfg,
		s3c:                 s3c,
		seenLocal:           make(map[string]bool),
		discontinuityBefore: make(map[string]bool),
	}
}

// MarkDiscontinuityBefore tells the uploader to inject #EXT-X-DISCONTINUITY
// before segName in the R2 playlist. Called when FFmpeg B starts early so
// players handle the PTS reset cleanly instead of rebuffering.
func (u *Uploader) MarkDiscontinuityBefore(segName string) {
	u.mu.Lock()
	u.discontinuityBefore[segName] = true
	u.mu.Unlock()
}

// Run polls the HLS directory every 500ms, uploading new segments and updating
// the R2 playlist after each confirmed segment upload. Blocks until ctx is cancelled.
// Shutdown is a no-op: R2 lifecycle rules (1-day TTL on hls/seg* prefix) handle cleanup.
func (u *Uploader) Run(ctx context.Context) {
	pollTicker := time.NewTicker(500 * time.Millisecond)
	defer pollTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-pollTicker.C:
			u.poll(ctx)
		}
	}
}

// Metrics returns current uploader health data.
func (u *Uploader) Metrics() (uploadErrors int, lastSegmentAge time.Duration) {
	u.mu.Lock()
	defer u.mu.Unlock()
	var age time.Duration
	if !u.lastSegmentAt.IsZero() {
		age = time.Since(u.lastSegmentAt)
	}
	return u.uploadErrors, age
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
		u.lastUploadLatency = time.Since(start)
		u.lastSegmentAt = time.Now()
		u.mu.Unlock()

		slog.Debug("uploader: segment uploaded", "seg", name, "latency", time.Since(start).Round(time.Millisecond))

		// Upload playlist only after the segment is confirmed in R2.
		if err := u.uploadPlaylist(ctx); err != nil {
			slog.Warn("uploader: playlist upload failed", "err", err)
		}
	}
}

func (u *Uploader) uploadSegment(ctx context.Context, name string) error {
	path := filepath.Join(u.cfg.HLSDir, name)
	return u.putFile(ctx, path, u.cfg.Prefix+name, "video/MP2T", "public, max-age=31536000, immutable")
}

// uploadPlaylist reads the local playlist, injects #EXT-X-DISCONTINUITY tags for
// song transitions, and uploads the modified content to R2. The local file is
// never touched so FFmpeg keeps appending to it cleanly.
func (u *Uploader) uploadPlaylist(ctx context.Context) error {
	path := filepath.Join(u.cfg.HLSDir, "playlist.m3u8")
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}

	u.mu.Lock()
	markers := u.discontinuityBefore
	u.mu.Unlock()

	if len(markers) > 0 {
		data = injectDiscontinuity(data, markers)
	}

	// Rewrite relative segment URLs to absolute so devices like Amazon Echo
	// that don't resolve relative HLS paths can play the stream.
	if u.cfg.PublicBase != "" {
		data = rewriteSegmentURLs(data, strings.TrimRight(u.cfg.PublicBase, "/")+"/")
	}

	return u.putBytes(ctx, data, u.cfg.Prefix+"playlist.m3u8", "application/vnd.apple.mpegurl", "public, max-age=2, s-maxage=2")
}

// rewriteSegmentURLs prefixes bare segment filenames (no scheme) with base.
func rewriteSegmentURLs(data []byte, base string) []byte {
	lines := strings.Split(string(data), "\n")
	for i, line := range lines {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "#") && !strings.Contains(line, "://") {
			lines[i] = base + line
		}
	}
	return []byte(strings.Join(lines, "\n"))
}

// injectDiscontinuity inserts #EXT-X-DISCONTINUITY before each marked segment line.
func injectDiscontinuity(data []byte, markers map[string]bool) []byte {
	lines := strings.Split(string(data), "\n")
	out := make([]string, 0, len(lines)+len(markers))
	for _, line := range lines {
		if markers[filepath.Base(strings.TrimSpace(line))] {
			out = append(out, "#EXT-X-DISCONTINUITY")
		}
		out = append(out, line)
	}
	return []byte(strings.Join(out, "\n"))
}

func (u *Uploader) putFile(ctx context.Context, localPath, r2Key, contentType, cacheControl string) error {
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

func (u *Uploader) putBytes(ctx context.Context, data []byte, r2Key, contentType, cacheControl string) error {
	var lastErr error
	for attempt := 0; attempt < u.cfg.RetryMax; attempt++ {
		if attempt > 0 {
			delay := u.cfg.RetryDelay * time.Duration(1<<uint(attempt-1))
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
			slog.Warn("uploader: retrying PUT", "key", r2Key, "attempt", attempt+1)
		}
		_, lastErr = u.s3c.PutObject(ctx, &s3.PutObjectInput{
			Bucket:        aws.String(u.cfg.Bucket),
			Key:           aws.String(r2Key),
			Body:          bytes.NewReader(data),
			ContentType:   aws.String(contentType),
			CacheControl:  aws.String(cacheControl),
			ContentLength: aws.Int64(int64(len(data))),
		})
		if lastErr == nil {
			return nil
		}
	}
	return lastErr
}
