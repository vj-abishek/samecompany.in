package processor

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

type FFmpeg struct {
	hlsDir string
}

func New(hlsDir string) *FFmpeg {
	return &FFmpeg{hlsDir: hlsDir}
}

// Run loops forever: asks nextURL for the song to play, runs FFmpeg with that URL,
// then immediately asks for the next one. Each FFmpeg invocation plays one song and
// exits naturally; append_list keeps the HLS playlist continuous across invocations.
// skipCh signals Run to kill the current FFmpeg process immediately (skip the song).
func (f *FFmpeg) Run(ctx context.Context, nextURL func(context.Context) (string, error), skipCh <-chan struct{}) {
	if err := os.MkdirAll(f.hlsDir, 0755); err != nil {
		slog.Error("failed to create hls dir", "err", err)
		return
	}

	for {
		if ctx.Err() != nil {
			return
		}

		url, err := nextURL(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("nextURL failed", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			continue
		}

		// Epoch-based start number ensures segments are globally unique and
		// monotonically increasing across FFmpeg restarts. Combined with
		// append_list this keeps the HLS playlist continuous — no gap/buffering
		// between songs.
		startNum := strconv.FormatInt(time.Now().Unix()/2+1, 10)
		slog.Info("starting ffmpeg", "start_number", startNum)
		cmd := f.buildCmd(ctx, url, startNum)

		// Watch for skip signal: send SIGTERM so FFmpeg finishes its current
		// HLS segment cleanly before exiting — no corrupt segments, no buffering.
		// done is closed when FFmpeg exits so the goroutine unblocks even when
		// neither a skip nor a shutdown is pending (natural song end).
		var skipped atomic.Bool
		skipDone := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(skipDone)
			select {
			case <-skipCh:
				skipped.Store(true)
				if cmd.Process != nil {
					slog.Info("skip signal — sending SIGTERM to ffmpeg")
					cmd.Process.Signal(syscall.SIGTERM)
				}
			case <-ctx.Done():
			case <-done:
			}
		}()

		err = cmd.Run()
		close(done)
		<-skipDone
		cleanLocalFile(url)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			if skipped.Load() {
				slog.Info("ffmpeg song skipped gracefully")
				continue
			}
			slog.Error("ffmpeg exited with error", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		} else {
			slog.Info("ffmpeg finished song")
		}
	}
}

func (f *FFmpeg) buildCmd(ctx context.Context, url, startNum string) *exec.Cmd {
	cmd := exec.CommandContext(ctx,
		"ffmpeg",
		"-loglevel", "info",
		// Normalize MP4 edit-list timestamps so PTS always starts at 0.
		// Without this, copied AAC timestamps can jump mid-playlist and
		// cause players to mute briefly at segment boundaries.
		// Note: discardcorrupt is intentionally omitted — it drops valid
		// reference frames on copy pipelines, causing blurry/pixelated video.
		"-fflags", "+genpts",
		"-avoid_negative_ts", "make_zero",
		"-re",
		"-protocol_whitelist", "file,http,https,tcp,tls,crypto",
		"-i", url,
		"-c:v", "copy",
		"-c:a", "copy",
		"-f", "hls",
		"-hls_time", "6",
		"-hls_list_size", "10",
		"-hls_flags", "append_list+delete_segments+independent_segments+omit_endlist+temp_file",
		"-start_number", startNum,
		"-hls_segment_filename", f.hlsDir+"/seg%d.ts",
		f.hlsDir+"/playlist.m3u8",
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Env = ffmpegEnv()
	return cmd
}

// cleanLocalFile removes a pre-downloaded temp file after FFmpeg is done with it.
// Ignores non-local URLs silently.
func cleanLocalFile(path string) {
	if len(path) > 0 && path[0] == '/' {
		os.Remove(path)
	}
}

// ffmpegEnv returns the environment for the ffmpeg subprocess.
// On macOS, Homebrew's OpenSSL doesn't read the system Keychain, so we point it
// at the PEM bundle explicitly. On Linux (Alpine/Fly) ca-certificates installs
// the bundle where OpenSSL already looks, so we leave the env unchanged.
func ffmpegEnv() []string {
	env := os.Environ()
	if os.Getenv("SSL_CERT_FILE") == "" {
		if _, err := os.Stat("/etc/ssl/cert.pem"); err == nil {
			env = append(env, "SSL_CERT_FILE=/etc/ssl/cert.pem")
		}
	}
	return env
}

// WatchSegments logs HLS health every 30s: segment count and playlist existence.
func (f *FFmpeg) WatchSegments(ctx context.Context) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			entries, err := os.ReadDir(f.hlsDir)
			if err != nil {
				slog.Warn("HLS dir unreadable", "dir", f.hlsDir, "err", err)
				continue
			}
			var ts int
			var hasPlaylist bool
			for _, e := range entries {
				switch {
				case strings.HasSuffix(e.Name(), ".ts"):
					ts++
				case e.Name() == "playlist.m3u8":
					hasPlaylist = true
				}
			}
			slog.Info("HLS status", "ts_segments", ts, "playlist", hasPlaylist, "dir", f.hlsDir)
		}
	}
}
