package processor

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type FFmpeg struct {
	hlsDir string
}

func New(hlsDir string) *FFmpeg {
	return &FFmpeg{hlsDir: hlsDir}
}

// Run loops forever playing songs. nextURL supplies each song's URL.
// preWarmCh delivers the next song's local path ~15s early so FFmpeg B
// starts before FFmpeg A exits, eliminating the gap between songs.
// onNewProcess is called with the first segment name of each pre-warmed
// process so the uploader can inject #EXT-X-DISCONTINUITY before it.
// skipCh signals Run to kill the current song immediately.
func (f *FFmpeg) Run(ctx context.Context, nextURL func(context.Context) (string, error), skipCh <-chan struct{}, preWarmCh <-chan string, onNewProcess func(string)) {
	if err := os.MkdirAll(f.hlsDir, 0755); err != nil {
		slog.Error("failed to create hls dir", "err", err)
		return
	}

	type preWarmed struct {
		cmd *exec.Cmd
		url string
	}
	var next *preWarmed

	for {
		if ctx.Err() != nil {
			return
		}

		var url string
		var cmd *exec.Cmd

		if next != nil {
			// B was started early while A was still playing — step into it.
			url = next.url
			cmd = next.cmd
			next = nil
		} else {
			u, err := nextURL(ctx)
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
			url = u
			startNum := time.Now().Unix()/2 + 1
			slog.Info("starting ffmpeg", "start_number", startNum)
			cmd = f.buildCmd(ctx, url, strconv.FormatInt(startNum, 10))
			if err := cmd.Start(); err != nil {
				slog.Error("ffmpeg start failed", "err", err)
				cleanLocalFile(url)
				select {
				case <-ctx.Done():
					return
				case <-time.After(2 * time.Second):
				}
				continue
			}
		}

		waitDone := make(chan error, 1)
		go func() { waitDone <- cmd.Wait() }()

		var skipped bool

	waitLoop:
		for {
			select {
			case <-skipCh:
				skipped = true
				if cmd.Process != nil {
					slog.Info("skip signal — sending SIGTERM to ffmpeg")
					cmd.Process.Signal(syscall.SIGTERM)
				}
				// Kill pre-warmed B too — it hasn't been announced to listeners yet.
				if next != nil {
					next.cmd.Process.Signal(syscall.SIGTERM)
					next.cmd.Wait()
					cleanLocalFile(next.url)
					next = nil
				}
				<-waitDone
				break waitLoop

			case preURL := <-preWarmCh:
				bStartNum := time.Now().Unix()/2 + 1
				bSeg := fmt.Sprintf("seg%d.ts", bStartNum)
				slog.Info("pre-warming next ffmpeg", "start_number", bStartNum)
				bCmd := f.buildCmd(ctx, preURL, strconv.FormatInt(bStartNum, 10))
				if err := bCmd.Start(); err != nil {
					slog.Error("pre-warm ffmpeg start failed", "err", err)
					cleanLocalFile(preURL)
					// A keeps playing; B will start normally after A exits.
					continue
				}
				if onNewProcess != nil {
					onNewProcess(bSeg)
				}
				next = &preWarmed{cmd: bCmd, url: preURL}
				// Keep waiting for A to finish naturally.

			case err := <-waitDone:
				if err != nil && !skipped {
					slog.Error("ffmpeg exited with error", "err", err)
				} else {
					slog.Info("ffmpeg finished song")
				}
				break waitLoop

			case <-ctx.Done():
				if next != nil {
					next.cmd.Process.Signal(syscall.SIGTERM)
					next.cmd.Wait()
					cleanLocalFile(next.url)
				}
				return
			}
		}

		cleanLocalFile(url)
		if ctx.Err() != nil {
			return
		}
		if skipped {
			slog.Info("ffmpeg song skipped gracefully")
			// Error delay only on unexpected exits.
			continue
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
