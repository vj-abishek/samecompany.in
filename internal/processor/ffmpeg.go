package processor

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"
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
func (f *FFmpeg) Run(ctx context.Context, nextURL func(context.Context) (string, error)) {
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
		startNum := strconv.FormatInt(time.Now().Unix()/6, 10)
		slog.Info("starting ffmpeg", "start_number", startNum)
		cmd := exec.CommandContext(ctx,
			"ffmpeg",
			"-loglevel", "info",
			"-re",
			"-protocol_whitelist", "file,http,https,tcp,tls,crypto",
			"-i", url,
			"-c:v", "copy",
			"-c:a", "copy",
			"-f", "hls",
			"-hls_time", "6",
			"-hls_list_size", "10",
			"-hls_flags", "append_list+delete_segments+independent_segments+omit_endlist",
			"-start_number", startNum,
			"-hls_segment_filename", f.hlsDir+"/seg%d.ts",
			f.hlsDir+"/playlist.m3u8",
		)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		cmd.Env = ffmpegEnv()

		if err := cmd.Run(); err != nil {
			if ctx.Err() != nil {
				return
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

// WatchSegments logs whenever the HLS segment count changes.
func (f *FFmpeg) WatchSegments(ctx context.Context) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	var last int
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			entries, err := os.ReadDir(f.hlsDir)
			if err != nil {
				continue
			}
			var n int
			for _, e := range entries {
				if strings.HasSuffix(e.Name(), ".ts") {
					n++
				}
			}
			if n != last {
				slog.Info("HLS segments written", "ts_files", n)
				last = n
			}
		}
	}
}
