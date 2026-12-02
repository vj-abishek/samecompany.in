package processor

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"syscall"
	"time"
)

type FFmpeg struct {
	fifoPath  string
	hlsDir    string
	restartCh chan struct{}
}

func New(fifoPath, hlsDir string) *FFmpeg {
	return &FFmpeg{
		fifoPath:  fifoPath,
		hlsDir:    hlsDir,
		restartCh: make(chan struct{}, 1),
	}
}

// RestartNotify returns a channel that fires before each FFmpeg restart.
// The scheduler uses this to re-send the ffconcat header on the new FIFO.
func (f *FFmpeg) RestartNotify() <-chan struct{} {
	return f.restartCh
}

func (f *FFmpeg) CreateFIFO() error {
	if err := os.Remove(f.fifoPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	return syscall.Mkfifo(f.fifoPath, 0600)
}

func (f *FFmpeg) Run(ctx context.Context) {
	if err := os.MkdirAll(f.hlsDir, 0755); err != nil {
		slog.Error("failed to create hls dir", "err", err)
		return
	}

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		slog.Info("starting ffmpeg")
		cmd := exec.CommandContext(ctx,
			"ffmpeg",
			"-loglevel", "info",    // show input/output info and errors; default "warning" hides too much
			"-re",                   // read input at native playback rate
			"-protocol_whitelist", "file,http,https,tcp,tls,crypto",
			"-f", "concat",
			"-safe", "0",
			"-i", f.fifoPath,
			"-vn",                   // drop video — audio-only radio stream, no need for H.264 overhead
			"-c:a", "copy",          // audio is already AAC 128k from ingest, copy without re-encoding
			"-f", "hls",
			"-hls_time", "6",
			"-hls_list_size", "10",
			"-hls_flags", "delete_segments+append_list",
			"-hls_segment_filename", f.hlsDir+"/seg%03d.ts",
			f.hlsDir+"/playlist.m3u8",
		)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr

		if err := cmd.Run(); err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("ffmpeg exited", "err", err)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}

		// Signal the scheduler to re-init the FIFO before the new instance starts.
		select {
		case f.restartCh <- struct{}{}:
		default:
		}
	}
}
