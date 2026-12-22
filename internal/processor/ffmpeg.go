package processor

import (
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type FFmpeg struct {
	hlsDir  string
	fifoPth string
}

func New(hlsDir string) *FFmpeg {
	return &FFmpeg{
		hlsDir:  hlsDir,
		fifoPth: "/tmp/samecompany-stream.pipe",
	}
}

// Run manages a single persistent main FFmpeg that reads raw PCM from a named
// FIFO pipe and outputs HLS. A feeder loop writes each song's decoded PCM
// bytes into the pipe sequentially — no two FFmpeg processes ever write to
// playlist.m3u8 simultaneously, eliminating the playlist race that caused
// the last few seconds of each song to be cut. Transitions are gapless: the
// main FFmpeg sees one unbroken audio stream and never knows a song changed.
func (f *FFmpeg) Run(ctx context.Context, nextURL func(context.Context) (string, int, error), skipCh <-chan struct{}) {
	if err := os.MkdirAll(f.hlsDir, 0755); err != nil {
		slog.Error("failed to create hls dir", "err", err)
		return
	}

	os.Remove(f.fifoPth)
	if err := syscall.Mkfifo(f.fifoPth, 0600); err != nil {
		slog.Error("mkfifo failed", "path", f.fifoPth, "err", err)
		return
	}
	defer os.Remove(f.fifoPth)

	for {
		if ctx.Err() != nil {
			return
		}

		startNum := time.Now().Unix()/2 + 1
		mainCmd := f.buildMainCmd(ctx, strconv.FormatInt(startNum, 10))
		if err := mainCmd.Start(); err != nil {
			slog.Error("main ffmpeg start failed", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			continue
		}

		mainDone := make(chan error, 1)
		go func() { mainDone <- mainCmd.Wait() }()

		// Opening the write end of a FIFO blocks until the read end is opened.
		// Main FFmpeg opens the read end in its own process concurrently, so both
		// sides unblock together. We do this in a goroutine so a context
		// cancellation can interrupt the open without blocking forever.
		type openResult struct {
			f   *os.File
			err error
		}
		openCh := make(chan openResult, 1)
		go func() {
			fi, err := os.OpenFile(f.fifoPth, os.O_WRONLY, os.ModeNamedPipe)
			openCh <- openResult{fi, err}
		}()

		var fifo *os.File
		select {
		case <-ctx.Done():
			mainCmd.Process.Signal(syscall.SIGTERM)
			mainCmd.Wait()
			return
		case err := <-mainDone:
			slog.Error("main ffmpeg exited before fifo write end opened", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			continue
		case res := <-openCh:
			if res.err != nil {
				slog.Error("open fifo write end failed", "err", res.err)
				mainCmd.Process.Signal(syscall.SIGTERM)
				mainCmd.Wait()
				select {
				case <-ctx.Done():
					return
				case <-time.After(2 * time.Second):
				}
				continue
			}
			fifo = res.f
		}

		slog.Info("main ffmpeg ready, starting song feeder")
		f.runFeeder(ctx, nextURL, skipCh, fifo, mainDone)

		fifo.Close()
		if ctx.Err() != nil {
			mainCmd.Process.Signal(syscall.SIGTERM)
			mainCmd.Wait()
			return
		}
		slog.Warn("main ffmpeg exited unexpectedly — restarting in 2s")
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

// pending holds a song whose decoder is already running (pre-fetched for crossfade).
type pending struct {
	url     string
	durSecs int
	decoder *exec.Cmd
	stdout  io.ReadCloser
}

// runFeeder feeds decoded PCM from each song into the FIFO sequentially.
// It exits only when ctx is cancelled or the main FFmpeg process dies.
// When CROSSFADE_SECS > 0, it pre-fetches the next song and mixes the
// tail of the current song with the head of the next.
func (f *FFmpeg) runFeeder(ctx context.Context, nextURL func(context.Context) (string, int, error), skipCh <-chan struct{}, fifo *os.File, mainDone <-chan error) {
	xfadeSecs := f.crossfadeSecs()
	var pre *pending

	for {
		if ctx.Err() != nil {
			if pre != nil {
				pre.decoder.Process.Signal(syscall.SIGTERM)
				pre.decoder.Wait()
				cleanLocalFile(pre.url)
			}
			return
		}
		select {
		case <-mainDone:
			if pre != nil {
				pre.decoder.Process.Signal(syscall.SIGTERM)
				pre.decoder.Wait()
				cleanLocalFile(pre.url)
			}
			return
		default:
		}

		// Use pre-fetched song from crossfade, or fetch a new one.
		var url string
		var durSecs int
		var decoder *exec.Cmd
		var stdout io.ReadCloser

		if pre != nil {
			url, durSecs, decoder, stdout = pre.url, pre.durSecs, pre.decoder, pre.stdout
			pre = nil
		} else {
			var err error
			url, durSecs, err = nextURL(ctx)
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
			decoder = f.buildDecoderCmd(ctx, url)
			var pipeErr error
			stdout, pipeErr = decoder.StdoutPipe()
			if pipeErr != nil {
				slog.Error("decoder stdout pipe failed", "err", pipeErr)
				cleanLocalFile(url)
				continue
			}
			if err := decoder.Start(); err != nil {
				slog.Error("decoder start failed", "err", err)
				cleanLocalFile(url)
				select {
				case <-ctx.Done():
					return
				case <-time.After(2 * time.Second):
				}
				continue
			}
		}

		// No crossfade: stream the whole song via io.Copy (original behaviour).
		if xfadeSecs == 0 || durSecs <= xfadeSecs*2 {
			copyDone := make(chan error, 1)
			go func() {
				_, copyErr := io.Copy(fifo, stdout)
				copyDone <- copyErr
			}()
			songDone := false
			for !songDone {
				select {
				case <-ctx.Done():
					decoder.Process.Signal(syscall.SIGTERM)
					<-copyDone
					decoder.Wait()
					cleanLocalFile(url)
					return
				case <-mainDone:
					decoder.Process.Signal(syscall.SIGTERM)
					<-copyDone
					decoder.Wait()
					cleanLocalFile(url)
					return
				case <-skipCh:
					slog.Info("skip signal — stopping decoder")
					decoder.Process.Signal(syscall.SIGTERM)
					<-copyDone
					decoder.Wait()
					cleanLocalFile(url)
					songDone = true
				case copyErr := <-copyDone:
					if copyErr != nil {
						slog.Warn("fifo write error — main ffmpeg may have exited", "err", copyErr)
						decoder.Wait()
						cleanLocalFile(url)
						return
					}
					decoder.Wait()
					cleanLocalFile(url)
					slog.Info("decoder finished song")
					songDone = true
				}
			}
			continue
		}

		// Crossfade path: stream normal portion, then mix tail of A with head of B.
		const bytesPerSec = 48000 * 2 * 2 // s16le stereo 48kHz
		normalBytes := int64(durSecs-xfadeSecs) * bytesPerSec

		copyDone := make(chan error, 1)
		go func() {
			_, err := io.CopyN(fifo, stdout, normalBytes)
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				copyDone <- io.EOF // song ended before crossfade point
				return
			}
			copyDone <- err
		}()

		aborted := false
	normalWait:
		for {
			select {
			case <-ctx.Done():
				decoder.Process.Signal(syscall.SIGTERM)
				<-copyDone
				decoder.Wait()
				cleanLocalFile(url)
				return
			case <-mainDone:
				decoder.Process.Signal(syscall.SIGTERM)
				<-copyDone
				decoder.Wait()
				cleanLocalFile(url)
				return
			case <-skipCh:
				slog.Info("skip signal — stopping decoder")
				decoder.Process.Signal(syscall.SIGTERM)
				<-copyDone
				decoder.Wait()
				cleanLocalFile(url)
				aborted = true
				break normalWait
			case err := <-copyDone:
				if err == io.EOF {
					slog.Warn("crossfade: song ended early — skipping crossfade", "url", url, "expected_secs", durSecs)
					decoder.Wait()
					cleanLocalFile(url)
					aborted = true
				} else if err != nil {
					slog.Warn("fifo write error during normal copy", "err", err)
					decoder.Wait()
					cleanLocalFile(url)
					return
				}
				break normalWait
			}
		}
		if aborted {
			continue
		}

		// Pre-fetch song B before starting the mix.
		nextUrl, nextDur, err := nextURL(ctx)
		if err != nil {
			// Can't get next song — drain remaining A naturally, no crossfade.
			slog.Warn("crossfade: nextURL failed, draining remainder", "err", err)
			io.Copy(fifo, stdout)
			decoder.Wait()
			cleanLocalFile(url)
			if ctx.Err() != nil {
				return
			}
			continue
		}
		decoderB := f.buildDecoderCmd(ctx, nextUrl)
		stdoutB, err := decoderB.StdoutPipe()
		if err != nil {
			slog.Error("crossfade: decoderB pipe failed", "err", err)
			io.Copy(fifo, stdout)
			decoder.Wait()
			cleanLocalFile(url)
			cleanLocalFile(nextUrl)
			continue
		}
		if err := decoderB.Start(); err != nil {
			slog.Error("crossfade: decoderB start failed", "err", err)
			io.Copy(fifo, stdout)
			decoder.Wait()
			cleanLocalFile(url)
			cleanLocalFile(nextUrl)
			continue
		}

		slog.Info("crossfade start", "from", url, "to", nextUrl, "secs", xfadeSecs)
		crossfadeMix(fifo, stdout, stdoutB, int64(xfadeSecs)*bytesPerSec)
		slog.Info("crossfade complete")

		// Kill A — it may still have leftover audio (duration was too short).
		decoder.Process.Signal(syscall.SIGTERM)
		decoder.Wait()
		cleanLocalFile(url)

		// B continues in the next loop iteration without re-calling nextURL.
		pre = &pending{url: nextUrl, durSecs: nextDur, decoder: decoderB, stdout: stdoutB}
	}
}

// crossfadeMix reads PCM frames from a and b simultaneously, writing a linear
// fade-out of a and fade-in of b into w for totalBytes bytes.
// If a ends early, b plays at full volume for the remainder.
func crossfadeMix(w io.Writer, a, b io.Reader, totalBytes int64) {
	const frameSize = 4 // s16le stereo: 2 channels × 2 bytes
	totalFrames := int(totalBytes / frameSize)

	bufA := make([]byte, frameSize)
	bufB := make([]byte, frameSize)
	out := make([]byte, frameSize)
	aExhausted := false

	for i := 0; i < totalFrames; i++ {
		if !aExhausted {
			if _, err := io.ReadFull(a, bufA); err != nil {
				slog.Warn("crossfade: A ended early during mix", "frame", i, "total", totalFrames)
				aExhausted = true
			}
		}
		if _, err := io.ReadFull(b, bufB); err != nil {
			// B not ready — write whatever A has and stop.
			if !aExhausted {
				w.Write(bufA)
			}
			return
		}

		aGain := float64(totalFrames-i) / float64(totalFrames)
		bGain := float64(i) / float64(totalFrames)
		if aExhausted {
			aGain, bGain = 0, 1
		}

		for ch := 0; ch < 2; ch++ {
			o := ch * 2
			sA := int16(binary.LittleEndian.Uint16(bufA[o : o+2]))
			sB := int16(binary.LittleEndian.Uint16(bufB[o : o+2]))
			mixed := float64(sA)*aGain + float64(sB)*bGain
			if mixed > 32767 {
				mixed = 32767
			} else if mixed < -32768 {
				mixed = -32768
			}
			binary.LittleEndian.PutUint16(out[o:o+2], uint16(int16(mixed)))
		}
		w.Write(out)
	}
}

// crossfadeSecs returns the crossfade duration. Override with CROSSFADE_SECS=0 to disable.
func (f *FFmpeg) crossfadeSecs() int {
	v := os.Getenv("CROSSFADE_SECS")
	if v == "" {
		return 3
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 3
	}
	return n
}

// buildMainCmd builds the single persistent HLS encoder. It reads raw PCM
// s16le at 48 kHz stereo from the FIFO and outputs 256 kbps AAC into HLS
// segments. The -re flag paces reading to real-time so segment timestamps
// match wall clock; this also provides natural backpressure to the feeder.
func (f *FFmpeg) buildMainCmd(ctx context.Context, startNum string) *exec.Cmd {
	cmd := exec.CommandContext(ctx,
		"ffmpeg",
		"-loglevel", "info",
		"-re",
		"-f", "s16le",
		"-ar", "48000",
		"-ac", "2",
		"-i", f.fifoPth,
		"-c:a", "aac",
		"-b:a", "256k",
		"-f", "hls",
		"-hls_time", "6",
		"-hls_list_size", "10",
		"-hls_flags", "delete_segments+independent_segments+omit_endlist+temp_file",
		"-start_number", startNum,
		"-hls_segment_filename", f.hlsDir+"/seg%d.ts",
		f.hlsDir+"/playlist.m3u8",
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Env = ffmpegEnv()
	return cmd
}

// buildDecoderCmd decodes one song to raw PCM s16le on stdout. The main
// FFmpeg's -re flag provides backpressure, so no -re is needed here.
// -fflags +genpts and -avoid_negative_ts normalise edit-list timestamps in
// the MP4 container before they reach the decoder.
func (f *FFmpeg) buildDecoderCmd(ctx context.Context, url string) *exec.Cmd {
	cmd := exec.CommandContext(ctx,
		"ffmpeg",
		"-loglevel", "error",
		"-fflags", "+genpts",
		"-avoid_negative_ts", "make_zero",
		"-protocol_whitelist", "file,http,https,tcp,tls,crypto",
		"-i", url,
		"-vn",
		"-f", "s16le",
		"-ar", "48000",
		"-ac", "2",
		"pipe:1",
	)
	cmd.Stderr = os.Stderr
	cmd.Env = ffmpegEnv()
	return cmd
}

// cleanLocalFile removes a pre-downloaded temp file after the decoder is done.
// Ignores non-local URLs silently.
func cleanLocalFile(path string) {
	if len(path) > 0 && path[0] == '/' {
		os.Remove(path)
	}
}

// ffmpegEnv returns the environment for ffmpeg subprocesses.
// On macOS, Homebrew's OpenSSL doesn't read the system Keychain, so we point
// it at the PEM bundle explicitly. On Linux (Alpine/Fly) ca-certificates
// installs the bundle where OpenSSL already looks.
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
