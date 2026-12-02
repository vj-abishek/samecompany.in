package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"mime"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/joho/godotenv"
	"gorm.io/gorm"

	"samecompany/internal/db"
	"samecompany/internal/processor"
	"samecompany/internal/scheduler"
)

// manifestEntry mirrors the JSON written by ingest.sh
type manifestEntry struct {
	R2Key      string   `json:"r2_key"`
	Title      string   `json:"title"`
	Artist     string   `json:"artist"`
	Language   string   `json:"language"`
	Duration   int      `json:"duration"`
	Blocks     []string `json:"blocks"`
	Weight     int      `json:"weight"`
	IngestedAt string   `json:"ingested_at"`
}

func main() {
	godotenv.Load()

	// Dispatch subcommand before starting the stream
	if len(os.Args) > 1 && os.Args[1] == "import-r2" {
		runImportR2()
		return
	}

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	dbPath := getEnv("DB_PATH", "./scheduler.db")
	database, err := db.Open(dbPath)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	if err := db.SeedBlocks(database); err != nil {
		log.Fatalf("seed blocks: %v", err)
	}
	slog.Info("database ready", "path", dbPath)

	hlsDir := getEnv("HLS_DIR", "/tmp/hls")
	fifoPath := getEnv("FIFO_PATH", "/tmp/playlist.fifo")
	bucket := mustEnv("R2_BUCKET_NAME")
	fallback := mustEnv("FALLBACK_R2_KEY")

	s3c := newS3Client()

	ffmpeg := processor.New(fifoPath, hlsDir)
	if err := ffmpeg.CreateFIFO(); err != nil {
		log.Fatalf("create fifo: %v", err)
	}
	slog.Info("FIFO created", "path", fifoPath)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	var wg sync.WaitGroup

	// 1. FFmpeg
	wg.Add(1)
	go func() {
		defer wg.Done()
		ffmpeg.Run(ctx)
	}()

	// 2. HTTP file server
	wg.Add(1)
	go func() {
		defer wg.Done()
		runHTTP(ctx, hlsDir)
	}()

	// 3a. HLS segment watcher (diagnostic)
	go ffmpeg.WatchSegments(ctx)

	// 3. Scheduler
	wg.Add(1)
	go func() {
		defer wg.Done()
		sched := scheduler.New(database, s3c, bucket, fifoPath, fallback)
		if err := sched.Run(ctx, ffmpeg.RestartNotify()); err != nil {
			slog.Error("scheduler error", "err", err)
		}
	}()

	slog.Info("all processes started")
	wg.Wait()
	slog.Info("shutdown complete")
}

func runHTTP(ctx context.Context, hlsDir string) {
	mime.AddExtensionType(".m3u8", "application/vnd.apple.mpegurl")
	mime.AddExtensionType(".ts", "video/mp2t")

	fs := http.FileServer(http.Dir(hlsDir))
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Cache-Control", "no-cache")
		fs.ServeHTTP(w, r)
	})

	srv := &http.Server{Addr: ":" + getEnv("PORT", "80"), Handler: mux}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(shutCtx)
	}()

	slog.Info("HTTP server listening", "addr", ":80", "dir", hlsDir)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("HTTP server exited", "err", err)
	}
}

func newS3Client() *s3.Client {
	accountID := mustEnv("R2_ACCOUNT_ID")
	endpoint := fmt.Sprintf("https://%s.r2.cloudflarestorage.com", accountID)

	cfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			mustEnv("R2_ACCESS_KEY_ID"),
			mustEnv("R2_SECRET_ACCESS_KEY"),
			"",
		)),
		config.WithRegion("auto"),
	)
	if err != nil {
		log.Fatalf("aws config: %v", err)
	}

	return s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
}

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		log.Fatalf("missing required env: %s", key)
	}
	return v
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// runImportR2 reads ingest/manifest.json from R2 and upserts songs + block links
// into the prod SQLite database. Called via: /app/scheduler import-r2
func runImportR2() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	dbPath := getEnv("DB_PATH", "./scheduler.db")
	database, err := db.Open(dbPath)
	if err != nil {
		log.Fatalf("import-r2: open db: %v", err)
	}
	if err := db.SeedBlocks(database); err != nil {
		log.Fatalf("import-r2: seed blocks: %v", err)
	}

	s3c := newS3Client()
	bucket := mustEnv("R2_BUCKET_NAME")
	const manifestKey = "ingest/manifest.json"

	// Download manifest from R2
	out, err := s3c.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(manifestKey),
	})
	if err != nil {
		log.Fatalf("import-r2: get manifest: %v", err)
	}
	defer out.Body.Close()

	body, err := io.ReadAll(out.Body)
	if err != nil {
		log.Fatalf("import-r2: read manifest body: %v", err)
	}

	var entries []manifestEntry
	if err := json.NewDecoder(bytes.NewReader(body)).Decode(&entries); err != nil {
		log.Fatalf("import-r2: parse manifest: %v", err)
	}

	slog.Info("manifest loaded", "songs", len(entries))

	var processed, failed int

	for _, entry := range entries {
		if err := importEntry(database, entry); err != nil {
			slog.Error("import-r2: failed entry", "r2_key", entry.R2Key, "err", err)
			failed++
		} else {
			processed++
		}
	}

	slog.Info("import-r2 complete", "processed", processed, "failed", failed)
	if failed > 0 {
		os.Exit(1)
	}
}

func importEntry(database *gorm.DB, entry manifestEntry) error {
	// Upsert song keyed on r2_key
	var song db.Song
	result := database.Where("r2_key = ?", entry.R2Key).First(&song)

	isNew := result.Error != nil

	song.Title = entry.Title
	song.Artist = entry.Artist
	song.Language = entry.Language
	song.DurationSecs = entry.Duration
	song.R2Key = entry.R2Key

	if isNew {
		if err := database.Create(&song).Error; err != nil {
			return fmt.Errorf("create song: %w", err)
		}
		slog.Info("import-r2: inserted", "r2_key", entry.R2Key)
	} else {
		if err := database.Save(&song).Error; err != nil {
			return fmt.Errorf("update song: %w", err)
		}
		slog.Info("import-r2: updated", "r2_key", entry.R2Key)
	}

	// Upsert block links
	for _, blockName := range entry.Blocks {
		var block db.Block
		if err := database.Where("name = ?", blockName).First(&block).Error; err != nil {
			slog.Warn("import-r2: block not found, skipping", "block", blockName)
			continue
		}

		bs := db.BlockSong{
			BlockID:   block.ID,
			SongID:    song.ID,
			Weight:    entry.Weight,
			UpdatedAt: time.Now(),
		}
		if err := database.Save(&bs).Error; err != nil {
			return fmt.Errorf("upsert block_song (%s→%s): %w", entry.R2Key, blockName, err)
		}
	}

	return nil
}
