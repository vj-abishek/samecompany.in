package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"syscall"

	"samecompany/internal/db"
	"samecompany/internal/processor"
	"samecompany/internal/scheduler"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/joho/godotenv"
)

func main() {
	godotenv.Load()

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

	// 2. Caddy
	wg.Add(1)
	go func() {
		defer wg.Done()
		runCaddy(ctx)
	}()

	// 3. Scheduler
	wg.Add(1)
	go func() {
		defer wg.Done()
		sched := scheduler.New(database, s3c, bucket, fifoPath, fallback)
		if err := sched.Run(ctx); err != nil {
			slog.Error("scheduler error", "err", err)
		}
	}()

	slog.Info("all processes started")
	wg.Wait()
	slog.Info("shutdown complete")
}

func runCaddy(ctx context.Context) {
	cmd := exec.CommandContext(ctx, "caddy", "run", "--config", "/app/Caddyfile")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil && ctx.Err() == nil {
		slog.Error("caddy exited", "err", err)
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
