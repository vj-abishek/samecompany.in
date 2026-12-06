package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/joho/godotenv"
	"gorm.io/gorm"

	"samecompany/internal/cleaner"
	"samecompany/internal/db"
	"samecompany/internal/hub"
	"samecompany/internal/processor"
	"samecompany/internal/scheduler"
	"samecompany/internal/uploader"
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
	VideoID    string   `json:"video_id"`
}

func main() {
	godotenv.Load()

	// Dispatch subcommand before starting the stream
	if len(os.Args) > 1 && os.Args[1] == "import-r2" {
		runImportR2()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "purge-db" {
		runPurgeDB(os.Args[2:])
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "sync-db" {
		runSyncDB()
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
	bucket := mustEnv("R2_BUCKET_NAME")
	hlsBucket := mustEnv("R2_HLS_BUCKET_NAME")
	r2PublicBase := mustEnv("R2_HLS_PUBLIC_BASE") // e.g. https://pub-xxx.r2.dev/hls
	fallback := mustEnv("FALLBACK_R2_KEY")

	if err := os.MkdirAll(hlsDir, 0755); err != nil {
		log.Fatalf("mkdir hls: %v", err)
	}
	configJS := fmt.Sprintf("window.SC_R2_BASE=%q;\n", r2PublicBase)
	if err := os.WriteFile(filepath.Join(hlsDir, "config.js"), []byte(configJS), 0644); err != nil {
		log.Fatalf("write config.js: %v", err)
	}

	s3c := newS3Client()

	h := hub.New()

	// Pre-seed hub with the last now-playing from disk so clients that connect
	// before the next song change still get an immediate snapshot.
	if data, err := os.ReadFile(filepath.Join(hlsDir, "now-playing.json")); err == nil {
		h.SetLast(hub.Event{Name: "now-playing", Data: data})
	}

	videoLookupPath := filepath.Join(filepath.Dir(dbPath), "video_lookup.json")
	sched := scheduler.New(database, s3c, bucket, fallback, hlsDir, videoLookupPath, h)
	ffmpeg := processor.New(hlsDir)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	var wg sync.WaitGroup

	// 0. SSE HTTP server
	sseAddr := getEnv("SSE_ADDR", ":8081")
	mux := http.NewServeMux()
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "SSE not supported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")

		ch := h.Connect()
		defer h.Disconnect(ch)

		// Send snapshot: last now-playing + current count
		if last := h.Last(); last.Name != "" {
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", last.Name, last.Data)
		}
		countData, _ := json.Marshal(map[string]int{"count": h.Count()})
		fmt.Fprintf(w, "event: listeners\ndata: %s\n\n", countData)
		flusher.Flush()

		keepalive := time.NewTicker(25 * time.Second)
		defer keepalive.Stop()

		for {
			select {
			case <-r.Context().Done():
				return
			case ev, ok := <-ch:
				if !ok {
					return
				}
				fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Name, ev.Data)
				flusher.Flush()
			case <-keepalive.C:
				fmt.Fprintf(w, ": keepalive\n\n")
				flusher.Flush()
			}
		}
	})
	sseSrv := &http.Server{Addr: sseAddr, Handler: mux}
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := sseSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("SSE server error", "err", err)
		}
	}()
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		sseSrv.Shutdown(shutCtx)
	}()
	slog.Info("SSE server listening", "addr", sseAddr)

	up := uploader.New(uploader.Config{
		HLSDir:  hlsDir,
		Bucket:  hlsBucket,
		Prefix:  getEnv("R2_HLS_PREFIX", "hls/"),
	}, s3c)

	// 1. FFmpeg: pre-warmed by scheduler 15s before each song ends
	wg.Add(1)
	go func() {
		defer wg.Done()
		ffmpeg.Run(ctx, sched.NextURL, sched.SkipCh(), sched.PreWarmCh(), up.MarkDiscontinuityBefore)
	}()

	// 2. HLS segment watcher (diagnostic)
	go ffmpeg.WatchSegments(ctx)

	// 3. R2 HLS uploader
	wg.Add(1)
	go func() {
		defer wg.Done()
		up.Run(ctx)
	}()

	// 4a. R2 HLS segment cleaner (every 4h, deletes .ts older than 2h)
	cl := cleaner.New(cleaner.Config{
		Bucket: hlsBucket,
		Prefix: getEnv("R2_HLS_PREFIX", "hls/"),
	}, s3c)
	wg.Add(1)
	go func() {
		defer wg.Done()
		cl.Run(ctx)
	}()

	// 5. Scheduler tick loop (state tracking + heartbeats)
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := sched.Run(ctx); err != nil {
			slog.Error("scheduler error", "err", err)
		}
	}()

	slog.Info("all processes started")
	wg.Wait()
	slog.Info("shutdown complete")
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

	// Write video_lookup.json: r2_key → video_id for the scheduler to use
	// at runtime without needing a DB column.
	lookup := make(map[string]string, len(entries))
	for _, e := range entries {
		if e.VideoID != "" {
			lookup[e.R2Key] = e.VideoID
		}
	}
	lookupPath := filepath.Join(filepath.Dir(getEnv("DB_PATH", "./scheduler.db")), "video_lookup.json")
	if data, err := json.Marshal(lookup); err == nil {
		if err := os.WriteFile(lookupPath, data, 0644); err != nil {
			slog.Warn("import-r2: could not write video_lookup.json", "err", err)
		} else {
			slog.Info("wrote video_lookup.json", "path", lookupPath, "entries", len(lookup))
		}
	}

	if failed > 0 {
		os.Exit(1)
	}
}

// runPurgeDB deletes songs (and their block_songs rows) by r2_key.
// Called via: /app/scheduler purge-db <r2_key> [<r2_key>...]
func runPurgeDB(r2Keys []string) {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	if len(r2Keys) == 0 {
		log.Fatalf("purge-db: no r2_keys provided")
	}

	dbPath := getEnv("DB_PATH", "./scheduler.db")
	database, err := db.Open(dbPath)
	if err != nil {
		log.Fatalf("purge-db: open db: %v", err)
	}

	var purged, missing int
	for _, r2Key := range r2Keys {
		var song db.Song
		if err := database.Where("r2_key = ?", r2Key).First(&song).Error; err != nil {
			slog.Warn("purge-db: song not found", "r2_key", r2Key)
			missing++
			continue
		}

		if err := database.Where("song_id = ?", song.ID).Delete(&db.BlockSong{}).Error; err != nil {
			slog.Error("purge-db: delete block_songs", "r2_key", r2Key, "err", err)
			continue
		}
		if err := database.Unscoped().Delete(&song).Error; err != nil {
			slog.Error("purge-db: delete song", "r2_key", r2Key, "err", err)
			continue
		}
		slog.Info("purge-db: deleted", "r2_key", r2Key, "song_id", song.ID)
		purged++
	}

	slog.Info("purge-db complete", "purged", purged, "missing", missing)
	if purged == 0 && missing == len(r2Keys) {
		os.Exit(1)
	}
}

// runSyncDB downloads ingest/manifest.json from R2 and removes any DB songs
// whose r2_key is not present in the manifest. Manifest is the source of truth.
// Called via: /app/scheduler sync-db
func runSyncDB() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	dbPath := getEnv("DB_PATH", "./scheduler.db")
	database, err := db.Open(dbPath)
	if err != nil {
		log.Fatalf("sync-db: open db: %v", err)
	}

	s3c := newS3Client()
	bucket := mustEnv("R2_BUCKET_NAME")
	const manifestKey = "ingest/manifest.json"

	out, err := s3c.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(manifestKey),
	})
	if err != nil {
		log.Fatalf("sync-db: get manifest: %v", err)
	}
	defer out.Body.Close()

	body, err := io.ReadAll(out.Body)
	if err != nil {
		log.Fatalf("sync-db: read manifest body: %v", err)
	}

	var entries []manifestEntry
	if err := json.NewDecoder(bytes.NewReader(body)).Decode(&entries); err != nil {
		log.Fatalf("sync-db: parse manifest: %v", err)
	}

	// Build set of valid r2_keys from manifest
	valid := make(map[string]struct{}, len(entries))
	for _, e := range entries {
		valid[e.R2Key] = struct{}{}
	}
	slog.Info("sync-db: manifest loaded", "songs", len(valid))

	// Get all r2_keys currently in DB
	var songs []db.Song
	if err := database.Find(&songs).Error; err != nil {
		log.Fatalf("sync-db: query db: %v", err)
	}

	var stale []string
	for _, s := range songs {
		if _, ok := valid[s.R2Key]; !ok {
			stale = append(stale, s.R2Key)
		}
	}

	if len(stale) == 0 {
		slog.Info("sync-db: DB is already in sync with manifest — nothing to remove")
		return
	}

	slog.Info("sync-db: found stale entries", "count", len(stale))
	var purged, failed int
	for _, r2Key := range stale {
		var song db.Song
		if err := database.Where("r2_key = ?", r2Key).First(&song).Error; err != nil {
			slog.Warn("sync-db: song not found", "r2_key", r2Key)
			failed++
			continue
		}
		if err := database.Where("song_id = ?", song.ID).Delete(&db.BlockSong{}).Error; err != nil {
			slog.Error("sync-db: delete block_songs", "r2_key", r2Key, "err", err)
			failed++
			continue
		}
		if err := database.Unscoped().Delete(&song).Error; err != nil {
			slog.Error("sync-db: delete song", "r2_key", r2Key, "err", err)
			failed++
			continue
		}
		slog.Info("sync-db: removed", "r2_key", r2Key)
		purged++
	}

	slog.Info("sync-db complete", "purged", purged, "failed", failed)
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
