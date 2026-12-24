package main

import (
	"bytes"
	"context"
	"html"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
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

	"samecompany/internal/art"
	"samecompany/internal/cleaner"
	"samecompany/internal/db"
	"samecompany/internal/hub"
	"samecompany/internal/processor"
	"samecompany/internal/scheduler"
	"samecompany/internal/uploader"
)

// --- Reactions ---

type reactionEvent struct {
	SongID, Emoji, Title, Artist string
}

var rxCh = make(chan reactionEvent, 512)

type rateLimiter struct {
	mu      sync.Mutex
	buckets map[string][]time.Time
}

const (
	broadcastMax    = 8
	broadcastWindow = 10 * time.Second
	dbWriteMax      = 1
	dbWriteWindow   = 30 * time.Second
)

var reactionLimiter   = &rateLimiter{buckets: make(map[string][]time.Time)}
var reactionDbLimiter = &rateLimiter{buckets: make(map[string][]time.Time)}

func (rl *rateLimiter) AllowN(key string, max int, window time.Duration) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-window)

	times := rl.buckets[key]
	j := 0
	for _, t := range times {
		if t.After(cutoff) {
			times[j] = t
			j++
		}
	}
	times = times[:j]

	if len(times) >= max {
		rl.buckets[key] = times
		return false
	}

	rl.buckets[key] = append(times, now)
	return true
}

func startLimiterCleanup(rl *rateLimiter, window time.Duration) {
	go func() {
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()
		for range ticker.C {
			rl.mu.Lock()
			cutoff := time.Now().Add(-window)
			for key, times := range rl.buckets {
				allOld := true
				for _, t := range times {
					if t.After(cutoff) {
						allOld = false
						break
					}
				}
				if allOld {
					delete(rl.buckets, key)
				}
			}
			rl.mu.Unlock()
		}
	}()
}

func isHexFP(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for _, c := range s {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

var validEmojis = map[string]bool{
	"❤️": true, "🔥": true, "🎵": true, "😭": true, "✨": true,
}

// handleThumb proxies YouTube thumbnails through our domain so TV browsers
// (which often block i.ytimg.com) can load album art. If a Kling-enhanced
// version exists in art_cache it redirects to R2 instead. Otherwise it
// enqueues the video_id for background generation and proxies YouTube.
func handleThumb(sqlDB *sql.DB, h *hub.Hub, artWorker *art.Worker, revLookup map[string]string) http.HandlerFunc {
	client := &http.Client{Timeout: 5 * time.Second}
	validID := func(id string) bool {
		if len(id) < 5 || len(id) > 15 {
			return false
		}
		for _, c := range id {
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
				return false
			}
		}
		return true
	}
	proxyYouTube := func(w http.ResponseWriter, r *http.Request, id string) {
		req, err := http.NewRequestWithContext(r.Context(), "GET",
			"https://i.ytimg.com/vi/"+id+"/hqdefault.jpg", nil)
		if err != nil {
			http.Error(w, "bad request", http.StatusInternalServerError)
			return
		}
		req.Header.Set("User-Agent", "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36")
		resp, err := client.Do(req)
		if err != nil {
			http.Error(w, "upstream error", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			http.Error(w, "upstream error", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "image/jpeg")
		w.Header().Set("Cache-Control", "no-store")
		io.Copy(w, resp.Body) //nolint:errcheck
	}
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		if !validID(id) {
			http.Error(w, "invalid id", http.StatusBadRequest)
			return
		}

		// Check art_cache for an enhanced version
		if sqlDB != nil {
			var status, artURL string
			err := sqlDB.QueryRowContext(r.Context(),
				`SELECT status, COALESCE(url,'') FROM art_cache WHERE video_id = ?`, id).Scan(&status, &artURL)
			if err == nil {
				if status == "done" && artURL != "" {
					http.Redirect(w, r, artURL, http.StatusFound)
					return
				}
				// pending/processing/failed: fall through and proxy YouTube
			} else if artWorker != nil && h.Count() > 0 {
				// Not in cache and listeners are live: insert and enqueue for generation
				var title, artist string
				if r2Key, ok := revLookup[id]; ok {
					sqlDB.QueryRowContext(r.Context(), //nolint:errcheck
						`SELECT title, artist FROM songs WHERE r2_key = ?`, r2Key).Scan(&title, &artist)
				}
				sqlDB.ExecContext(r.Context(), //nolint:errcheck
					`INSERT OR IGNORE INTO art_cache (video_id, title, artist, status, checked_at)
					 VALUES (?, ?, ?, 'pending', unixepoch())`, id, title, artist)
				artWorker.Enqueue(id)
			}
		}

		proxyYouTube(w, r, id)
	}
}

// handleIndex serves index.html with the current song injected into OG meta tags.
// Messaging platforms scrape these server-side, so JS can't do it.
func handleIndex(h *hub.Hub, hlsDir string) http.HandlerFunc {
	staticDir := "/app/static"
	if _, err := os.Stat(staticDir); os.IsNotExist(err) {
		// fall back to local dev path
		staticDir = "cmd/scheduler/static"
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		tmpl, err := os.ReadFile(filepath.Join(staticDir, "index.html"))
		if err != nil {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}

		ogTitle := "Same Company"
		ogImage := "https://play.samecompany.in/icon-512.png"
		ogImageW, ogImageH := "512", "512"
		if last := h.Last(); last.Name == "now-playing" {
			var np struct {
				Title   string `json:"title"`
				Artist  string `json:"artist"`
				VideoID string `json:"video_id"`
			}
			if json.Unmarshal(last.Data, &np) == nil {
				if np.Title != "" {
					ogTitle = np.Title + " — Same Company"
				}
				if np.VideoID != "" {
					ogImage = "https://img.youtube.com/vi/" + np.VideoID + "/hqdefault.jpg"
					ogImageW, ogImageH = "480", "360"
				}
			}
		}

		page := tmpl
		page = bytes.ReplaceAll(page, []byte("{{OG_TITLE}}"), []byte(html.EscapeString(ogTitle)))
		page = bytes.ReplaceAll(page, []byte("{{OG_IMAGE}}"), []byte(html.EscapeString(ogImage)))
		page = bytes.ReplaceAll(page, []byte("{{OG_IMAGE_W}}"), []byte(ogImageW))
		page = bytes.ReplaceAll(page, []byte("{{OG_IMAGE_H}}"), []byte(ogImageH))
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.Write(page)
	}
}

func handleReact(h *hub.Hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, 256)

		var payload struct {
			Emoji string `json:"emoji"`
			FP    string `json:"fp"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}

		if !validEmojis[payload.Emoji] {
			http.Error(w, "invalid emoji", http.StatusBadRequest)
			return
		}

		ip, _, _ := net.SplitHostPort(r.RemoteAddr)
		if realIP := r.Header.Get("X-Real-IP"); realIP != "" {
			ip = realIP
		}
		if !reactionLimiter.AllowN(ip, broadcastMax, broadcastWindow) {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}

		data, _ := json.Marshal(map[string]string{"emoji": payload.Emoji})
		h.Broadcast("reaction", data)

		var np struct {
			Title   string `json:"title"`
			Artist  string `json:"artist"`
			VideoID string `json:"video_id"`
		}
		if last := h.Last(); last.Name == "now-playing" {
			json.Unmarshal(last.Data, &np) //nolint:errcheck
		}

		dbKey := payload.FP
		if !isHexFP(dbKey) {
			dbKey = ip
		}
		if np.VideoID != "" && reactionDbLimiter.AllowN(dbKey, dbWriteMax, dbWriteWindow) {
			select {
			case rxCh <- reactionEvent{
				SongID: np.VideoID,
				Emoji:  payload.Emoji,
				Title:  np.Title,
				Artist: np.Artist,
			}:
			default:
			}
		}

		w.WriteHeader(http.StatusNoContent)
	}
}

const upsertReaction = `
	INSERT INTO song_reactions (song_id, emoji, count, title, artist, last_at)
	VALUES (?, ?, 1, ?, ?, unixepoch())
	ON CONFLICT(song_id, emoji) DO UPDATE
		SET count=count+1, title=excluded.title,
		    artist=excluded.artist, last_at=unixepoch()`

func runReactionFlusher(sqlDB *sql.DB) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	var buf []reactionEvent

	for {
		select {
		case ev := <-rxCh:
			buf = append(buf, ev)
			if len(buf) < 64 {
				continue
			}
		case <-ticker.C:
			if len(buf) == 0 {
				continue
			}
		}
		tx, err := sqlDB.Begin()
		if err != nil {
			continue // keep buf, retry on next tick
		}
		for _, ev := range buf {
			tx.Exec(upsertReaction, ev.SongID, ev.Emoji, ev.Title, ev.Artist) //nolint:errcheck
		}
		if err = tx.Commit(); err != nil {
			tx.Rollback() //nolint:errcheck
		}
		buf = buf[:0]
	}
}

// --- End reactions ---

// --- Reports ---

type reportEvent struct {
	SongID, Title, Artist, Reason string
}

var rpCh = make(chan reportEvent, 128)

const (
	reportMax    = 1
	reportWindow = 24 * time.Hour
)

var reportLimiter = &rateLimiter{buckets: make(map[string][]time.Time)}

func handleReport(h *hub.Hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, 256)

		var payload struct {
			VideoID string `json:"video_id"`
			FP      string `json:"fp"`
			Reason  string `json:"reason"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}

		if payload.VideoID == "" {
			http.Error(w, "missing video_id", http.StatusBadRequest)
			return
		}

		ip, _, _ := net.SplitHostPort(r.RemoteAddr)
		if realIP := r.Header.Get("X-Real-IP"); realIP != "" {
			ip = realIP
		}

		fp := payload.FP
		if !isHexFP(fp) {
			fp = ip
		}

		key := payload.VideoID + ":" + fp
		if !reportLimiter.AllowN(key, reportMax, reportWindow) {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		var np struct {
			Title  string `json:"title"`
			Artist string `json:"artist"`
		}
		if last := h.Last(); last.Name == "now-playing" {
			json.Unmarshal(last.Data, &np) //nolint:errcheck
		}

		select {
		case rpCh <- reportEvent{
			SongID: payload.VideoID,
			Title:  np.Title,
			Artist: np.Artist,
			Reason: payload.Reason,
		}:
		default:
		}

		w.WriteHeader(http.StatusNoContent)
	}
}

const upsertReport = `
	INSERT INTO song_reports (song_id, count, title, artist, last_reason, last_at)
	VALUES (?, 1, ?, ?, ?, unixepoch())
	ON CONFLICT(song_id) DO UPDATE
		SET count=count+1, title=excluded.title,
		    artist=excluded.artist, last_reason=excluded.last_reason, last_at=unixepoch()`

func runReportFlusher(sqlDB *sql.DB) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	var buf []reportEvent

	for {
		select {
		case ev := <-rpCh:
			buf = append(buf, ev)
			if len(buf) < 32 {
				continue
			}
		case <-ticker.C:
			if len(buf) == 0 {
				continue
			}
		}
		tx, err := sqlDB.Begin()
		if err != nil {
			continue
		}
		for _, ev := range buf {
			tx.Exec(upsertReport, ev.SongID, ev.Title, ev.Artist, ev.Reason) //nolint:errcheck
		}
		if err = tx.Commit(); err != nil {
			tx.Rollback() //nolint:errcheck
		}
		buf = buf[:0]
	}
}

// --- End reports ---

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

	sqlDB, err := database.DB()
	if err != nil {
		log.Fatalf("unwrap db: %v", err)
	}
	sqlDB.Exec("PRAGMA journal_mode=WAL")
	sqlDB.Exec("PRAGMA synchronous=NORMAL")
	if _, err := sqlDB.Exec(`CREATE TABLE IF NOT EXISTS song_reactions (
		song_id  TEXT NOT NULL,
		emoji    TEXT NOT NULL,
		count    INTEGER NOT NULL DEFAULT 0,
		title    TEXT,
		artist   TEXT,
		last_at  INTEGER,
		PRIMARY KEY (song_id, emoji)
	)`); err != nil {
		log.Fatalf("create song_reactions: %v", err)
	}
	if _, err := sqlDB.Exec(`CREATE TABLE IF NOT EXISTS song_reports (
		song_id     TEXT PRIMARY KEY,
		count       INTEGER NOT NULL DEFAULT 0,
		title       TEXT,
		artist      TEXT,
		last_reason TEXT,
		last_at     INTEGER
	)`); err != nil {
		log.Fatalf("create song_reports: %v", err)
	}
	sqlDB.Exec(`ALTER TABLE song_reports ADD COLUMN last_reason TEXT`) // no-op if column exists

	if _, err := sqlDB.Exec(`CREATE TABLE IF NOT EXISTS art_cache (
		video_id   TEXT PRIMARY KEY,
		title      TEXT NOT NULL DEFAULT '',
		artist     TEXT NOT NULL DEFAULT '',
		status     TEXT NOT NULL DEFAULT 'pending',
		url        TEXT NOT NULL DEFAULT '',
		checked_at INTEGER NOT NULL DEFAULT 0
	)`); err != nil {
		log.Fatalf("create art_cache: %v", err)
	}

	startLimiterCleanup(reactionLimiter, broadcastWindow)
	startLimiterCleanup(reactionDbLimiter, dbWriteWindow)
	startLimiterCleanup(reportLimiter, reportWindow)
	go runReactionFlusher(sqlDB)
	go runReportFlusher(sqlDB)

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

	// Build reverse video lookup: video_id → r2_key (for art title/artist lookup)
	revVideoLookup := loadReverseVideoLookup(videoLookupPath)

	// Art worker: background Kling generation, completely isolated from HLS.
	// Art files go into the HLS bucket (the publicly accessible one).
	// r2PublicBase already includes the "/hls" path prefix, so strip it to get the bucket root.
	hlsPrefix := strings.TrimRight(getEnv("R2_HLS_PREFIX", "hls/"), "/")
	artR2Base := strings.TrimSuffix(r2PublicBase, "/"+hlsPrefix)
	var artWorker *art.Worker
	if replicateToken := getEnv("REPLICATE_API_TOKEN", ""); replicateToken != "" {
		artWorker = art.NewWorker(sqlDB, h, s3c, hlsBucket, artR2Base, replicateToken)
	} else {
		slog.Warn("REPLICATE_API_TOKEN not set — art enhancement disabled")
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	var wg sync.WaitGroup

	// 0. SSE HTTP server
	sseAddr := getEnv("SSE_ADDR", ":8081")
	mux := http.NewServeMux()
	mux.HandleFunc("/", handleIndex(h, hlsDir))
	mux.HandleFunc("/thumb", handleThumb(sqlDB, h, artWorker, revVideoLookup))
	mux.HandleFunc("/react", handleReact(h))
	mux.HandleFunc("/report", handleReport(h))
	mux.HandleFunc("/alexa", handleAlexa(r2PublicBase+"/playlist.m3u8"))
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

	// 1. FFmpeg: single persistent encoder fed by a PCM feeder goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		ffmpeg.Run(ctx, sched.NextURL, sched.SkipCh())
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

	// 6. Art enhancement worker (Kling, fully isolated from HLS)
	if artWorker != nil {
		artWorker.PruneOrphaned(ctx)
		artWorker.RequeuePending(ctx)
		wg.Add(1)
		go func() {
			defer wg.Done()
			artWorker.Run(ctx)
		}()
	}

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

// loadReverseVideoLookup reads video_lookup.json (r2_key → video_id) and
// returns the inverse map (video_id → r2_key) for art title/artist lookups.
func loadReverseVideoLookup(path string) map[string]string {
	data, err := os.ReadFile(path)
	if err != nil {
		return map[string]string{}
	}
	var fwd map[string]string
	if err := json.Unmarshal(data, &fwd); err != nil {
		return map[string]string{}
	}
	rev := make(map[string]string, len(fwd))
	for r2Key, videoID := range fwd {
		rev[videoID] = r2Key
	}
	return rev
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

func handleAlexa(streamURL string) http.HandlerFunc {
	type alexaRequest struct {
		Request struct {
			Type   string `json:"type"`
			Intent struct {
				Name string `json:"name"`
			} `json:"intent"`
		} `json:"request"`
	}
	ack := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"version":"1.0","response":{}}`)) //nolint:errcheck
	}
	play := func(w http.ResponseWriter, behavior string) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"version": "1.0",
			"response": map[string]any{
				"directives": []map[string]any{{
					"type":         "AudioPlayer.Play",
					"playBehavior": behavior,
					"audioItem": map[string]any{
						"stream": map[string]any{
							"url":                  streamURL,
							"token":                "sc-stream",
							"offsetInMilliseconds": 0,
						},
					},
				}},
				"shouldEndSession": true,
			},
		})
	}
	stop := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"version": "1.0",
			"response": map[string]any{
				"directives":       []map[string]any{{"type": "AudioPlayer.Stop"}},
				"shouldEndSession": true,
			},
		})
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req alexaRequest
		json.NewDecoder(r.Body).Decode(&req) //nolint:errcheck
		switch req.Request.Type {
		case "LaunchRequest",
			"PlaybackController.PlayCommandIssued":
			play(w, "REPLACE_ALL")
		case "IntentRequest":
			switch req.Request.Intent.Name {
			case "AMAZON.PauseIntent",
				"AMAZON.StopIntent",
				"AMAZON.CancelIntent",
				"PlaybackController.PauseCommandIssued":
				stop(w)
			case "AMAZON.ResumeIntent",
				"PlaybackController.NextCommandIssued",
				"PlaybackController.PreviousCommandIssued":
				play(w, "REPLACE_ALL")
			default:
				play(w, "REPLACE_ALL")
			}
		case "AudioPlayer.PlaybackNearlyFinished":
			play(w, "ENQUEUE")
		case "AudioPlayer.PlaybackStarted",
			"AudioPlayer.PlaybackFinished",
			"AudioPlayer.PlaybackStopped",
			"AudioPlayer.PlaybackFailed",
			"SessionEndedRequest":
			ack(w)
		default:
			ack(w)
		}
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
