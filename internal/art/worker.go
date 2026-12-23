package art

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"samecompany/internal/hub"
)

// Worker processes Kling art generation jobs in a single background goroutine.
// It never blocks the HLS pipeline — Enqueue drops silently if the queue is full.
type Worker struct {
	queue  chan string
	db     *sql.DB
	hub    *hub.Hub
	s3c    *s3.Client
	bucket string // R2_BUCKET_NAME
	r2Base string // R2_PUBLIC_URL (e.g. https://cdn.samecompany.in)
	token  string // REPLICATE_API_TOKEN
}

func NewWorker(db *sql.DB, h *hub.Hub, s3c *s3.Client, bucket, r2Base, token string) *Worker {
	return &Worker{
		queue:  make(chan string, 256),
		db:     db,
		hub:    h,
		s3c:    s3c,
		bucket: bucket,
		r2Base: r2Base,
		token:  token,
	}
}

// Enqueue submits a video_id for processing. Non-blocking — drops if queue is full.
func (w *Worker) Enqueue(videoID string) {
	select {
	case w.queue <- videoID:
	default:
	}
}

// PruneOrphaned deletes art_cache rows whose R2 file no longer exists.
// Called once at startup, same pattern as the HLS cleaner.
func (w *Worker) PruneOrphaned(ctx context.Context) {
	rows, err := w.db.QueryContext(ctx, `SELECT video_id FROM art_cache WHERE status='done'`)
	if err != nil {
		slog.Error("art: prune query", "err", err)
		return
	}
	defer rows.Close()
	var orphans []string
	for rows.Next() {
		var id string
		if rows.Scan(&id) != nil {
			continue
		}
		_, err := w.s3c.HeadObject(ctx, &s3.HeadObjectInput{
			Bucket: aws.String(w.bucket),
			Key:    aws.String("art/" + id + ".jpg"),
		})
		if err != nil {
			orphans = append(orphans, id)
		}
	}
	rows.Close()
	for _, id := range orphans {
		w.db.ExecContext(ctx, `DELETE FROM art_cache WHERE video_id=?`, id) //nolint:errcheck
		slog.Info("art: pruned orphaned row", "video_id", id)
	}
	if len(orphans) > 0 {
		slog.Info("art: prune complete", "orphans", len(orphans))
	}
}

// RequeuePending re-enqueues all pending/processing rows from art_cache.
// Call once at startup to recover from crashes.
func (w *Worker) RequeuePending(ctx context.Context) {
	rows, err := w.db.QueryContext(ctx,
		`SELECT video_id FROM art_cache WHERE status IN ('pending','processing')`)
	if err != nil {
		slog.Error("art: requeue pending query", "err", err)
		return
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id string
		if rows.Scan(&id) == nil {
			w.Enqueue(id)
			n++
		}
	}
	if n > 0 {
		slog.Info("art: re-enqueued pending jobs", "count", n)
	}
}

// Run is the single goroutine consumer. Call via go worker.Run(ctx).
func (w *Worker) Run(ctx context.Context) {
	slog.Info("art: worker started")
	for {
		select {
		case <-ctx.Done():
			slog.Info("art: worker stopped")
			return
		case videoID := <-w.queue:
			w.process(ctx, videoID)
		}
	}
}

func (w *Worker) process(ctx context.Context, videoID string) {
	// Skip if already done
	var status string
	err := w.db.QueryRowContext(ctx,
		`SELECT status FROM art_cache WHERE video_id = ?`, videoID).Scan(&status)
	if err == nil && status == "done" {
		return
	}

	// Read title/artist stored when the row was inserted
	var title, artist string
	w.db.QueryRowContext(ctx, //nolint:errcheck
		`SELECT title, artist FROM art_cache WHERE video_id = ?`, videoID).Scan(&title, &artist)

	// Use background context for DB writes so status always lands even during shutdown.
	// The job context (ctx) is only used for the actual Kling/R2 work.
	bg := context.Background()

	w.db.ExecContext(bg, //nolint:errcheck
		`UPDATE art_cache SET status='processing', checked_at=unixepoch() WHERE video_id=?`, videoID)

	r2URL, err := Generate(ctx, videoID, title, artist, w.token, w.s3c, w.bucket, w.r2Base)
	if err != nil {
		slog.Error("art: generate failed", "video_id", videoID, "err", err)
		w.db.ExecContext(bg, //nolint:errcheck
			`UPDATE art_cache SET status='failed', checked_at=unixepoch() WHERE video_id=?`, videoID)
		return
	}

	w.db.ExecContext(bg, //nolint:errcheck
		`UPDATE art_cache SET status='done', url=?, checked_at=unixepoch() WHERE video_id=?`, r2URL, videoID)

	data, _ := json.Marshal(map[string]string{"video_id": videoID, "url": r2URL})
	w.hub.Broadcast("art-ready", data)

	slog.Info("art: done", "video_id", videoID, "url", r2URL)
}
