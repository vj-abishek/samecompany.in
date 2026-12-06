package cleaner

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type Config struct {
	Bucket    string
	Prefix    string
	RetainFor time.Duration // segments newer than this are kept
	Interval  time.Duration // how often to sweep
}

func (c *Config) setDefaults() {
	if c.RetainFor == 0 {
		c.RetainFor = 5 * time.Minute
	}
	if c.Interval == 0 {
		c.Interval = 4 * time.Hour
	}
}

type Cleaner struct {
	cfg Config
	s3c *s3.Client
}

func New(cfg Config, s3c *s3.Client) *Cleaner {
	cfg.setDefaults()
	return &Cleaner{cfg: cfg, s3c: s3c}
}

func (c *Cleaner) Run(ctx context.Context) {
	c.sweep(ctx) // immediate sweep on startup, then every Interval
	ticker := time.NewTicker(c.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.sweep(ctx)
		}
	}
}

func (c *Cleaner) sweep(ctx context.Context) {
	cutoff := time.Now().Add(-c.cfg.RetainFor)
	start := time.Now()

	var toDelete []types.ObjectIdentifier
	var kept int

	paginator := s3.NewListObjectsV2Paginator(c.s3c, &s3.ListObjectsV2Input{
		Bucket: aws.String(c.cfg.Bucket),
		Prefix: aws.String(c.cfg.Prefix),
	})

	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			slog.Error("cleaner: list objects failed", "err", err)
			return
		}
		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)
			if !strings.HasSuffix(key, ".ts") {
				continue
			}
			if obj.LastModified != nil && obj.LastModified.After(cutoff) {
				kept++
				continue
			}
			toDelete = append(toDelete, types.ObjectIdentifier{Key: obj.Key})
		}
	}

	if len(toDelete) == 0 {
		slog.Info("cleaner: nothing to delete", "kept", kept)
		return
	}

	deleted := 0
	for i := 0; i < len(toDelete); i += 1000 {
		end := i + 1000
		if end > len(toDelete) {
			end = len(toDelete)
		}
		batch := toDelete[i:end]
		out, err := c.s3c.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: aws.String(c.cfg.Bucket),
			Delete: &types.Delete{Objects: batch, Quiet: aws.Bool(true)},
		})
		if err != nil {
			slog.Error("cleaner: delete batch failed", "err", err)
			return
		}
		if len(out.Errors) > 0 {
			for _, e := range out.Errors {
				slog.Warn("cleaner: delete error", "key", aws.ToString(e.Key), "msg", aws.ToString(e.Message))
			}
		}
		deleted += len(batch) - len(out.Errors)
	}

	slog.Info("cleaner: sweep done", "deleted", deleted, "kept", kept, "took", time.Since(start).Round(time.Millisecond))
}
