package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/joho/godotenv"
	"github.com/spf13/cobra"
	"gorm.io/gorm"

	"samecompany/internal/db"
	"samecompany/internal/r2"
)

var (
	database *gorm.DB
	s3Client *s3.Client
	bucket   string
)

func main() {
	godotenv.Load()

	var err error
	dbPath := getEnv("DB_PATH", "./scheduler.db")
	database, err = db.Open(dbPath)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	if err := db.SeedBlocks(database); err != nil {
		log.Fatalf("seed blocks: %v", err)
	}

	bucket = mustEnv("R2_BUCKET_NAME")
	s3Client = newS3Client()

	root := &cobra.Command{Use: "cli"}
	root.AddCommand(songCmd(), blockCmd(), rjdropCmd(), streamCmd())
	if err := root.Execute(); err != nil {
		os.Exit(1)
	}
}

// ── song commands ──────────────────────────────────────────────────

func songCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "song", Short: "Manage songs"}

	// song add
	add := &cobra.Command{Use: "add", Short: "Upload and register a song"}
	var addFile, addTitle, addArtist, addLang string
	var addBlocks []string
	var addWeight int
	add.Flags().StringVar(&addFile, "file", "", "Path to .mp4 file (required)")
	add.Flags().StringVar(&addTitle, "title", "", "Song title (required)")
	add.Flags().StringVar(&addArtist, "artist", "", "Artist name (required)")
	add.Flags().StringVar(&addLang, "language", "tamil", "Language (tamil|instrumental|english)")
	add.Flags().StringArrayVar(&addBlocks, "block", nil, "Block(s) to link to, e.g. --block evening --block night")
	add.Flags().IntVar(&addWeight, "weight", 5, "Weight for linked blocks (1–10)")
	add.MarkFlagRequired("file")
	add.MarkFlagRequired("title")
	add.MarkFlagRequired("artist")
	add.RunE = func(cmd *cobra.Command, args []string) error {
		dur, err := probeDuration(addFile)
		if err != nil {
			return fmt.Errorf("probe duration: %w", err)
		}

		slug := toSlug(addArtist + "-" + addTitle)
		key := "songs/" + slug + ".mp4"

		fmt.Printf("Uploading %s → %s ...\n", addFile, key)
		if err := r2.Upload(context.Background(), s3Client, bucket, key, addFile); err != nil {
			return fmt.Errorf("upload: %w", err)
		}

		song := db.Song{
			Title:        addTitle,
			Artist:       addArtist,
			Language:     addLang,
			DurationSecs: dur,
			R2Key:        key,
		}
		if err := database.Create(&song).Error; err != nil {
			return fmt.Errorf("create song: %w", err)
		}
		fmt.Printf("Created song id=%d  key=%s  duration=%ds\n", song.ID, key, dur)

		for _, blockName := range addBlocks {
			var blk db.Block
			if err := database.Where("name = ?", blockName).First(&blk).Error; err != nil {
				fmt.Printf("warning: block %q not found, skipping\n", blockName)
				continue
			}
			bs := db.BlockSong{BlockID: blk.ID, SongID: song.ID, Weight: addWeight}
			if err := database.Save(&bs).Error; err != nil {
				fmt.Printf("warning: could not link to block %q: %v\n", blockName, err)
				continue
			}
			fmt.Printf("Linked to block %q with weight %d\n", blockName, addWeight)
		}
		return nil
	}

	// song link
	link := &cobra.Command{Use: "link", Short: "Link a song to a block"}
	var linkID uint
	var linkBlock string
	var linkWeight int
	link.Flags().UintVar(&linkID, "id", 0, "Song ID (required)")
	link.Flags().StringVar(&linkBlock, "block", "", "Block name (required)")
	link.Flags().IntVar(&linkWeight, "weight", 5, "Weight 1–10")
	link.MarkFlagRequired("id")
	link.MarkFlagRequired("block")
	link.RunE = func(cmd *cobra.Command, args []string) error {
		var blk db.Block
		if err := database.Where("name = ?", linkBlock).First(&blk).Error; err != nil {
			return fmt.Errorf("block not found: %s", linkBlock)
		}
		bs := db.BlockSong{BlockID: blk.ID, SongID: linkID, Weight: linkWeight}
		if err := database.Save(&bs).Error; err != nil {
			return fmt.Errorf("link: %w", err)
		}
		fmt.Printf("Linked song %d to block %s with weight %d\n", linkID, linkBlock, linkWeight)
		return nil
	}

	// song unlink
	unlink := &cobra.Command{Use: "unlink", Short: "Remove a song from a block"}
	var unlinkID uint
	var unlinkBlock string
	unlink.Flags().UintVar(&unlinkID, "id", 0, "Song ID (required)")
	unlink.Flags().StringVar(&unlinkBlock, "block", "", "Block name (required)")
	unlink.MarkFlagRequired("id")
	unlink.MarkFlagRequired("block")
	unlink.RunE = func(cmd *cobra.Command, args []string) error {
		var blk db.Block
		if err := database.Where("name = ?", unlinkBlock).First(&blk).Error; err != nil {
			return fmt.Errorf("block not found: %s", unlinkBlock)
		}
		if err := database.Delete(&db.BlockSong{}, "block_id = ? AND song_id = ?", blk.ID, unlinkID).Error; err != nil {
			return fmt.Errorf("unlink: %w", err)
		}
		fmt.Printf("Unlinked song %d from block %s\n", unlinkID, unlinkBlock)
		return nil
	}

	// song list
	list := &cobra.Command{Use: "list", Short: "List all songs"}
	list.RunE = func(cmd *cobra.Command, args []string) error {
		var songs []db.Song
		if err := database.Find(&songs).Error; err != nil {
			return err
		}
		fmt.Printf("%-6s %-30s %-20s %-14s %s\n", "ID", "Title", "Artist", "Language", "Duration")
		fmt.Println(strings.Repeat("-", 80))
		for _, s := range songs {
			fmt.Printf("%-6d %-30s %-20s %-14s %ds\n", s.ID, s.Title, s.Artist, s.Language, s.DurationSecs)
		}
		return nil
	}

	cmd.AddCommand(add, link, unlink, list)
	return cmd
}

// ── block commands ─────────────────────────────────────────────────

func blockCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "block", Short: "Block info"}

	songs := &cobra.Command{Use: "songs", Short: "List songs in a block"}
	var blockName string
	songs.Flags().StringVar(&blockName, "name", "", "Block name (required)")
	songs.MarkFlagRequired("name")
	songs.RunE = func(cmd *cobra.Command, args []string) error {
		var blk db.Block
		if err := database.Where("name = ?", blockName).First(&blk).Error; err != nil {
			return fmt.Errorf("block not found: %s", blockName)
		}

		var rows []struct {
			SongID uint
			Weight int
			Title  string
			Artist string
		}
		database.Table("block_songs").
			Select("block_songs.song_id, block_songs.weight, songs.title, songs.artist").
			Joins("JOIN songs ON songs.id = block_songs.song_id").
			Where("block_songs.block_id = ?", blk.ID).
			Scan(&rows)

		fmt.Printf("Songs in block: %s\n", blockName)
		fmt.Printf("%-6s %-30s %-20s %s\n", "ID", "Title", "Artist", "Weight")
		fmt.Println(strings.Repeat("-", 65))
		for _, r := range rows {
			fmt.Printf("%-6d %-30s %-20s %d\n", r.SongID, r.Title, r.Artist, r.Weight)
		}
		return nil
	}

	cmd.AddCommand(songs)
	return cmd
}

// ── rjdrop commands ────────────────────────────────────────────────

func rjdropCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "rjdrop", Short: "Manage RJ drops"}

	add := &cobra.Command{Use: "add", Short: "Upload and register an RJ drop"}
	var addFile, addTrigger, addBlock string
	add.Flags().StringVar(&addFile, "file", "", "Path to .mp4 file (required)")
	add.Flags().StringVar(&addTrigger, "trigger", "between_songs", "Trigger: block_start|between_songs")
	add.Flags().StringVar(&addBlock, "block", "", "Block name (optional, blank = any block)")
	add.MarkFlagRequired("file")
	add.RunE = func(cmd *cobra.Command, args []string) error {
		dur, err := probeDuration(addFile)
		if err != nil {
			return err
		}

		name := filepath.Base(addFile)
		key := "rj-drops/" + name

		fmt.Printf("Uploading %s → %s ...\n", addFile, key)
		if err := r2.Upload(context.Background(), s3Client, bucket, key, addFile); err != nil {
			return err
		}

		drop := db.RJDrop{
			R2Key:        key,
			Trigger:      addTrigger,
			DurationSecs: dur,
		}

		if addBlock != "" {
			var blk db.Block
			if err := database.Where("name = ?", addBlock).First(&blk).Error; err != nil {
				return fmt.Errorf("block not found: %s", addBlock)
			}
			drop.BlockID = &blk.ID
		}

		if err := database.Create(&drop).Error; err != nil {
			return err
		}
		fmt.Printf("Created rjdrop id=%d  key=%s\n", drop.ID, key)
		return nil
	}

	cmd.AddCommand(add)
	return cmd
}

// ── stream commands ────────────────────────────────────────────────

func streamCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "stream", Short: "Stream controls"}

	skip := &cobra.Command{
		Use:   "skip",
		Short: "Skip the current song and play the next one",
		RunE: func(cmd *cobra.Command, args []string) error {
			var state db.StreamState
			if err := database.Preload("CurrentSong").First(&state, 1).Error; err != nil {
				return fmt.Errorf("no stream state found: %w", err)
			}
			fmt.Printf("Skipping: %s — %s\n", state.CurrentSong.Artist, state.CurrentSong.Title)
			state.SkipRequested = true
			if err := database.Save(&state).Error; err != nil {
				return fmt.Errorf("update state: %w", err)
			}
			fmt.Println("Done — next song will start within a few seconds.")
			return nil
		},
	}

	status := &cobra.Command{
		Use:   "status",
		Short: "Show current stream status",
		RunE: func(cmd *cobra.Command, args []string) error {
			var state db.StreamState
			if err := database.Preload("CurrentSong").Preload("CurrentBlock").Preload("NextSong").First(&state, 1).Error; err != nil {
				return fmt.Errorf("no stream state found: %w", err)
			}
			elapsed := time.Since(state.SongStartedAt)
			remaining := time.Duration(state.CurrentSong.DurationSecs)*time.Second - elapsed
			if remaining < 0 {
				remaining = 0
			}
			fmt.Printf("Block:     %s\n", state.CurrentBlock.Name)
			fmt.Printf("Now:       %s — %s\n", state.CurrentSong.Artist, state.CurrentSong.Title)
			fmt.Printf("Elapsed:   %s\n", elapsed.Round(time.Second))
			fmt.Printf("Remaining: %s\n", remaining.Round(time.Second))
			if state.NextSong != nil {
				fmt.Printf("Next:      %s — %s\n", state.NextSong.Artist, state.NextSong.Title)
			}
			return nil
		},
	}

	cmd.AddCommand(skip, status)
	return cmd
}

// ── helpers ────────────────────────────────────────────────────────

func probeDuration(path string) (int, error) {
	out, err := exec.Command("ffprobe",
		"-v", "error",
		"-show_entries", "format=duration",
		"-of", "default=noprint_wrappers=1:nokey=1",
		path,
	).Output()
	if err != nil {
		return 0, err
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(string(out)), 64)
	if err != nil {
		return 0, err
	}
	return int(f), nil
}

func toSlug(s string) string {
	s = strings.ToLower(s)
	replacer := strings.NewReplacer(" ", "-", "_", "-", "'", "", ",", "", ".", "")
	return replacer.Replace(s)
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
