package art

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const fluxEndpoint = "https://api.replicate.com/v1/models/black-forest-labs/flux-kontext-pro/predictions"

func buildPrompt() string {
	return `Remove YouTube UI elements from this thumbnail: play button icon, red YouTube logo, channel name watermark, subscriber count, view count, like count, progress bar, timestamp. Also remove black or blurred letterbox bars on any edge.

Do not add, generate or render any text whatsoever. Do not change anything else. The person, their face, clothing and pose must remain identical. Keep the original colours, lighting and background.`
}

type fluxRequest struct {
	Input struct {
		Prompt           string `json:"prompt"`
		InputImage       string `json:"input_image"`
		AspectRatio      string `json:"aspect_ratio"`
		OutputFormat     string `json:"output_format"`
		SafetyTolerance  int    `json:"safety_tolerance"`
		PromptUpsampling bool   `json:"prompt_upsampling"`
	} `json:"input"`
}

type fluxResponse struct {
	Status string          `json:"status"`
	Output json.RawMessage `json:"output"`
	Error  *string         `json:"error"`
}

// Generate calls Flux Kontext Pro, downloads the result, compresses it, uploads to R2,
// and returns the public R2 URL.
func Generate(ctx context.Context, videoID, title, artist, token string, s3c *s3.Client, bucket, r2Base string) (string, error) {
	thumbURL := "https://i.ytimg.com/vi/" + videoID + "/hqdefault.jpg"

	var req fluxRequest
	req.Input.Prompt = buildPrompt()
	req.Input.InputImage = thumbURL
	req.Input.AspectRatio = "1:1"
	req.Input.OutputFormat = "jpg"
	req.Input.SafetyTolerance = 2
	req.Input.PromptUpsampling = false

	body, err := json.Marshal(req)
	if err != nil {
		return "", fmt.Errorf("marshal request: %w", err)
	}

	httpClient := &http.Client{Timeout: 120 * time.Second}

	httpReq, err := http.NewRequestWithContext(ctx, "POST", fluxEndpoint, bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("build request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+token)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Prefer", "wait")

	slog.Info("art: calling Flux Kontext Pro", "video_id", videoID, "title", title, "artist", artist)

	resp, err := httpClient.Do(httpReq)
	if err != nil {
		return "", fmt.Errorf("flux request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == 202 {
		return "", fmt.Errorf("flux timed out (still processing after 120s)")
	}
	if resp.StatusCode != 200 && resp.StatusCode != 201 {
		b, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("flux http %d: %s", resp.StatusCode, b)
	}

	var result fluxResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", fmt.Errorf("decode response: %w", err)
	}
	if result.Status != "succeeded" {
		errMsg := "unknown error"
		if result.Error != nil {
			errMsg = *result.Error
		}
		return "", fmt.Errorf("flux status %s: %s", result.Status, errMsg)
	}
	// Output is either a plain string or a []string depending on API version.
	var outputURL string
	if err := json.Unmarshal(result.Output, &outputURL); err != nil {
		var arr []string
		if err2 := json.Unmarshal(result.Output, &arr); err2 != nil || len(arr) == 0 {
			return "", fmt.Errorf("flux returned no output")
		}
		outputURL = arr[0]
	}
	slog.Info("art: Flux succeeded", "video_id", videoID, "output_url", outputURL)

	// Download the JPEG from Replicate's temporary URL (60s timeout, context-aware)
	dlClient := &http.Client{Timeout: 60 * time.Second}
	dlReq, err := http.NewRequestWithContext(ctx, "GET", outputURL, nil)
	if err != nil {
		return "", fmt.Errorf("build download request: %w", err)
	}
	dlResp, err := dlClient.Do(dlReq)
	if err != nil {
		return "", fmt.Errorf("download output: %w", err)
	}
	defer dlResp.Body.Close()

	tmpIn, err := os.CreateTemp("", "art_"+videoID+"_*.jpg")
	if err != nil {
		return "", fmt.Errorf("create tmp file: %w", err)
	}
	tmpInPath := tmpIn.Name()
	defer os.Remove(tmpInPath)

	if _, err := io.Copy(tmpIn, dlResp.Body); err != nil {
		tmpIn.Close()
		return "", fmt.Errorf("write tmp file: %w", err)
	}
	tmpIn.Close()

	// Resize to 800×800 JPEG (Flux already outputs 1:1)
	tmpOutPath := filepath.Join(os.TempDir(), "art_out_"+videoID+".jpg")
	defer os.Remove(tmpOutPath)

	ffmpegCmd := exec.CommandContext(ctx, "ffmpeg", "-y",
		"-i", tmpInPath,
		"-vf", "scale=800:800",
		"-q:v", "3",
		tmpOutPath,
	)
	if out, err := ffmpegCmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("ffmpeg compress: %w: %s", err, out)
	}

	// Upload to R2
	jpegFile, err := os.Open(tmpOutPath)
	if err != nil {
		return "", fmt.Errorf("open jpeg: %w", err)
	}
	defer jpegFile.Close()

	r2Key := "art/" + videoID + ".jpg"
	if _, err := s3c.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(bucket),
		Key:         aws.String(r2Key),
		Body:        jpegFile,
		ContentType: aws.String("image/jpeg"),
	}); err != nil {
		return "", fmt.Errorf("r2 upload: %w", err)
	}

	publicURL := r2Base + "/" + r2Key
	slog.Info("art: uploaded to R2", "video_id", videoID, "url", publicURL)
	return publicURL, nil
}
