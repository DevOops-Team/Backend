package handler

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/DevOops-Team/Backend/internal/model"
)

func archiveFile(name, body string) model.ModelFile {
	hash := sha256.Sum256([]byte(body))
	return model.ModelFile{Name: name, Size: int64(len(body)), SHA256: hex.EncodeToString(hash[:])}
}
func TestCheckpointZIPContainsEveryFile(t *testing.T) {
	payload := map[string]string{"rank-0.pt": "first shard", "rank-1.pt": "second shard", "nested/config.json": "{}"}
	files := []model.ModelFile{archiveFile("rank-0.pt", payload["rank-0.pt"]), archiveFile("rank-1.pt", payload["rank-1.pt"]), archiveFile("nested/config.json", payload["nested/config.json"])}
	var output bytes.Buffer
	err := writeCheckpointZIP(&output, files, func(file model.ModelFile) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(payload[file.Name])), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	archive, err := zip.NewReader(bytes.NewReader(output.Bytes()), int64(output.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if len(archive.File) != len(files) {
		t.Fatalf("archive contains %d files", len(archive.File))
	}
	for _, file := range archive.File {
		input, err := file.Open()
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(input)
		_ = input.Close()
		if err != nil || string(got) != payload[file.Name] {
			t.Fatalf("invalid contents for %s", file.Name)
		}
	}
}
func TestCheckpointZIPRejectsUnsafeEntriesBeforeWriting(t *testing.T) {
	for _, name := range []string{"../a", "/a", "dir/../a", "a\\b", "C:a", "a\nb", ""} {
		var output bytes.Buffer
		err := writeCheckpointZIP(&output, []model.ModelFile{{Name: name, Size: 0}}, func(model.ModelFile) (io.ReadCloser, error) { t.Fatal("unsafe entry opened"); return nil, nil })
		if err == nil || output.Len() != 0 {
			t.Fatalf("unsafe name %q accepted", name)
		}
	}
}
func TestCheckpointZIPDoesNotFinalizeInvalidContents(t *testing.T) {
	for _, body := range []string{"short", "same length but wrong"} {
		file := archiveFile("model.pt", "expected model bytes")
		var output bytes.Buffer
		err := writeCheckpointZIP(&output, []model.ModelFile{file}, func(model.ModelFile) (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(body)), nil })
		if err == nil {
			t.Fatal("invalid body accepted")
		}
		if _, err := zip.NewReader(bytes.NewReader(output.Bytes()), int64(output.Len())); err == nil {
			t.Fatal("invalid transfer finalized as ZIP")
		}
	}
}

type checkpointDownloadFixture struct{ JobService }

func (checkpointDownloadFixture) Checkpoint(context.Context, string, int, int64) (model.TrainedModel, error) {
	return model.TrainedModel{Files: []model.ModelFile{{Name: "model.pt", Size: 4}}}, nil
}
func (checkpointDownloadFixture) CheckpointFileURL(context.Context, string, int, int64, string) (string, error) {
	return "https://example.s3.amazonaws.com/model.pt?X-Amz-Signature=test", nil
}
func TestCheckpointDownloadRedirectsSingleFile(t *testing.T) {
	response := get(newRouter(checkpointDownloadFixture{}), "/api/jobs/example/checkpoints/1/100/download")
	if response.Code != http.StatusFound || response.Header().Get("Cache-Control") != "no-store" || !strings.HasPrefix(response.Header().Get("Location"), "https://example.s3.amazonaws.com/") {
		t.Fatalf("download response = %d %v", response.Code, response.Header())
	}
	for _, endpoint := range []string{"/api/jobs/example/checkpoints/x/100/download", "/api/jobs/example/checkpoints/0/100/download"} {
		if got := get(newRouter(checkpointDownloadFixture{}), endpoint); got.Code != http.StatusBadRequest {
			t.Fatalf("invalid identity status %d", got.Code)
		}
	}
}
