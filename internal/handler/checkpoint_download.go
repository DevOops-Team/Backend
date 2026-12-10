package handler

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/service"
	"github.com/gin-gonic/gin"
)

var checkpointDownloadHTTP = &http.Client{
	Transport: &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 20 * time.Second,
		IdleConnTimeout:       90 * time.Second,
		MaxIdleConns:          20,
		MaxIdleConnsPerHost:   4,
	},
	CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if req.URL.Scheme != "https" || len(via) >= 5 {
			return errors.New("invalid checkpoint redirect")
		}
		return nil
	},
}

// One file keeps the direct S3 download. Multiple files are streamed as an
// uncompressed ZIP, so no complete model is buffered in server memory or disk.
func (h *jobHandler) checkpointDownload(c *gin.Context) {
	gen, step, ok := checkpointParams(c)
	if !ok {
		return
	}
	if gen < 1 || step < 0 {
		fail(c, &service.Error{Kind: service.KindInvalid, Msg: "invalid checkpoint identity"})
		return
	}
	ctx := c.Request.Context()
	manifest, err := h.jobs.Checkpoint(ctx, c.Param("id"), gen, step)
	if err != nil {
		fail(c, err)
		return
	}
	if len(manifest.Files) == 0 {
		fail(c, &service.Error{Kind: service.KindNotFound, Msg: "checkpoint has no downloadable files"})
		return
	}
	if err := validateCheckpointFiles(manifest.Files); err != nil {
		fail(c, &service.Error{Kind: service.KindUpstream, Msg: "invalid checkpoint file manifest"})
		return
	}
	if len(manifest.Files) == 1 {
		target, err := h.jobs.CheckpointFileURL(ctx, c.Param("id"), gen, step, manifest.Files[0].Name)
		if err != nil {
			fail(c, err)
			return
		}
		c.Header("Cache-Control", "no-store")
		c.Redirect(http.StatusFound, target)
		return
	}
	output := &checkpointZIPResponse{ctx: c, filename: fmt.Sprintf("checkpoint-g%d-step%d.zip", gen, step)}
	err = writeCheckpointZIP(output, manifest.Files, func(file model.ModelFile) (io.ReadCloser, error) {
		signed, err := h.jobs.CheckpointFileURL(ctx, c.Param("id"), gen, step, file.Name)
		if err != nil {
			return nil, errors.New("checkpoint file could not be resolved")
		}
		parsed, err := url.Parse(signed)
		if err != nil || parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.User != nil {
			return nil, errors.New("invalid checkpoint file URL")
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, signed, nil)
		if err != nil {
			return nil, errors.New("checkpoint request could not be created")
		}
		response, err := checkpointDownloadHTTP.Do(request)
		if err != nil {
			return nil, errors.New("checkpoint storage request failed")
		}
		if response.StatusCode != http.StatusOK || (response.ContentLength >= 0 && response.ContentLength != file.Size) {
			_ = response.Body.Close()
			return nil, errors.New("checkpoint storage returned an invalid file")
		}
		return response.Body, nil
	})
	if err != nil {
		// Never include the signed URL or storage error text in public output/logs.
		if !output.started {
			fail(c, &service.Error{Kind: service.KindUpstream, Msg: "checkpoint download failed"})
		} else {
			c.Header("X-Archive-Error", "download-incomplete")
			c.Abort()
			slog.WarnContext(ctx, "checkpoint ZIP transfer incomplete", "job_id", c.Param("id"), "generation", gen, "step", step)
		}
	}
}

type checkpointZIPResponse struct {
	ctx      *gin.Context
	filename string
	started  bool
}

func (w *checkpointZIPResponse) Write(data []byte) (int, error) {
	if !w.started {
		w.ctx.Header("Content-Type", "application/zip")
		w.ctx.Header("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": w.filename}))
		w.ctx.Header("Cache-Control", "no-store")
		w.ctx.Header("X-Content-Type-Options", "nosniff")
		w.ctx.Header("Trailer", "X-Archive-Error")
		w.started = true
	}
	return w.ctx.Writer.Write(data)
}

func validateCheckpointFiles(files []model.ModelFile) error {
	seen := make(map[string]bool, len(files))
	for _, file := range files {
		if file.Name == "" || !utf8.ValidString(file.Name) || path.IsAbs(file.Name) ||
			path.Clean(file.Name) != file.Name || file.Name == "." || file.Name == ".." ||
			strings.HasPrefix(file.Name, "../") || strings.ContainsAny(file.Name, "\\:\x00\r\n") ||
			len(file.Name) > 65535 || seen[file.Name] || file.Size < 0 || file.Size >= 1<<62 {
			return errors.New("invalid checkpoint entry")
		}
		if file.SHA256 != "" {
			decoded, err := hex.DecodeString(file.SHA256)
			if err != nil || len(decoded) != sha256.Size {
				return errors.New("invalid checkpoint checksum")
			}
		}
		seen[file.Name] = true
	}
	return nil
}

// The central directory is written only after every file passes size and SHA-256
// checks. A failed transfer cannot produce a valid, silently incomplete ZIP.
func writeCheckpointZIP(output io.Writer, files []model.ModelFile, open func(model.ModelFile) (io.ReadCloser, error)) error {
	if err := validateCheckpointFiles(files); err != nil {
		return err
	}
	archive := zip.NewWriter(output)
	for _, file := range files {
		input, err := open(file)
		if err != nil {
			return err
		}
		entry, err := archive.CreateHeader(&zip.FileHeader{Name: file.Name, Method: zip.Store})
		if err != nil {
			_ = input.Close()
			return err
		}
		digest := sha256.New()
		n, copyErr := io.Copy(io.MultiWriter(entry, digest), io.LimitReader(input, file.Size+1))
		closeErr := input.Close()
		if copyErr != nil {
			return errors.New("checkpoint file read failed")
		}
		if closeErr != nil {
			return errors.New("checkpoint file close failed")
		}
		if n != file.Size {
			return errors.New("checkpoint file size mismatch")
		}
		if file.SHA256 != "" && !strings.EqualFold(hex.EncodeToString(digest.Sum(nil)), file.SHA256) {
			return errors.New("checkpoint file checksum mismatch")
		}
	}
	return archive.Close()
}
