package handler

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/operator"
	"github.com/DevOops-Team/Backend/internal/service"
)

// maxSpecBytes caps the "spec" part, a small JSON document.
const maxSpecBytes = 64 << 10

type jobHandler struct {
	jobs JobService
}

func healthz(c *gin.Context) { c.String(http.StatusOK, "ok") }

func (h *jobHandler) options(c *gin.Context) {
	c.JSON(http.StatusOK, h.jobs.Options())
}

// create handles the multipart POST /api/jobs: first the "spec" JSON part, then the model folder
// ("model/<folder>/<path>") and the training data ("data/<file>.jsonl") as file parts. The parts are
// streamed to the service one by one, so the request body is never held in memory or on disk.
func (h *jobHandler) create(c *gin.Context) {
	mr, err := c.Request.MultipartReader()
	if err != nil {
		bad(c, "multipart/form-data body required: "+err.Error())
		return
	}
	first, err := mr.NextPart()
	if err != nil || first.FormName() != "spec" {
		bad(c, `the first part must be "spec" (JSON)`)
		return
	}
	dec := json.NewDecoder(io.LimitReader(first, maxSpecBytes))
	dec.DisallowUnknownFields()
	var spec model.SubmitSpec
	if err := dec.Decode(&spec); err != nil {
		bad(c, "invalid spec JSON: "+err.Error())
		return
	}
	// ADR-55: the failure-judgment test label comes only from in-cluster callers (잡 투입기 → backend.platform.svc).
	// Every web request passes Traefik, which sets X-Forwarded-For, so users cannot put their job into a test.
	if spec.FFTest != "" && (c.GetHeader("X-Forwarded-For") != "" || c.GetHeader("X-Real-Ip") != "") {
		c.JSON(http.StatusBadRequest, model.ErrorResponse{Error: "ff_test is for in-cluster submissions only", Code: "VALIDATION",
			Fields: []model.FieldError{{Field: "ff_test", Message: "시험 라벨은 클러스터 내부 제출에서만 쓸 수 있습니다"}}})
		return
	}
	created, err := h.jobs.Submit(c.Request.Context(), spec, &partSource{r: mr})
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, created)
}

// maxUploadRequestBytes caps POST /api/uploads: a file list (at most limits.max_files entries), not files.
const maxUploadRequestBytes = 1 << 20

// createUpload handles POST /api/uploads (GPU-278): the browser gets presigned PUT URLs and uploads the
// files straight to S3, then submits POST /api/jobs with spec.upload.id and no file parts.
func (h *jobHandler) createUpload(c *gin.Context) {
	dec := json.NewDecoder(io.LimitReader(c.Request.Body, maxUploadRequestBytes))
	dec.DisallowUnknownFields()
	var req model.UploadRequest
	if err := dec.Decode(&req); err != nil {
		bad(c, "invalid upload JSON: "+err.Error())
		return
	}
	ticket, err := h.jobs.CreateUpload(c.Request.Context(), req)
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, ticket)
}

// partSource turns multipart parts into uploads. The path rides in the form name, because
// Part.FileName() keeps only the base name and a model folder has subdirectories.
type partSource struct {
	r *multipart.Reader
}

func (p *partSource) Next() (service.Upload, error) {
	part, err := p.r.NextPart()
	if err != nil {
		return service.Upload{}, err // io.EOF after the last part
	}
	field, path, _ := strings.Cut(part.FormName(), "/")
	return service.Upload{Field: field, Path: path, Body: part}, nil
}

func bad(c *gin.Context, msg string) {
	c.JSON(http.StatusBadRequest, model.ErrorResponse{Error: msg, Code: "VALIDATION"})
}

func (h *jobHandler) list(c *gin.Context) {
	jobs, err := h.jobs.List(c.Request.Context())
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, model.ItemList[model.Job]{Items: jobs})
}

func (h *jobHandler) get(c *gin.Context) {
	job, err := h.jobs.Get(c.Request.Context(), c.Param("id"))
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, job)
}

// recoveryCriteria shows which failure-judgment criterion each recovery flag gives the job and which ones its
// last recovery used (ADR-55).
func (h *jobHandler) recoveryCriteria(c *gin.Context) {
	out, err := h.jobs.RecoveryCriteria(c.Request.Context(), c.Param("id"))
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, out)
}

// adminRecoveryCriteria lists the failure-judgment flags for the Admin page (GPU-438).
func (h *jobHandler) adminRecoveryCriteria(c *gin.Context) {
	out, err := h.jobs.AdminRecoveryCriteria(c.Request.Context())
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, out)
}

// applyRecoveryCriteria is the Admin page's 「적용」: switches · criteria · rollouts · test names of every changed
// flag (GPU-439). The operator Guard already required write permission for POST; the operator name goes to the log.
func (h *jobHandler) applyRecoveryCriteria(c *gin.Context) {
	dec := json.NewDecoder(io.LimitReader(c.Request.Body, 64<<10))
	dec.DisallowUnknownFields()
	var req model.CriteriaApply
	if err := dec.Decode(&req); err != nil {
		bad(c, "invalid JSON: "+err.Error())
		return
	}
	out, err := h.jobs.ApplyRecoveryCriteria(c.Request.Context(), c.GetString(operator.IdentityKey), req)
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, out)
}

// remove deletes a finished job with its checkpoints, final model and uploaded inputs (GPU-196).
func (h *jobHandler) remove(c *gin.Context) {
	if err := h.jobs.Delete(c.Request.Context(), c.Param("id")); err != nil {
		fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

// stop ends a queued or running job (GPU-204). 202: the JobSets are gone, the end event follows.
func (h *jobHandler) stop(c *gin.Context) {
	if err := h.jobs.Stop(c.Request.Context(), c.Param("id")); err != nil {
		fail(c, err)
		return
	}
	c.Status(http.StatusAccepted)
}

// restart runs a stopped job again from its last approved checkpoint (GPU-240). 202: the next generation
// is submitted, its job.submitted · job.resumed follow.
func (h *jobHandler) restart(c *gin.Context) {
	if err := h.jobs.Restart(c.Request.Context(), c.Param("id")); err != nil {
		fail(c, err)
		return
	}
	c.Status(http.StatusAccepted)
}

func (h *jobHandler) events(c *gin.Context) {
	events, err := h.jobs.Events(c.Request.Context(), c.Param("id"))
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, events)
}

// loss returns the step-loss moving-average curve the job screen draws (GPU-367).
func (h *jobHandler) loss(c *gin.Context) {
	loss, err := h.jobs.Loss(c.Request.Context(), c.Param("id"))
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, loss)
}

// timeline returns the job screen's timeline: start, stop, restart, resume, completion, failure (GPU-368).
func (h *jobHandler) timeline(c *gin.Context) {
	entries, err := h.jobs.Timeline(c.Request.Context(), c.Param("id"))
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, entries)
}

func (h *jobHandler) files(c *gin.Context) {
	files, err := h.jobs.Files(c.Request.Context(), c.Param("id"))
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, files)
}

func (h *jobHandler) file(c *gin.Context) {
	content, err := h.jobs.File(c.Request.Context(), c.Param("id"), c.Param("kind"), c.Param("name"))
	writeContent(c, content, err)
}

// writeContent returns the start of one file as text. X-Truncated and X-Total-Size tell the viewer
// when it is not the whole file.
func writeContent(c *gin.Context, content model.FileContent, err error) {
	if err != nil {
		fail(c, err)
		return
	}
	c.Header("X-Truncated", strconv.FormatBool(content.Truncated))
	c.Header("X-Total-Size", strconv.FormatInt(content.TotalSize, 10))
	c.Data(http.StatusOK, "text/plain; charset=utf-8", content.Data)
}

// fail maps a service error to its status and passes its message through unchanged.
func fail(c *gin.Context, err error) {
	var se *service.Error
	if !errors.As(err, &se) {
		slog.Error("unexpected error", "path", c.Request.URL.Path, "err", err)
		c.JSON(http.StatusInternalServerError, model.ErrorResponse{Error: "internal error", Code: "INTERNAL"})
		return
	}
	status := http.StatusInternalServerError
	switch se.Kind {
	case service.KindInvalid:
		status = http.StatusBadRequest
	case service.KindNotFound:
		status = http.StatusNotFound
	case service.KindConflict:
		status = http.StatusConflict
	case service.KindUnprocessable:
		status = http.StatusUnprocessableEntity
	case service.KindTooLarge:
		status = http.StatusRequestEntityTooLarge
	case service.KindUpstream:
		status = http.StatusBadGateway
		slog.Error(se.Msg, "path", c.Request.URL.Path)
	}
	c.JSON(status, model.ErrorResponse{Error: se.Msg, Code: se.ErrorCode(), Fields: se.Fields})
}
