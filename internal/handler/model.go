package handler

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"github.com/DevOops-Team/Backend/internal/service"
)

// model returns the trained model of a finished job: its final checkpoint and the files in it.
func (h *jobHandler) model(c *gin.Context) {
	m, err := h.jobs.Model(c.Request.Context(), c.Param("id"))
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, m)
}

// modelFile redirects to a presigned S3 URL signed at click time, so the browser downloads the
// checkpoint file straight from S3 and nothing large passes through the backend or nginx.
func (h *jobHandler) modelFile(c *gin.Context) {
	url, err := h.jobs.ModelFileURL(c.Request.Context(), c.Param("id"), c.Param("name"))
	if err != nil {
		fail(c, err)
		return
	}
	c.Header("Cache-Control", "no-store") // a cached redirect would point at an expired signature
	c.Redirect(http.StatusFound, url)
}

// checkpoints lists every approved checkpoint of a job, also while it trains (GPU-369).
func (h *jobHandler) checkpoints(c *gin.Context) {
	list, err := h.jobs.Checkpoints(c.Request.Context(), c.Param("id"))
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, list)
}

// checkpoint returns one approved checkpoint with its files.
func (h *jobHandler) checkpoint(c *gin.Context) {
	gen, step, ok := checkpointParams(c)
	if !ok {
		return
	}
	m, err := h.jobs.Checkpoint(c.Request.Context(), c.Param("id"), gen, step)
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, m)
}

// checkpointFile redirects to a presigned S3 URL for one file of an approved checkpoint, like modelFile.
func (h *jobHandler) checkpointFile(c *gin.Context) {
	gen, step, ok := checkpointParams(c)
	if !ok {
		return
	}
	url, err := h.jobs.CheckpointFileURL(c.Request.Context(), c.Param("id"), gen, step, c.Param("name"))
	if err != nil {
		fail(c, err)
		return
	}
	c.Header("Cache-Control", "no-store")
	c.Redirect(http.StatusFound, url)
}

// checkpointParams reads :generation and :step as plain decimal numbers; it answers 400 otherwise.
func checkpointParams(c *gin.Context) (int, int64, bool) {
	gen, err1 := strconv.Atoi(c.Param("generation"))
	step, err2 := strconv.ParseInt(c.Param("step"), 10, 64)
	if err1 != nil || err2 != nil {
		fail(c, &service.Error{Kind: service.KindInvalid, Msg: "generation and step must be numbers"})
		return 0, 0, false
	}
	return gen, step, true
}
