package handler

import (
	"net/http"
	"strconv"
	"time"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/gin-gonic/gin"
)

func (h *jobHandler) trainingIncidents(c *gin.Context) {
	page, err := h.jobs.TrainingIncidents(c.Request.Context(), c.Param("id"), c.Query("cursor"))
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, page)
}
func (h *jobHandler) adminIncidents(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	lifecycle := c.Query("includeLifecycle")
	if lifecycle != "" && lifecycle != "true" && lifecycle != "false" {
		bad(c, "invalid includeLifecycle")
		return
	}
	page, err := h.jobs.AdminIncidents(c.Request.Context(), model.IncidentQuery{JobID: c.Query("jobId"), Origin: c.Query("origin"), RecoveryID: c.Query("recoveryId"), Cursor: c.Query("cursor"), IncludeLifecycle: lifecycle == "true"})
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, page)
}

func (h *jobHandler) adminGPU(c *gin.Context) {
	result, err := h.jobs.AdminGPU(c.Request.Context(), c.Query("cluster"))
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, result)
}

func (h *jobHandler) adminIncidentLogs(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	result, err := h.jobs.AdminIncidentLogs(c.Request.Context(), c.Param("eventId"))
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, result)
}

func (h *jobHandler) adminRecoveryJobs(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	offset, err := strconv.Atoi(c.DefaultQuery("offset", "0"))
	if err != nil {
		bad(c, "invalid offset")
		return
	}
	query := model.RecoveryJobQuery{Offset: offset, JobID: c.Query("jobId"), Cluster: c.Query("cluster"), Cause: c.Query("cause"), Status: c.Query("status")}
	for _, date := range []struct {
		name  string
		value *time.Time
	}{{"from", &query.From}, {"until", &query.Until}} {
		if value := c.Query(date.name); value != "" {
			*date.value, err = time.Parse(time.RFC3339, value)
			if err != nil {
				bad(c, "invalid incident time")
				return
			}
		}
	}
	result, err := h.jobs.AdminRecoveryJobs(c.Request.Context(), query, c.Query("view"), c.Query("key"))
	if err != nil {
		fail(c, err)
		return
	}
	c.JSON(http.StatusOK, result)
}
