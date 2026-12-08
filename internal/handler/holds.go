package handler

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net/http"
	"regexp"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/DevOops-Team/Backend/internal/model"
	"github.com/DevOops-Team/Backend/internal/repository"
)

type HoldService interface {
	Get(context.Context, string) (model.HoldStatus, error)
	Request(context.Context, string, string, model.HoldRequest) (*model.HoldRequestStatus, error)
}

type HoldControl struct {
	Service HoldService
	Token   string
	Actor   string
}

var (
	holdEventID   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9:_.-]{0,191}$`)
	holdRequestID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
)

func (h HoldControl) protect(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	if h.Service == nil || h.Token == "" || h.Actor == "" {
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"code": "HOLD_CONTROL_DISABLED", "error": "HOLD controls are not configured"})
		return
	}
	value, ok := strings.CutPrefix(c.GetHeader("Authorization"), "Bearer ")
	expected, presented := sha256.Sum256([]byte(h.Token)), sha256.Sum256([]byte(value))
	if !ok || subtle.ConstantTimeCompare(expected[:], presented[:]) != 1 {
		c.Header("WWW-Authenticate", "Bearer")
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"code": "OPERATOR_AUTH_REQUIRED", "error": "operator authentication required"})
		return
	}
	if !holdEventID.MatchString(c.Param("eventId")) {
		bad(c, "invalid source event ID")
		c.Abort()
		return
	}
	c.Next()
}

func (h HoldControl) get(c *gin.Context) {
	s, err := h.Service.Get(c.Request.Context(), c.Param("eventId"))
	if err != nil {
		holdError(c, err)
		return
	}
	c.JSON(http.StatusOK, s)
}

func (h HoldControl) request(c *gin.Context) {
	var in model.HoldRequest
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4096)
	if err := c.ShouldBindJSON(&in); err != nil {
		bad(c, "invalid HOLD request body")
		return
	}
	in.Note = strings.TrimSpace(in.Note)
	if !holdRequestID.MatchString(in.ID) || in.StateVersion < 1 || in.Generation < 1 || in.RecordedAt < 1 || in.ReasonCode == "" ||
		len(in.Note) > 1000 || (in.Action == model.HoldAfterRepair && in.Note == "") {
		bad(c, "request UUID, source generation, reason code and HOLD timestamp are required; after-repair requests also require a note")
		return
	}
	actor := h.Actor
	// The trusted gateway overwrites this after Basic authentication.
	if user := c.GetHeader("X-Hold-Operator"); user != "" {
		if len(user) > 64 || !regexp.MustCompile(`^[A-Za-z0-9_.@-]+$`).MatchString(user) {
			bad(c, "invalid operator identity")
			return
		}
		actor += ":" + user
	}
	s, err := h.Service.Request(c.Request.Context(), c.Param("eventId"), actor, in)
	if err != nil {
		holdError(c, err)
		return
	}
	c.JSON(http.StatusAccepted, s)
}

func holdError(c *gin.Context, err error) {
	if errors.Is(err, repository.ErrHoldProjectionUnavailable) {
		c.JSON(http.StatusServiceUnavailable, gin.H{"code": "HOLD_PROJECTION_UNAVAILABLE", "error": "recovery projection is not available"})
		return
	}
	if errors.Is(err, repository.ErrHoldChanged) {
		c.JSON(http.StatusConflict, gin.H{"code": "HOLD_ACTION_UNAVAILABLE", "error": "HOLD changed, a request is pending, or the action is unavailable"})
		return
	}
	fail(c, err)
}
