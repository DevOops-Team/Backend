package operator

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/gin-gonic/gin"
	"io"
	"net/http"
)

// Bound expensive password hashes per replica without accepting role input.
var registrationSlots = make(chan struct{}, 2)

func (a Auth) Register(c *gin.Context) {
	a.noStore(c)
	if !a.origin(c) {
		c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"code": "ORIGIN_REJECTED"})
		return
	}
	registrar, ok := a.Store.(interface {
		Register(context.Context, string, string) error
	})
	if !ok {
		a.unavailable(c)
		return
	}
	var input struct {
		Username     string `json:"username"`
		Password     string `json:"password"`
		Confirmation string `json:"password_confirmation"`
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 2048)
	decoder := json.NewDecoder(c.Request.Body)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil || decoder.Decode(&struct{}{}) != io.EOF ||
		!validRegistration(input.Username, input.Password) || input.Password != input.Confirmation {
		c.JSON(http.StatusBadRequest, gin.H{"code": "INVALID_REGISTRATION", "error": "아이디 형식과 비밀번호(8자 이상), 비밀번호 확인을 확인해 주세요."})
		return
	}
	select {
	case registrationSlots <- struct{}{}:
		defer func() { <-registrationSlots }()
	default:
		c.Header("Retry-After", "1")
		c.JSON(http.StatusTooManyRequests, gin.H{"code": "REGISTRATION_BUSY", "error": "잠시 후 다시 시도해 주세요."})
		return
	}
	ctx, cancel := a.timeout(c)
	defer cancel()
	err := registrar.Register(ctx, input.Username, input.Password)
	if errors.Is(err, ErrAccountExists) {
		c.JSON(http.StatusConflict, gin.H{"code": "USERNAME_TAKEN", "error": "이미 사용 중인 아이디입니다."})
		return
	}
	if errors.Is(err, ErrRegistrationInput) {
		c.JSON(http.StatusBadRequest, gin.H{"code": "INVALID_REGISTRATION", "error": "회원가입 정보를 확인해 주세요."})
		return
	}
	if err != nil {
		a.unavailable(c)
		return
	}
	c.JSON(http.StatusCreated, Identity{Username: input.Username, Role: "user"})
}
