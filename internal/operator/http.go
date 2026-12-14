package operator

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

const CookieName = "devoops_operator"
const IdentityKey = "operator.username"
const RoleKey = "auth.role"
const PrincipalKey = "auth.principal"

var usernamePattern = regexp.MustCompile(`^[A-Za-z0-9_.@-]{1,64}$`)

type Auth struct {
	Store  Store
	Origin string
	Secure bool
}

func (a Auth) timeout(c *gin.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(c.Request.Context(), 5*time.Second)
}
func (a Auth) unavailable(c *gin.Context) {
	c.AbortWithStatusJSON(503, gin.H{"code": "OPERATOR_AUTH_UNAVAILABLE", "error": "operator authentication unavailable"})
}
func (a Auth) origin(c *gin.Context) bool { return a.Origin != "" && c.GetHeader("Origin") == a.Origin }
func (a Auth) cookie(c *gin.Context, value string, maxAge int) {
	http.SetCookie(c.Writer, &http.Cookie{Name: CookieName, Value: value, Path: "/", MaxAge: maxAge, HttpOnly: true, Secure: a.Secure, SameSite: http.SameSiteStrictMode})
}
func (a Auth) noStore(c *gin.Context) { c.Header("Cache-Control", "no-store") }
func (a Auth) identify(c *gin.Context) bool {
	a.noStore(c)
	if a.Store == nil {
		a.unavailable(c)
		return false
	}
	token, err := c.Cookie(CookieName)
	if err != nil || len(token) != 64 {
		c.AbortWithStatusJSON(401, gin.H{"code": "OPERATOR_AUTH_REQUIRED", "error": "operator login required"})
		return false
	}
	ctx, cancel := a.timeout(c)
	defer cancel()
	user, err := a.Store.Resolve(ctx, token)
	if errors.Is(err, ErrCredentials) {
		a.cookie(c, "", -1)
		c.AbortWithStatusJSON(401, gin.H{"code": "OPERATOR_AUTH_REQUIRED", "error": "operator login required"})
		return false
	}
	if err != nil || !user.Valid() {
		a.unavailable(c)
		return false
	}
	c.Set(IdentityKey, user.Username)
	c.Set(RoleKey, user.Role)
	c.Set(PrincipalKey, user)
	return true
}
func (a Auth) Protect(c *gin.Context) {
	if !a.identify(c) {
		return
	}
	if c.GetString(RoleKey) != "operator" {
		c.AbortWithStatusJSON(403, gin.H{"code": "OPERATOR_REQUIRED", "error": "operator role required"})
		return
	}
	principal, _ := c.Get(PrincipalKey)
	if !principal.(Identity).Allows(c.Request.Method) {
		c.AbortWithStatusJSON(403, gin.H{"code": "OPERATOR_PERMISSION_REQUIRED", "error": "이 운영자 권한으로는 해당 요청을 실행할 수 없습니다."})
		return
	}
	if c.Request.Method != http.MethodGet && c.Request.Method != http.MethodHead && !a.origin(c) {
		c.AbortWithStatusJSON(403, gin.H{"code": "ORIGIN_REJECTED", "error": "same-origin request required"})
		return
	}
	c.Next()
}
func (a Auth) Login(c *gin.Context) {
	a.noStore(c)
	if !a.origin(c) {
		c.AbortWithStatusJSON(403, gin.H{"code": "ORIGIN_REJECTED"})
		return
	}
	if a.Store == nil {
		a.unavailable(c)
		return
	}
	var input struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 2048)
	if c.ShouldBindJSON(&input) != nil || !usernamePattern.MatchString(input.Username) || len(input.Password) < 1 || len(input.Password) > 72 {
		c.JSON(401, gin.H{"error": "아이디 또는 비밀번호를 확인해 주세요."})
		return
	}
	ctx, cancel := a.timeout(c)
	defer cancel()
	token, err := a.Store.Login(ctx, input.Username, input.Password)
	if errors.Is(err, ErrCredentials) {
		c.JSON(401, gin.H{"error": "아이디 또는 비밀번호를 확인해 주세요. 반복 실패 시 5분 후 다시 시도해 주세요."})
		return
	}
	if err != nil {
		a.unavailable(c)
		return
	}
	// Revoke a prior browser session on successful reauthentication.
	if old, e := c.Cookie(CookieName); e == nil && old != token {
		if e = a.Store.Revoke(ctx, old); e != nil {
			_ = a.Store.Revoke(ctx, token)
			a.unavailable(c)
			return
		}
	}
	identity, err := a.Store.Resolve(ctx, token)
	if err != nil || !identity.Valid() {
		_ = a.Store.Revoke(ctx, token)
		a.unavailable(c)
		return
	}
	a.cookie(c, token, 8*60*60)
	c.JSON(200, identity)
}
func (a Auth) Session(c *gin.Context) {
	if a.identify(c) {
		principal, _ := c.Get(PrincipalKey)
		c.JSON(200, principal)
	}
}

// OperatorSession is used by nginx for /admin; a regular session is insufficient.
func (a Auth) OperatorSession(c *gin.Context) {
	if !a.identify(c) {
		return
	}
	if c.GetString(RoleKey) != "operator" {
		c.AbortWithStatusJSON(403, gin.H{"code": "OPERATOR_REQUIRED"})
		return
	}
	principal, _ := c.Get(PrincipalKey)
	c.JSON(200, principal)
}
func (a Auth) Logout(c *gin.Context) {
	a.noStore(c)
	if !a.origin(c) {
		c.AbortWithStatusJSON(403, gin.H{"code": "ORIGIN_REJECTED"})
		return
	}
	if a.Store == nil {
		a.unavailable(c)
		return
	}
	if token, err := c.Cookie(CookieName); err == nil {
		ctx, cancel := a.timeout(c)
		defer cancel()
		if err = a.Store.Revoke(ctx, token); err != nil {
			a.unavailable(c)
			return
		}
	}
	a.cookie(c, "", -1)
	c.Status(204)
}

// Guard covers current and future admin endpoints, including reads.
func (a Auth) Guard(c *gin.Context) {
	if strings.HasPrefix(c.Request.URL.Path, "/api/admin/") {
		a.Protect(c)
	} else {
		c.Next()
	}
}
