package operator

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"
)

func (a Auth) accountStore(c *gin.Context, write bool) (AccountManager, Identity, bool) {
	value, ok := c.Get(PrincipalKey)
	actor, valid := value.(Identity)
	if !ok || !valid || actor.Role != "operator" {
		c.AbortWithStatusJSON(403, gin.H{"code": "OPERATOR_REQUIRED"})
		return nil, Identity{}, false
	}
	if write && !actor.IsRoot {
		c.AbortWithStatusJSON(403, gin.H{"code": "ROOT_REQUIRED", "error": "계정 생성·권한 변경은 root 운영자만 할 수 있습니다."})
		return nil, Identity{}, false
	}
	manager, ok := a.Store.(AccountManager)
	if !ok {
		a.unavailable(c)
		return nil, Identity{}, false
	}
	return manager, actor, true
}
func decodeAccount(c *gin.Context, target any) bool {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4096)
	d := json.NewDecoder(c.Request.Body)
	d.DisallowUnknownFields()
	if d.Decode(target) != nil || d.Decode(&struct{}{}) != io.EOF {
		c.JSON(400, gin.H{"code": "INVALID_ACCOUNT", "error": "계정 입력 정보를 확인해 주세요."})
		return false
	}
	return true
}
func (a Auth) accountError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, ErrForbidden):
		c.JSON(403, gin.H{"code": "ROOT_REQUIRED", "error": "root 권한을 다시 확인해 주세요."})
	case errors.Is(err, ErrAccountInput):
		c.JSON(400, gin.H{"code": "INVALID_ACCOUNT", "error": "아이디·역할·권한과 비밀번호 형식을 확인해 주세요. root 계정은 변경할 수 없습니다."})
	case errors.Is(err, ErrAccountConflict):
		c.JSON(409, gin.H{"code": "ACCOUNT_CONFLICT", "error": "이미 존재하거나 변경된 계정입니다. 새로고침 후 다시 확인해 주세요."})
	default:
		a.unavailable(c)
	}
}
func (a Auth) ListAccounts(c *gin.Context) {
	manager, actor, ok := a.accountStore(c, false)
	if !ok {
		return
	}
	cursor := c.Query("cursor")
	if cursor != "" && !usernamePattern.MatchString(cursor) {
		c.JSON(400, gin.H{"code": "INVALID_CURSOR"})
		return
	}
	ctx, cancel := a.timeout(c)
	defer cancel()
	page, err := manager.Accounts(ctx, cursor)
	if err != nil {
		a.accountError(c, err)
		return
	}
	c.JSON(200, gin.H{"items": page.Items, "nextCursor": page.NextCursor, "canManage": actor.IsRoot, "viewer": actor})
}
func (a Auth) CreateManagedAccount(c *gin.Context) {
	manager, actor, ok := a.accountStore(c, true)
	if !ok {
		return
	}
	var input CreateAccount
	if !decodeAccount(c, &input) {
		return
	}
	if !validRegistration(input.Username, input.Password) || input.Username == "admin" || !validAccount(input.Role, input.Permission) {
		a.accountError(c, ErrAccountInput)
		return
	}
	select {
	case registrationSlots <- struct{}{}:
		defer func() { <-registrationSlots }()
	default:
		c.Header("Retry-After", "1")
		c.JSON(429, gin.H{"code": "ACCOUNT_BUSY"})
		return
	}
	ctx, cancel := a.timeout(c)
	defer cancel()
	account, err := manager.CreateAccount(ctx, actor, input)
	if err != nil {
		a.accountError(c, err)
		return
	}
	c.JSON(201, account)
}
func (a Auth) UpdateManagedAccount(c *gin.Context) {
	manager, actor, ok := a.accountStore(c, true)
	if !ok {
		return
	}
	var input UpdateAccount
	if !decodeAccount(c, &input) {
		return
	}
	username := c.Param("username")
	if username == "admin" || !usernamePattern.MatchString(username) || input.Version < 1 || input.Disabled == nil || !validAccount(input.Role, input.Permission) {
		a.accountError(c, ErrAccountInput)
		return
	}
	ctx, cancel := a.timeout(c)
	defer cancel()
	account, err := manager.UpdateAccount(ctx, actor, username, input)
	if err != nil {
		a.accountError(c, err)
		return
	}
	c.JSON(200, account)
}
