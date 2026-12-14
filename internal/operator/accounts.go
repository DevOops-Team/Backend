package operator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"
	"golang.org/x/crypto/bcrypt"
)

var ErrForbidden = errors.New("account management requires root")
var ErrAccountConflict = errors.New("account changed or already exists")
var ErrAccountInput = errors.New("invalid account fields")

func validPermission(value string) bool { return value == "read" || value == "write" || value == "all" }

// User management is checked independently; all never grants root authority.
func (u Identity) Allows(method string) bool {
	if !u.Valid() || u.Role != "operator" {
		return false
	}
	if u.IsRoot {
		return true
	}
	if method == http.MethodGet || method == http.MethodHead || method == http.MethodOptions {
		return true
	}
	if u.Permission == "all" {
		return true
	}
	return u.Permission == "write" && (method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch)
}

type Account struct {
	Username   string `json:"username"`
	Role       string `json:"role"`
	Permission string `json:"permission"`
	IsRoot     bool   `json:"isRoot"`
	Disabled   bool   `json:"disabled"`
	Version    int64  `json:"version"`
}
type AccountPage struct {
	Items      []Account `json:"items"`
	NextCursor string    `json:"nextCursor,omitempty"`
}
type CreateAccount struct {
	Username   string `json:"username"`
	Password   string `json:"password"`
	Role       string `json:"role"`
	Permission string `json:"permission"`
}
type UpdateAccount struct {
	Version    int64  `json:"version"`
	Role       string `json:"role"`
	Permission string `json:"permission"`
	Disabled   *bool  `json:"disabled"`
}
type AccountManager interface {
	Accounts(context.Context, string) (AccountPage, error)
	CreateAccount(context.Context, Identity, CreateAccount) (Account, error)
	UpdateAccount(context.Context, Identity, string, UpdateAccount) (Account, error)
}

// Administrative CLI only: the application never receives schema-owner credentials.
func (p *Postgres) GrantAccountRuntime(ctx context.Context, role string) error {
	var super, createRole bool
	if err := p.pool.QueryRow(ctx, `SELECT rolsuper,rolcreaterole FROM pg_roles WHERE rolname=$1`, role).Scan(&super, &createRole); err != nil {
		return err
	}
	if super || createRole {
		return errors.New("runtime role must not be an administrative database role")
	}
	name := pgx.Identifier{role}.Sanitize()
	_, err := p.pool.Exec(ctx, `GRANT USAGE ON SCHEMA service_auth TO `+name+`;
GRANT SELECT ON service_auth.users TO `+name+`;
GRANT INSERT(username,password_hash,role,permission) ON service_auth.users TO `+name+`;
GRANT UPDATE(role,permission,disabled,version,failed_attempts,locked_until) ON service_auth.users TO `+name+`;
GRANT SELECT,INSERT,DELETE ON service_auth.sessions TO `+name+`;
GRANT INSERT(actor,target,operation,prior,current_value) ON service_auth.account_audit TO `+name+`;
GRANT USAGE ON SEQUENCE service_auth.account_audit_id_seq TO `+name+`;`)
	return err
}

func validAccount(role, permission string) bool {
	return (role == "user" || role == "operator") && validPermission(permission) && (role != "user" || permission == "read")
}

func (p *Postgres) Accounts(ctx context.Context, cursor string) (AccountPage, error) {
	page := AccountPage{Items: []Account{}}
	rows, err := p.pool.Query(ctx, `SELECT username,role,permission,is_root,disabled,version FROM service_auth.users WHERE username>$1 ORDER BY username LIMIT 101`, cursor)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	for rows.Next() {
		var a Account
		if err = rows.Scan(&a.Username, &a.Role, &a.Permission, &a.IsRoot, &a.Disabled, &a.Version); err != nil {
			return page, err
		}
		page.Items = append(page.Items, a)
	}
	if err = rows.Err(); err != nil {
		return page, err
	}
	if len(page.Items) > 100 {
		page.Items = page.Items[:100]
		page.NextCursor = page.Items[99].Username
	}
	return page, nil
}

// Revalidate and lock the root row inside the same transaction as the target
// mutation. Session/version revocation racing the HTTP guard cannot grant access.
func lockRoot(ctx context.Context, tx pgx.Tx, actor Identity) error {
	if !actor.IsRoot || actor.Role != "operator" || actor.Username != "admin" || actor.Permission != "all" || actor.Version < 1 {
		return ErrForbidden
	}
	var version int64
	err := tx.QueryRow(ctx, `SELECT version FROM service_auth.users WHERE username=$1 AND role='operator' AND is_root AND permission='all' AND NOT disabled FOR UPDATE`, actor.Username).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && version != actor.Version) {
		return ErrForbidden
	}
	return err
}
func auditAccount(ctx context.Context, tx pgx.Tx, actor, target, operation string, previous any, current Account) error {
	old, err := json.Marshal(previous)
	if err != nil {
		return err
	}
	next, err := json.Marshal(current)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO service_auth.account_audit(actor,target,operation,prior,current_value) VALUES($1,$2,$3,$4::jsonb,$5::jsonb)`, actor, target, operation, string(old), string(next))
	return err
}
func (p *Postgres) CreateAccount(ctx context.Context, actor Identity, input CreateAccount) (Account, error) {
	if !actor.IsRoot {
		return Account{}, ErrForbidden
	}
	if !validRegistration(input.Username, input.Password) || input.Username == "admin" || !validAccount(input.Role, input.Permission) {
		return Account{}, ErrAccountInput
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(input.Password), 12)
	if err != nil {
		return Account{}, err
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return Account{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err = lockRoot(ctx, tx, actor); err != nil {
		return Account{}, err
	}
	var account Account
	err = tx.QueryRow(ctx, `INSERT INTO service_auth.users(username,password_hash,role,permission) VALUES($1,$2,$3,$4) ON CONFLICT(username) DO NOTHING RETURNING username,role,permission,is_root,disabled,version`, input.Username, string(hash), input.Role, input.Permission).Scan(&account.Username, &account.Role, &account.Permission, &account.IsRoot, &account.Disabled, &account.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return Account{}, ErrAccountConflict
	}
	if err != nil {
		return Account{}, err
	}
	if err = auditAccount(ctx, tx, actor.Username, input.Username, "create", nil, account); err != nil {
		return Account{}, err
	}
	return account, tx.Commit(ctx)
}
func (p *Postgres) UpdateAccount(ctx context.Context, actor Identity, username string, input UpdateAccount) (Account, error) {
	if !actor.IsRoot {
		return Account{}, ErrForbidden
	}
	if username == "admin" || !usernamePattern.MatchString(username) || input.Version < 1 || input.Disabled == nil || !validAccount(input.Role, input.Permission) {
		return Account{}, ErrAccountInput
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return Account{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err = lockRoot(ctx, tx, actor); err != nil {
		return Account{}, err
	}
	var prior Account
	err = tx.QueryRow(ctx, `SELECT username,role,permission,is_root,disabled,version FROM service_auth.users WHERE username=$1 FOR UPDATE`, username).Scan(&prior.Username, &prior.Role, &prior.Permission, &prior.IsRoot, &prior.Disabled, &prior.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return Account{}, ErrAccountConflict
	}
	if err != nil {
		return Account{}, err
	}
	if prior.IsRoot {
		return Account{}, ErrForbidden
	}
	if prior.Version != input.Version {
		return Account{}, ErrAccountConflict
	}
	var account Account
	err = tx.QueryRow(ctx, `UPDATE service_auth.users SET role=$2,permission=$3,disabled=$4,version=version+1 WHERE username=$1 AND version=$5 AND NOT is_root RETURNING username,role,permission,is_root,disabled,version`, username, input.Role, input.Permission, *input.Disabled, input.Version).Scan(&account.Username, &account.Role, &account.Permission, &account.IsRoot, &account.Disabled, &account.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return Account{}, ErrAccountConflict
	}
	if err != nil {
		return Account{}, err
	}
	if _, err = tx.Exec(ctx, `DELETE FROM service_auth.sessions WHERE username=$1`, username); err != nil {
		return Account{}, err
	}
	if err = auditAccount(ctx, tx, actor.Username, username, "update", prior, account); err != nil {
		return Account{}, err
	}
	return account, tx.Commit(ctx)
}
