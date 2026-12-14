// Package operator owns user/operator accounts and opaque, revocable PostgreSQL sessions.
package operator

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/bcrypt"
)

//go:embed schema.sql
var Schema string

//go:embed initial.sql
var initialAccount string

var ErrCredentials = errors.New("invalid operator credentials")
var ErrAccountExists = errors.New("username already exists")
var ErrRegistrationInput = errors.New("invalid registration input")

type Identity struct {
	Username   string `json:"username"`
	Role       string `json:"role"`
	Permission string `json:"permission,omitempty"`
	IsRoot     bool   `json:"isRoot"`
	Version    int64  `json:"-"`
}

func (u Identity) Valid() bool {
	return usernamePattern.MatchString(u.Username) && (u.Role == "user" || u.Role == "operator") &&
		(u.Permission == "" || validPermission(u.Permission)) && (!u.IsRoot || (u.Username == "admin" && u.Role == "operator" && u.Permission == "all"))
}

type Store interface {
	Login(context.Context, string, string) (string, error)
	Resolve(context.Context, string) (Identity, error)
	Revoke(context.Context, string) error
}

type Postgres struct{ pool *pgxpool.Pool }

func Open(ctx context.Context, dsn string) (*Postgres, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 3
	cfg.ConnConfig.ConnectTimeout = 3 * time.Second
	cfg.ConnConfig.RuntimeParams["application_name"] = "backend-operator-auth"
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Postgres{pool: p}, nil
}
func (p *Postgres) Close() { p.pool.Close() }

func tokenHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}
func randomToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// Increment before password verification, atomically across replicas. Even correct
// passwords cannot bypass a current account lock. Unknown users take bcrypt time too.
func (p *Postgres) Login(ctx context.Context, username, password string) (string, error) {
	var hash string
	var version int64
	err := p.pool.QueryRow(ctx, `UPDATE service_auth.users SET failed_attempts = CASE WHEN locked_until <= now() THEN 1 ELSE failed_attempts+1 END,
 locked_until = CASE WHEN locked_until <= now() THEN NULL WHEN failed_attempts >= 4 THEN now()+interval '5 minutes' ELSE locked_until END
 WHERE username=$1 AND NOT disabled AND (locked_until IS NULL OR locked_until<=now())
 RETURNING password_hash,version`, username).Scan(&hash, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		_ = bcrypt.CompareHashAndPassword(dummyHash, []byte(password))
		return "", ErrCredentials
	}
	if err != nil {
		return "", err
	}
	if bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) != nil {
		return "", ErrCredentials
	}
	token, err := randomToken()
	if err != nil {
		return "", err
	}
	// A concurrent password change, account disable or lock must fail closed.
	tag, err := p.pool.Exec(ctx, `INSERT INTO service_auth.sessions(token_hash,username,user_version,expires_at)
 SELECT $1,username,version,now()+interval '8 hours' FROM service_auth.users
 WHERE username=$2 AND version=$3 AND NOT disabled AND (locked_until IS NULL OR locked_until<=now())`, tokenHash(token), username, version)
	if err != nil {
		return "", err
	}
	if tag.RowsAffected() != 1 {
		return "", ErrCredentials
	}
	// Do not reset a lock another login created in the meantime.
	_, err = p.pool.Exec(ctx, `UPDATE service_auth.users SET failed_attempts=0 WHERE username=$1 AND version=$2 AND locked_until IS NULL`, username, version)
	if err != nil {
		return "", err
	}
	return token, nil
}

var dummyHash = func() []byte {
	h, err := bcrypt.GenerateFromPassword([]byte("unused-dummy-password"), 12)
	if err != nil {
		panic(err)
	}
	return h
}()

func (p *Postgres) Resolve(ctx context.Context, token string) (Identity, error) {
	var user Identity
	err := p.pool.QueryRow(ctx, `SELECT u.username,u.role,u.permission,u.is_root,u.version FROM service_auth.sessions s JOIN service_auth.users u USING(username)
 WHERE s.token_hash=$1 AND s.expires_at>now() AND s.user_version=u.version AND NOT u.disabled AND u.role IN ('user','operator')`, tokenHash(token)).Scan(&user.Username, &user.Role, &user.Permission, &user.IsRoot, &user.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return Identity{}, ErrCredentials
	}
	return user, err
}
func (p *Postgres) Revoke(ctx context.Context, token string) error {
	_, err := p.pool.Exec(ctx, `DELETE FROM service_auth.sessions WHERE token_hash=$1`, tokenHash(token))
	return err
}

// Provision runs only from the administrative CLI, never the HTTP server.
func (p *Postgres) Provision(ctx context.Context, username, password string) error {
	return p.ProvisionRole(ctx, username, password, "operator")
}

func (p *Postgres) ProvisionRole(ctx context.Context, username, password, role string) error {
	return p.ProvisionAccess(ctx, username, password, role, "read")
}

func (p *Postgres) ProvisionAccess(ctx context.Context, username, password, role, permission string) error {
	if !(Identity{Username: username, Role: role}).Valid() || len(password) < 8 || len(password) > 72 {
		return errors.New("invalid account or role")
	}
	if !validAccount(role, permission) {
		return ErrAccountInput
	}
	root := username == "admin" && role == "operator"
	if root {
		permission = "all"
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), 12)
	if err != nil {
		return err
	}
	_, err = p.pool.Exec(ctx, `INSERT INTO service_auth.users(username,password_hash,role,permission,is_root) VALUES($1,$2,$3,$4,$5)
 ON CONFLICT(username) DO UPDATE SET password_hash=EXCLUDED.password_hash,role=EXCLUDED.role,permission=EXCLUDED.permission,is_root=EXCLUDED.is_root,disabled=false,failed_attempts=0,locked_until=NULL,version=service_auth.users.version+1`, username, string(hash), role, permission, root)
	return err
}
func (p *Postgres) Migrate(ctx context.Context) error { _, err := p.pool.Exec(ctx, Schema); return err }

// Administrative bootstrap only. Never silently reset a pre-existing account.
func (p *Postgres) ProvisionNewAccount(ctx context.Context, username, password, role, permission string) error {
	if username == "admin" || !validRegistration(username, password) || !validAccount(role, permission) {
		return ErrAccountInput
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), 12)
	if err != nil {
		return err
	}
	tag, err := p.pool.Exec(ctx, `INSERT INTO service_auth.users(username,password_hash,role,permission) VALUES($1,$2,$3,$4) ON CONFLICT(username) DO NOTHING`, username, string(hash), role, permission)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrAccountExists
	}
	return nil
}

// SeedInitial creates the requested initial operator once and never overwrites an account.
func (p *Postgres) SeedInitial(ctx context.Context) error {
	_, err := p.pool.Exec(ctx, initialAccount)
	if err != nil {
		return err
	}
	var root bool
	if err = p.pool.QueryRow(ctx, `SELECT is_root AND role='operator' AND permission='all' AND NOT disabled FROM service_auth.users WHERE username='admin'`).Scan(&root); err != nil {
		return err
	}
	if !root {
		return errors.New("existing admin account is not an active root; administrative verification is required")
	}
	return nil
}

func validRegistration(username, password string) bool {
	return usernamePattern.MatchString(username) && utf8.ValidString(password) && utf8.RuneCountInString(password) >= 8 && len(password) <= 72
}

// Register creates a regular account only. It never updates an existing identity.
func (p *Postgres) Register(ctx context.Context, username, password string) error {
	if !validRegistration(username, password) {
		return ErrRegistrationInput
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), 12)
	if err != nil {
		return err
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var role string
	err = tx.QueryRow(ctx, `INSERT INTO service_auth.users(username,password_hash) VALUES($1,$2)
 ON CONFLICT(username) DO NOTHING RETURNING role`, username, string(hash)).Scan(&role)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrAccountExists
	}
	if err != nil {
		return err
	}
	if role != "user" {
		return errors.New("registration role default is not user")
	}
	return tx.Commit(ctx)
}
