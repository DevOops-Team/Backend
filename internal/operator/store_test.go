package operator

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

func TestPostgresAccountsSessionsLockAndReset(t *testing.T) {
	dsn := os.Getenv("OPERATOR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("dedicated PostgreSQL test database not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err = db.Provision(ctx, "test-operator", "test-password"); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = db.pool.Exec(context.Background(), `DELETE FROM service_auth.users WHERE username='test-operator'`)
	}()
	token, err := db.Login(ctx, "test-operator", "test-password")
	if err != nil {
		t.Fatal(err)
	}
	if user, err := db.Resolve(ctx, token); err != nil || user != "test-operator" {
		t.Fatal(user, err)
	}
	var stored string
	if err = db.pool.QueryRow(ctx, `SELECT token_hash FROM service_auth.sessions WHERE username='test-operator'`).Scan(&stored); err != nil || stored == token {
		t.Fatal("plaintext session stored", err)
	}
	if err = db.Revoke(ctx, token); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Resolve(ctx, token); !errors.Is(err, ErrCredentials) {
		t.Fatal("revocation", err)
	}
	for range 5 {
		if _, err = db.Login(ctx, "test-operator", "wrong"); !errors.Is(err, ErrCredentials) {
			t.Fatal(err)
		}
	}
	if _, err = db.Login(ctx, "test-operator", "test-password"); !errors.Is(err, ErrCredentials) {
		t.Fatal("lock bypass", err)
	}
	if _, err = db.pool.Exec(ctx, `UPDATE service_auth.users SET locked_until=now()-interval '1 second' WHERE username='test-operator'`); err != nil {
		t.Fatal(err)
	}
	token, err = db.Login(ctx, "test-operator", "test-password")
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Provision(ctx, "test-operator", "new-password"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Resolve(ctx, token); !errors.Is(err, ErrCredentials) {
		t.Fatal("reset did not revoke", err)
	}
	token, err = db.Login(ctx, "test-operator", "new-password")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.pool.Exec(ctx, `UPDATE service_auth.sessions SET expires_at=now()-interval '1 second' WHERE token_hash=$1`, tokenHash(token)); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Resolve(ctx, token); !errors.Is(err, ErrCredentials) {
		t.Fatal("expired accepted", err)
	}
}
