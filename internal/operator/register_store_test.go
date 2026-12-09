package operator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"
)

func TestRegistrationPasswordAndUsernameBoundaries(t *testing.T) {
	for _, tc := range []struct {
		username, password string
		want               bool
	}{
		{"learner", "12345678", true}, {"learner", "1234567", false},
		{"learner", strings.Repeat("a", 72), true}, {"learner", strings.Repeat("a", 73), false},
		{"learner", strings.Repeat("가", 8), true}, {"learner", strings.Repeat("가", 7), false},
		{"learner", strings.Repeat("가", 24), true}, {"learner", strings.Repeat("가", 25), false},
		{"", "12345678", false}, {"bad name", "12345678", false},
		{strings.Repeat("a", 65), "12345678", false},
		{"learner", strings.Repeat(string([]byte{0xff}), 8), false},
	} {
		if got := validRegistration(tc.username, tc.password); got != tc.want {
			t.Fatalf("validation username=%q bytes=%d: %v", tc.username, len(tc.password), got)
		}
	}
}

func TestPostgresRegistrationCreatesUserWithoutOverwritingExistingAccount(t *testing.T) {
	dsn := os.Getenv("OPERATOR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("dedicated PostgreSQL test database not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	db, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("signup-%d", time.Now().UnixNano())
	existing := name + "-operator"
	misconfigured := name + "-bad-default"
	defer func() {
		_, _ = db.pool.Exec(context.Background(), `ALTER TABLE service_auth.users ALTER COLUMN role SET DEFAULT 'user'`)
		_, _ = db.pool.Exec(context.Background(), `DELETE FROM service_auth.users WHERE username=ANY($1)`, []string{name, existing, misconfigured})
	}()

	if err = db.Provision(ctx, existing, "original-password"); err != nil {
		t.Fatal(err)
	}
	oldToken, err := db.Login(ctx, existing, "original-password")
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Register(ctx, existing, "replacement-password"); !errors.Is(err, ErrAccountExists) {
		t.Fatal(err)
	}
	if user, err := db.Resolve(ctx, oldToken); err != nil || user.Role != "operator" {
		t.Fatal("existing operator changed", user, err)
	}
	if _, err = db.Login(ctx, existing, "original-password"); err != nil {
		t.Fatal("existing password changed", err)
	}

	var wg sync.WaitGroup
	results := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); results <- db.Register(ctx, name, "new-password") }()
	}
	wg.Wait()
	close(results)
	created, duplicate := 0, 0
	for result := range results {
		switch {
		case result == nil:
			created++
		case errors.Is(result, ErrAccountExists):
			duplicate++
		default:
			t.Fatal(result)
		}
	}
	if created != 1 || duplicate != 1 {
		t.Fatal(created, duplicate)
	}
	token, err := db.Login(ctx, name, "new-password")
	if err != nil {
		t.Fatal(err)
	}
	if user, err := db.Resolve(ctx, token); err != nil || user.Role != "user" || user.Username != name {
		t.Fatal(user, err)
	}
	var hash string
	if err = db.pool.QueryRow(ctx, `SELECT password_hash FROM service_auth.users WHERE username=$1`, name).Scan(&hash); err != nil {
		t.Fatal(err)
	}
	if hash == "new-password" || bcrypt.CompareHashAndPassword([]byte(hash), []byte("new-password")) != nil {
		t.Fatal("password not hashed")
	}

	if _, err = db.pool.Exec(ctx, `ALTER TABLE service_auth.users ALTER COLUMN role SET DEFAULT 'operator'`); err != nil {
		t.Fatal(err)
	}
	if err = db.Register(ctx, misconfigured, "new-password"); err == nil {
		t.Fatal("operator default accepted")
	}
	var count int
	if err = db.pool.QueryRow(ctx, `SELECT count(*) FROM service_auth.users WHERE username=$1`, misconfigured).Scan(&count); err != nil || count != 0 {
		t.Fatal("unsafe account committed", count, err)
	}
}
