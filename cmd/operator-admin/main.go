// operator-admin creates/resets one operator via an administrative database connection.
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/DevOops-Team/Backend/internal/operator"
	"golang.org/x/term"
)

func run() error {
	dsn := os.Getenv("OPERATOR_ADMIN_DATABASE_URL")
	if dsn == "" {
		return fmt.Errorf("OPERATOR_ADMIN_DATABASE_URL is required")
	}
	initial := len(os.Args) == 2 && os.Args[1] == "--initial"
	user := "admin"
	var password []byte
	if !initial {
		if len(os.Args) > 1 {
			user = os.Args[1]
		}
		fmt.Fprint(os.Stderr, "Password: ")
		var err error
		password, err = term.ReadPassword(int(os.Stdin.Fd()))
		fmt.Fprintln(os.Stderr)
		if err != nil {
			return err
		}
		defer clear(password)
		if len(password) < 8 || len(password) > 72 {
			return fmt.Errorf("password must contain 8 to 72 bytes")
		}
		fmt.Fprint(os.Stderr, "Confirm password: ")
		confirm, err := term.ReadPassword(int(os.Stdin.Fd()))
		fmt.Fprintln(os.Stderr)
		if err != nil {
			return err
		}
		defer clear(confirm)
		if string(confirm) != string(password) {
			return fmt.Errorf("passwords do not match")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := operator.Open(ctx, dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	if err = db.Migrate(ctx); err != nil {
		return err
	}
	if initial {
		return db.SeedInitial(ctx)
	}
	if err = db.Provision(ctx, user, string(password)); err != nil {
		return err
	}
	fmt.Fprintln(os.Stdout, "Operator saved; previous sessions invalidated.")
	return nil
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
