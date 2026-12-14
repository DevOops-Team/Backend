// operator-admin creates/resets one operator via an administrative database connection.
package main

import (
	"context"
	"flag"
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
	flags := flag.NewFlagSet("operator-admin", flag.ContinueOnError)
	initialFlag := flags.Bool("initial", false, "seed initial operator")
	role := flags.String("role", "operator", "account role: user or operator")
	permission := flags.String("permission", "read", "operator permission: read, write or all")
	migrateOnly := flags.Bool("migrate", false, "only apply auth schema migration")
	createOnly := flags.Bool("create-only", false, "create one account without resetting an existing account")
	runtimeRole := flags.String("runtime-role", "", "grant account-management privileges to a non-administrative runtime DB role")
	if err := flags.Parse(os.Args[1:]); err != nil {
		return err
	}
	if *role != "user" && *role != "operator" {
		return fmt.Errorf("role must be user or operator")
	}
	if *permission != "read" && *permission != "write" && *permission != "all" {
		return fmt.Errorf("permission must be read, write or all")
	}
	if (*migrateOnly && (*initialFlag || *createOnly)) || (*initialFlag && *createOnly) {
		return fmt.Errorf("--migrate, --initial and --create-only are mutually exclusive")
	}
	initial := *initialFlag
	if initial && (*role != "operator" || flags.NArg() != 0) {
		return fmt.Errorf("--initial only seeds the initial operator")
	}
	if flags.NArg() > 1 {
		return fmt.Errorf("only one username is accepted")
	}
	user := "admin"
	var password []byte
	if !initial && !*migrateOnly {
		if flags.NArg() == 1 {
			user = flags.Arg(0)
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
	if *runtimeRole != "" {
		if err = db.GrantAccountRuntime(ctx, *runtimeRole); err != nil {
			return err
		}
	}
	if *migrateOnly {
		return nil
	}
	if initial {
		return db.SeedInitial(ctx)
	}
	if *createOnly {
		if err = db.ProvisionNewAccount(ctx, user, string(password), *role, *permission); err != nil {
			return err
		}
		fmt.Fprintln(os.Stdout, "Account created; existing accounts were not overwritten.")
		return nil
	}
	if err = db.ProvisionAccess(ctx, user, string(password), *role, *permission); err != nil {
		return err
	}
	fmt.Fprintln(os.Stdout, "Account saved; previous sessions invalidated.")
	return nil
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
