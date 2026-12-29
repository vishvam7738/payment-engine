// Package dbtest creates empty databases for tests.
package dbtest

import (
	"context"
	"fmt"
	"net/url"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vishvam7738/payment-engine/internal/db"
)

// databases has one function per name, which creates the database only once.
var databases sync.Map

// Pool connects to the test database with the given name. It is recreated on
// every run. Tests that use the same name share it, so each of them must create
// its own accounts. Names must be unique across packages.
func Pool(t *testing.T, name string) *pgxpool.Pool {
	t.Helper()
	pool, err := db.Connect(t.Context(), URL(t, name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// URL returns the address of the same database that Pool connects to.
func URL(t *testing.T, name string) string {
	t.Helper()
	createOnce, _ := databases.LoadOrStore(name, sync.OnceValues(func() (string, error) {
		return create(context.Background(), "payment_engine_test_"+name)
	}))
	address, err := createOnce.(func() (string, error))()
	if err != nil {
		t.Fatalf("create test database: %v", err)
	}
	return address
}

func create(ctx context.Context, name string) (string, error) {
	address, err := url.Parse(db.URL())
	if err != nil {
		return "", err
	}
	conn, err := pgx.Connect(ctx, address.String())
	if err != nil {
		return "", fmt.Errorf("did you run `make up`? %w", err)
	}
	defer conn.Close(ctx)
	quoted := pgx.Identifier{name}.Sanitize()
	if _, err := conn.Exec(ctx, "DROP DATABASE IF EXISTS "+quoted+" WITH (FORCE)"); err != nil {
		return "", err
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+quoted); err != nil {
		return "", err
	}

	address.Path = "/" + name
	pool, err := db.Connect(ctx, address.String())
	if err != nil {
		return "", err
	}
	defer pool.Close()
	_, err = db.Migrate(ctx, pool)
	return address.String(), err
}
