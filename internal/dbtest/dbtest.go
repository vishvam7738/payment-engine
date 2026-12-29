// Package dbtest gives each test package its own empty database.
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

var (
	once     sync.Once
	testURL  string
	setupErr error
)

// Pool connects to the test database for the calling package. The database is
// recreated on every run. Tests in one package share it, so each test must
// create its own accounts.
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
	once.Do(func() { testURL, setupErr = create(context.Background(), "payment_engine_test_"+name) })
	if setupErr != nil {
		t.Fatalf("create test database: %v", setupErr)
	}
	return testURL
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
