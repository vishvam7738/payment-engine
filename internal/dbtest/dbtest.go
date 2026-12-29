// Package dbtest gives tests a connection to the test database.
package dbtest

import (
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vishvam7738/payment-engine/internal/db"
)

const defaultURL = "postgres://payment:payment@localhost:5440/payment_engine_test?sslmode=disable"

// Pool connects to the test database and applies any missing migrations.
// Tests share the database, so each one must create its own accounts.
func Pool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		url = defaultURL
	}
	pool, err := db.Connect(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	return pool
}
