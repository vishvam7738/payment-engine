package ledger_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vishvam7738/payment-engine/internal/dbtest"
	"github.com/vishvam7738/payment-engine/internal/ledger"
)

func newLedger(t *testing.T) (*ledger.Ledger, *pgxpool.Pool) {
	t.Helper()
	pool := dbtest.Pool(t, "ledger")
	return ledger.New(pool), pool
}

func newAccount(t *testing.T, l *ledger.Ledger, name string, allowNegative bool) int64 {
	t.Helper()
	id, err := l.CreateAccount(t.Context(), name, allowNegative)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// insertEntries writes one ledger transaction directly, bypassing Transfer.
func insertEntries(ctx context.Context, pool *pgxpool.Pool, entries map[int64]int64) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var id int64
		if err := tx.QueryRow(ctx,
			`INSERT INTO ledger_transactions (description) VALUES ('setup test') RETURNING id`).Scan(&id); err != nil {
			return err
		}
		for account, amount := range entries {
			if _, err := tx.Exec(ctx,
				`INSERT INTO ledger_entries (transaction_id, account_id, amount) VALUES ($1, $2, $3)`,
				id, account, amount); err != nil {
				return err
			}
		}
		return nil
	})
}

func wantError(t *testing.T, err error, text string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), text) {
		t.Fatalf("got error %v, want one containing %q", err, text)
	}
}

func TestSetupNewAccountStartsAtZero(t *testing.T) {
	l, _ := newLedger(t)
	account, err := l.Account(t.Context(), newAccount(t, l, "asha", false))
	if err != nil || account.Balance != 0 {
		t.Fatalf("got balance %d, error %v; want 0, nil", account.Balance, err)
	}
}

func TestSetupDatabaseProtectsLedger(t *testing.T) {
	l, pool := newLedger(t)
	a, b := newAccount(t, l, "a", false), newAccount(t, l, "b", false)

	if err := insertEntries(t.Context(), pool, map[int64]int64{a: -100, b: 100}); err != nil {
		t.Fatalf("balanced entries were rejected: %v", err)
	}
	wantError(t, insertEntries(t.Context(), pool, map[int64]int64{a: -100, b: 90}), "add up to zero")

	for _, sql := range []string{
		`UPDATE ledger_entries SET amount = 5 WHERE account_id = $1`,
		`DELETE FROM ledger_entries WHERE account_id = $1`,
	} {
		_, err := pool.Exec(t.Context(), sql, a)
		wantError(t, err, "cannot be changed or deleted")
	}

	_, err := pool.Exec(t.Context(), `UPDATE accounts SET balance = -1 WHERE id = $1`, a)
	wantError(t, err, "balance_not_negative")
}
