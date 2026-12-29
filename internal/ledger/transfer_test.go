package ledger_test

import (
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vishvam7738/payment-engine/internal/ledger"
)

// fundedAccount creates an account and pays amount into it from a clearing account.
func fundedAccount(t *testing.T, l *ledger.Ledger, amount int64) int64 {
	t.Helper()
	clearing := newAccount(t, l, "bank clearing", true)
	id := newAccount(t, l, "customer", false)
	if _, err := l.Transfer(t.Context(), clearing, id, amount, "deposit"); err != nil {
		t.Fatalf("deposit: %v", err)
	}
	return id
}

// checkAccount verifies the balance and that it equals the sum of the entries.
func checkAccount(t *testing.T, pool *pgxpool.Pool, id int64) (balance int64) {
	t.Helper()
	var entries int64
	if err := pool.QueryRow(t.Context(), `
		SELECT a.balance, (SELECT coalesce(sum(amount), 0)::bigint FROM ledger_entries WHERE account_id = a.id)
		FROM accounts a WHERE a.id = $1`, id).Scan(&balance, &entries); err != nil {
		t.Fatal(err)
	}
	if balance != entries {
		t.Errorf("account %d: balance is %d but its entries add up to %d", id, balance, entries)
	}
	return balance
}

func TestTransferMovesMoney(t *testing.T) {
	l, pool := newLedger(t)
	from, to := fundedAccount(t, l, 10_000), newAccount(t, l, "merchant", false)

	txID, err := l.Transfer(t.Context(), from, to, 2_500, "order 1")
	if err != nil {
		t.Fatal(err)
	}
	if got := checkAccount(t, pool, from); got != 7_500 {
		t.Errorf("sender has %d, want 7500", got)
	}
	if got := checkAccount(t, pool, to); got != 2_500 {
		t.Errorf("receiver has %d, want 2500", got)
	}
	var entries int
	if err := pool.QueryRow(t.Context(),
		`SELECT count(*) FROM ledger_entries WHERE transaction_id = $1`, txID).Scan(&entries); err != nil {
		t.Fatal(err)
	}
	if entries != 2 {
		t.Errorf("transaction has %d entries, want 2", entries)
	}
}

func TestTransferRejectsBadRequests(t *testing.T) {
	l, pool := newLedger(t)
	from, to := fundedAccount(t, l, 1_000), newAccount(t, l, "merchant", false)

	tests := []struct {
		name             string
		from, to, amount int64
		want             error
	}{
		{"zero amount", from, to, 0, ledger.ErrInvalidAmount},
		{"negative amount", from, to, -5, ledger.ErrInvalidAmount},
		{"same account", from, from, 100, ledger.ErrSameAccount},
		{"unknown sender", -1, to, 100, ledger.ErrAccountNotFound},
		{"unknown receiver", from, -1, 100, ledger.ErrAccountNotFound},
		{"too much money", from, to, 1_001, ledger.ErrInsufficientFunds},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := l.Transfer(t.Context(), tt.from, tt.to, tt.amount, "bad"); !errors.Is(err, tt.want) {
				t.Errorf("got error %v, want %v", err, tt.want)
			}
		})
	}
	if got := checkAccount(t, pool, from); got != 1_000 {
		t.Errorf("sender has %d after rejected transfers, want 1000", got)
	}
}

// 50 requests try to spend 10 each from a balance of 100. Exactly 10 can win.
func TestTransferCannotOverspend(t *testing.T) {
	l, pool := newLedger(t)
	from, to := fundedAccount(t, l, 100), newAccount(t, l, "merchant", false)

	var ok atomic.Int64
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			_, err := l.Transfer(t.Context(), from, to, 10, "race")
			if err == nil {
				ok.Add(1)
			} else if !errors.Is(err, ledger.ErrInsufficientFunds) {
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
	wg.Wait()

	if ok.Load() != 10 {
		t.Errorf("%d transfers succeeded, want 10", ok.Load())
	}
	if got := checkAccount(t, pool, from); got != 0 {
		t.Errorf("sender has %d, want 0", got)
	}
	if got := checkAccount(t, pool, to); got != 100 {
		t.Errorf("receiver has %d, want 100", got)
	}
}

// The week 1 goal: 1,000 transfers in random directions, 50 at a time.
// Opposite transfers (A to B and B to A) will deadlock if locks are taken carelessly.
func TestTransfer1000InParallel(t *testing.T) {
	const accounts, transfers, workers, start = 5, 1_000, 50, 1_000_000
	l, pool := newLedger(t)
	ids := make([]int64, accounts)
	for i := range ids {
		ids[i] = fundedAccount(t, l, start)
	}

	want := make([]atomic.Int64, accounts)
	jobs := make(chan struct{})
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range jobs {
				if t.Failed() {
					continue // one error is enough, so skip the rest
				}
				from := rand.IntN(accounts)
				to := (from + 1 + rand.IntN(accounts-1)) % accounts
				amount := int64(1 + rand.IntN(500))
				if _, err := l.Transfer(t.Context(), ids[from], ids[to], amount, "parallel"); err != nil {
					t.Errorf("transfer: %v", err)
					continue
				}
				want[from].Add(-amount)
				want[to].Add(amount)
			}
		})
	}
	for range transfers {
		jobs <- struct{}{}
	}
	close(jobs)
	wg.Wait()
	if t.Failed() {
		return
	}

	for i, id := range ids {
		if got := checkAccount(t, pool, id); got != start+want[i].Load() {
			t.Errorf("account %d has %d, want %d", id, got, start+want[i].Load())
		}
	}
}
