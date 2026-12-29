package payments_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vishvam7738/payment-engine/internal/dbtest"
	"github.com/vishvam7738/payment-engine/internal/ledger"
	"github.com/vishvam7738/payment-engine/internal/payments"
	"github.com/vishvam7738/payment-engine/internal/webhooks"
)

// starter counts how often each payment and refund was started. It fails while
// down is set.
type starter struct {
	mu                sync.Mutex
	down              bool
	payments, refunds map[int64]int
}

func (s *starter) StartPayments(_ context.Context, ids []int64) error {
	return s.start(s.payments, ids)
}
func (s *starter) StartRefunds(_ context.Context, ids []int64) error { return s.start(s.refunds, ids) }

func (s *starter) start(count map[int64]int, ids []int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		return errors.New("temporal is down")
	}
	for _, id := range ids {
		count[id]++
	}
	return nil
}

type fixture struct {
	t                  *testing.T
	pool               *pgxpool.Pool
	ledger             *ledger.Ledger
	service            *payments.Service
	webhooks           *webhooks.Service
	starter            *starter
	customer, merchant int64
}

func setup(t *testing.T) *fixture {
	t.Helper()
	pool := dbtest.Pool(t, "payments")
	log := slog.New(slog.DiscardHandler)
	f := &fixture{t: t, pool: pool, ledger: ledger.New(pool), webhooks: webhooks.New(pool, log),
		starter: &starter{payments: map[int64]int{}, refunds: map[int64]int{}}}
	f.service = payments.New(pool, f.ledger)
	for id, balance := range map[*int64]int64{&f.customer: 1_000, &f.merchant: 0} {
		account, err := f.ledger.OpenAccount(t.Context(), "test", balance)
		if err != nil {
			t.Fatal(err)
		}
		*id = account.ID
	}
	return f
}

func (f *fixture) pay(amount int64) payments.Payment {
	f.t.Helper()
	p, _, err := f.service.Create(f.t.Context(), fmt.Sprintf("%s-%d", f.t.Name(), amount),
		payments.Request{CustomerID: f.customer, MerchantID: f.merchant, Amount: amount})
	if err != nil {
		f.t.Fatal(err)
	}
	return p
}

func (f *fixture) want(p payments.Payment, status payments.Status, customer, merchant int64) {
	f.t.Helper()
	p, err := f.service.Get(f.t.Context(), p.ID)
	if err != nil {
		f.t.Fatal(err)
	}
	if p.Status != status {
		f.t.Errorf("payment is %s, want %s", p.Status, status)
	}
	for id, want := range map[int64]int64{f.customer: customer, f.merchant: merchant} {
		account, err := f.ledger.Account(f.t.Context(), id)
		if err != nil {
			f.t.Fatal(err)
		}
		if account.Balance != want {
			f.t.Errorf("account %d has %d, want %d", id, account.Balance, want)
		}
	}
}

// held returns the total in the held account.
func (f *fixture) held() int64 {
	f.t.Helper()
	var id int64
	if err := f.pool.QueryRow(f.t.Context(), `SELECT id FROM accounts WHERE code = 'payments_held'`).Scan(&id); err != nil {
		f.t.Fatal(err)
	}
	account, err := f.ledger.Account(f.t.Context(), id)
	if err != nil {
		f.t.Fatal(err)
	}
	return account.Balance
}

func TestHeldMoneyCannotBeSpentAgain(t *testing.T) {
	f := setup(t)
	before := f.held()
	f.want(f.pay(700), payments.StatusPending, 300, 0)
	f.want(f.pay(301), payments.StatusFailed, 300, 0)
	if got := f.held() - before; got != 700 {
		t.Errorf("%d more is held, want 700", got)
	}
}

// While one payment is being saved, other customers must not have to wait for it.
func TestPaymentsOfDifferentCustomersDoNotWait(t *testing.T) {
	f, other := setup(t), setup(t)
	tx, err := f.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	var held int64
	if err := tx.QueryRow(t.Context(), `SELECT id FROM accounts WHERE code = 'payments_held'`).Scan(&held); err != nil {
		t.Fatal(err)
	}
	if _, err := f.ledger.TransferTx(t.Context(), tx, f.customer, held, 100, "not saved yet"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, _, err := other.service.Create(ctx, t.Name(),
		payments.Request{CustomerID: other.customer, MerchantID: other.merchant, Amount: 100}); err != nil {
		t.Errorf("another customer's payment had to wait: %v", err)
	}
}

// Temporal can run a step more than once, even at the same time.
func TestFinishingTwiceMovesMoneyOnce(t *testing.T) {
	for _, tt := range []struct {
		name               string
		finish             func(*payments.Service, context.Context, int64, string) error
		opposite           func(*payments.Service, context.Context, int64, string) error
		status             payments.Status
		customer, merchant int64
	}{
		{"settle", (*payments.Service).Settle, (*payments.Service).Release, payments.StatusSucceeded, 600, 400},
		{"release", (*payments.Service).Release, (*payments.Service).Settle, payments.StatusFailed, 1_000, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := setup(t)
			p := f.pay(400)
			var wg sync.WaitGroup
			for range 10 {
				wg.Go(func() {
					if err := tt.finish(f.service, t.Context(), p.ID, "bank-1"); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			f.want(p, tt.status, tt.customer, tt.merchant)

			if err := tt.opposite(f.service, t.Context(), p.ID, "bank-1"); !errors.Is(err, payments.ErrAlreadyFinished) {
				t.Errorf("opposite result: got error %v, want ErrAlreadyFinished", err)
			}
			f.want(p, tt.status, tt.customer, tt.merchant)
		})
	}
}

// startNew starts everything the tests before this one left behind, too.
func (f *fixture) startNew() error {
	for {
		started, err := f.service.StartNew(f.t.Context(), f.starter)
		if started == 0 || err != nil {
			return err
		}
	}
}

// Several workers look for new payments at the same time.
func TestWorkersShareNewPayments(t *testing.T) {
	f := setup(t)
	var ids []int64
	for amount := range int64(20) {
		ids = append(ids, f.pay(amount+1).ID)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := f.startNew(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	for _, id := range ids {
		if got := f.starter.payments[id]; got != 1 {
			t.Errorf("payment %d was started %d times, want 1", id, got)
		}
	}
}

// Payments and refunds are accepted while Temporal is down, and started once it
// is back.
func TestEverythingIsStartedOnce(t *testing.T) {
	f := setup(t)
	paid := f.paid(400)
	f.starter.down = true
	p, r := f.pay(100), f.refund("", paid, 50)
	f.want(p, payments.StatusPending, 500, 350)
	if err := f.startNew(); err == nil {
		t.Error("StartNew reported no error while Temporal was down")
	}

	f.starter.down = false
	for range 2 {
		if err := f.startNew(); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.starter.payments[p.ID]; got != 1 {
		t.Errorf("payment was started %d times, want 1", got)
	}
	if got := f.starter.refunds[r.ID]; got != 1 {
		t.Errorf("refund was started %d times, want 1", got)
	}
	if got := f.starter.payments[paid.ID]; got != 0 {
		t.Errorf("a finished payment was started %d times", got)
	}
}
