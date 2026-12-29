package payments_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/vishvam7738/payment-engine/internal/payments"
)

// paid makes a payment that the bank has approved.
func (f *fixture) paid(amount int64) payments.Payment {
	f.t.Helper()
	p := f.pay(amount)
	if err := f.service.Settle(f.t.Context(), p.ID, "bank-1"); err != nil {
		f.t.Fatal(err)
	}
	return p
}

func (f *fixture) refund(key string, p payments.Payment, amount int64) payments.Refund {
	f.t.Helper()
	r, _, err := f.service.CreateRefund(f.t.Context(), f.t.Name()+key,
		payments.RefundRequest{PaymentID: p.ID, Amount: amount})
	if err != nil {
		f.t.Error(err)
	}
	return r
}

// wantRefund checks the refund. An empty reason means it has not failed.
func (f *fixture) wantRefund(r payments.Refund, status payments.Status, reason string) {
	f.t.Helper()
	r, err := f.service.GetRefund(f.t.Context(), r.ID)
	if err != nil {
		f.t.Fatal(err)
	}
	got := ""
	if r.FailureReason != nil {
		got = *r.FailureReason
	}
	if r.Status != status || got != reason {
		f.t.Errorf("refund is %s %q, want %s %q", r.Status, got, status, reason)
	}
}

func (f *fixture) wantRefunded(p payments.Payment, want int64) {
	f.t.Helper()
	p, err := f.service.Get(f.t.Context(), p.ID)
	if err != nil {
		f.t.Fatal(err)
	}
	if p.RefundedAmount != want {
		f.t.Errorf("refunded amount is %d, want %d", p.RefundedAmount, want)
	}
}

// The week 4 goal: 50 different refunds at once cannot give back more than was paid.
func TestParallelRefundsNeverExceedPayment(t *testing.T) {
	f := setup(t)
	p := f.paid(499)

	refunds := make([]payments.Refund, 50)
	var wg sync.WaitGroup
	for i := range refunds {
		wg.Go(func() { refunds[i] = f.refund(fmt.Sprint(i), p, 100) })
	}
	wg.Wait()

	var allowed []payments.Refund
	for _, r := range refunds {
		if r.Status == payments.StatusPending {
			allowed = append(allowed, r)
		} else {
			f.wantRefund(r, payments.StatusFailed, payments.ReasonExceedsPayment)
		}
	}
	if len(allowed) != 4 {
		t.Fatalf("%d refunds of 100 were allowed for a payment of 499, want 4", len(allowed))
	}
	f.wantRefunded(p, 400)
	f.want(p, payments.StatusSucceeded, 501, 99) // 400 is held

	// The bank approves three and declines one. Only that one can be refunded again.
	for i, r := range allowed {
		finish := f.service.SettleRefund
		if i == 0 {
			finish = f.service.ReleaseRefund
		}
		wg.Go(func() {
			if err := finish(t.Context(), r.ID, "bank-2"); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	f.wantRefunded(p, 300)
	f.want(p, payments.StatusSucceeded, 801, 199)
	f.wantRefund(f.refund("too much", p, 200), payments.StatusFailed, payments.ReasonExceedsPayment)
	f.wantRefund(f.refund("the rest", p, 199), payments.StatusPending, "")
}

func TestSameRefund50TimesRefundsOnce(t *testing.T) {
	f := setup(t)
	p := f.paid(400)
	refunds := make([]payments.Refund, 50)
	var wg sync.WaitGroup
	for i := range refunds {
		wg.Go(func() { refunds[i] = f.refund("same", p, 100) })
	}
	wg.Wait()
	for _, r := range refunds {
		if r.ID != refunds[0].ID {
			t.Fatalf("got refunds %d and %d for one key", r.ID, refunds[0].ID)
		}
	}
	f.wantRefunded(p, 100)

	for name, req := range map[string]payments.RefundRequest{
		"amount":  {PaymentID: p.ID, Amount: 101},
		"reason":  {PaymentID: p.ID, Amount: 100, Reason: "other"},
		"payment": {PaymentID: f.paid(200).ID, Amount: 100},
	} {
		if _, _, err := f.service.CreateRefund(t.Context(), f.t.Name()+"same", req); !errors.Is(err, payments.ErrKeyReused) {
			t.Errorf("same key with a different %s: got %v, want ErrKeyReused", name, err)
		}
	}
}

func TestFinishingRefundTwiceMovesMoneyOnce(t *testing.T) {
	for _, tt := range []struct {
		name                         string
		finish, opposite             func(*payments.Service, context.Context, int64, string) error
		status                       payments.Status
		reason                       string
		customer, merchant, refunded int64
	}{
		{"settle", (*payments.Service).SettleRefund, (*payments.Service).ReleaseRefund,
			payments.StatusSucceeded, "", 700, 300, 100},
		{"release", (*payments.Service).ReleaseRefund, (*payments.Service).SettleRefund,
			payments.StatusFailed, payments.ReasonBankDeclined, 600, 400, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := setup(t)
			p := f.paid(400)
			r := f.refund("", p, 100)
			var wg sync.WaitGroup
			for range 10 {
				wg.Go(func() {
					if err := tt.finish(f.service, t.Context(), r.ID, "bank-2"); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			if err := tt.opposite(f.service, t.Context(), r.ID, "bank-2"); !errors.Is(err, payments.ErrAlreadyFinished) {
				t.Errorf("opposite result: got error %v, want ErrAlreadyFinished", err)
			}
			f.wantRefund(r, tt.status, tt.reason)
			f.wantRefunded(p, tt.refunded)
			f.want(p, payments.StatusSucceeded, tt.customer, tt.merchant)
		})
	}
}

// A refused refund is final, even if the same request would be allowed later.
func TestRefusedRefundStaysRefused(t *testing.T) {
	f := setup(t)
	p := f.pay(400)
	early := f.refund("early", p, 100)
	f.wantRefund(early, payments.StatusFailed, payments.ReasonPaymentNotPaid)
	if err := f.service.Settle(t.Context(), p.ID, "bank-1"); err != nil {
		t.Fatal(err)
	}

	// The merchant spends the money, so it cannot be given back.
	spent, _, err := f.service.Create(t.Context(), t.Name()+"spend",
		payments.Request{CustomerID: f.merchant, MerchantID: f.customer, Amount: 350})
	if err != nil {
		t.Fatal(err)
	}
	poor := f.refund("poor", p, 100)
	f.wantRefund(poor, payments.StatusFailed, payments.ReasonInsufficientFunds)
	if err := f.service.Release(t.Context(), spent.ID, "bank-2"); err != nil {
		t.Fatal(err)
	}

	if again := f.refund("early", p, 100); again.ID != early.ID || again.Status != payments.StatusFailed {
		t.Errorf("retry got refund %d %s, want refund %d again", again.ID, again.Status, early.ID)
	}
	if again := f.refund("poor", p, 100); again.ID != poor.ID || again.Status != payments.StatusFailed {
		t.Errorf("retry got refund %d %s, want refund %d again", again.ID, again.Status, poor.ID)
	}
	f.wantRefunded(p, 0)
	f.want(p, payments.StatusSucceeded, 600, 400)
}

// Payments and refunds between the same two accounts, in both directions.
func TestParallelRefundsDoNotDeadlock(t *testing.T) {
	f := setup(t)
	there := f.paid(1_000)
	back, _, err := f.service.Create(t.Context(), t.Name()+"back",
		payments.Request{CustomerID: f.merchant, MerchantID: f.customer, Amount: 500})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.service.Settle(t.Context(), back.ID, "bank-1"); err != nil {
		t.Fatal(err)
	}

	jobs := make(chan int)
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for i := range jobs {
				if t.Failed() {
					continue
				}
				p, finish := []payments.Payment{there, back}[i%2], f.service.SettleRefund
				if i%3 == 0 {
					finish = f.service.ReleaseRefund
				}
				if err := finish(t.Context(), f.refund(fmt.Sprint(i), p, 1).ID, "bank-2"); err != nil {
					t.Error(err)
				}
			}
		})
	}
	for i := range 300 {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	f.wantRefunded(there, 100)
	f.wantRefunded(back, 100)
	f.want(there, payments.StatusSucceeded, 500, 500)
}

func TestMissedRefundIsStartedLater(t *testing.T) {
	f := setup(t)
	p := f.paid(400)
	f.starter.down = true
	r := f.refund("", p, 100)
	f.wantRefund(r, payments.StatusPending, "")
	f.starter.down = false
	for range 2 {
		if _, err := f.service.StartMissed(t.Context(), 0); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.starter.refunds[r.ID]; got != 1 {
		t.Errorf("refund was started %d times, want 1", got)
	}
}

// Every payment and refund that ends tells the merchant exactly once.
func TestMerchantIsToldEveryResult(t *testing.T) {
	f := setup(t)
	if _, err := f.webhooks.Set(t.Context(), f.merchant, "http://127.0.0.1:1"); err != nil {
		t.Fatal(err)
	}
	f.pay(5_000) // not enough money
	declined, p := f.pay(100), f.paid(400)
	waiting := f.pay(1)
	for range 2 {
		if err := f.service.Release(t.Context(), declined.ID, "bank-1"); err != nil {
			t.Fatal(err)
		}
	}
	good, bad := f.refund("good", p, 100), f.refund("bad", p, 100)
	f.refund("too much", p, 500)
	for range 2 {
		if err := errors.Join(f.service.SettleRefund(t.Context(), good.ID, "bank-2"),
			f.service.ReleaseRefund(t.Context(), bad.ID, "bank-3")); err != nil {
			t.Fatal(err)
		}
	}

	rows, err := f.pool.Query(t.Context(), `
		SELECT concat_ws(' ', type, payload->'data'->>'status', payload->'data'->>'amount', payload->'data'->>'failure_reason')
		FROM webhook_events WHERE account_id = $1 ORDER BY id`, f.merchant)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		got = append(got, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"payment.failed failed 5000 insufficient_funds",
		"payment.succeeded succeeded 400",
		"payment.failed failed 100 bank_declined",
		"refund.failed failed 500 exceeds_payment",
		"refund.succeeded succeeded 100",
		"refund.failed failed 100 bank_declined",
	}
	if !slices.Equal(got, want) {
		t.Errorf("merchant was told:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	f.want(waiting, payments.StatusPending, 699, 300)
}

// Even if the code forgot to check, the database would refuse.
func TestDatabaseRefusesTooMuchRefund(t *testing.T) {
	f := setup(t)
	p := f.paid(400)
	for _, amount := range []int64{401, -1} {
		if _, err := f.pool.Exec(t.Context(), `UPDATE payments SET refunded_amount = $2 WHERE id = $1`, p.ID, amount); err == nil {
			t.Errorf("the database accepted a refunded amount of %d for a payment of 400", amount)
		}
	}
}
