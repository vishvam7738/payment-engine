package process_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/grpc"

	"github.com/vishvam7738/payment-engine/internal/bank"
	"github.com/vishvam7738/payment-engine/internal/bank/bankpb"
	"github.com/vishvam7738/payment-engine/internal/dbtest"
	"github.com/vishvam7738/payment-engine/internal/ledger"
	"github.com/vishvam7738/payment-engine/internal/payments"
	"github.com/vishvam7738/payment-engine/internal/process"
	"github.com/vishvam7738/payment-engine/internal/webhooks"
)

const runAsWorker = "TEST_RUN_AS_WORKER"

// TestMain lets this test program run as a separate worker process, so a test
// can kill it the way a real crash would.
func TestMain(m *testing.M) {
	if os.Getenv(runAsWorker) != "" {
		// Bank errors are expected here, so do not log them.
		log := slog.New(slog.DiscardHandler)
		if err := process.RunWorker(context.Background(), process.ConfigFromEnv(), log); err != nil {
			fmt.Fprintln(os.Stderr, "worker stopped:", err)
			os.Exit(1)
		}
		return
	}
	os.Exit(m.Run())
}

type system struct {
	t                  *testing.T
	pool               *pgxpool.Pool
	cfg                process.Config
	service            *payments.Service
	bank               *grpc.Server
	customer, merchant int64
}

const startBalance = 1_000_000

// newSystem starts a fake bank, but no worker.
func newSystem(t *testing.T, chaos bank.Chaos) *system {
	t.Helper()
	// A database per test, because a worker takes every payment it finds.
	name := "process_" + strings.ToLower(t.Name())
	s := &system{t: t, pool: dbtest.Pool(t, name), cfg: process.ConfigFromEnv()}
	s.cfg.DatabaseURL = dbtest.URL(t, name)
	s.cfg.Queue = fmt.Sprintf("test-%s-%d", t.Name(), time.Now().UnixNano())

	s.cfg.BankAddr = s.startBank("127.0.0.1:0", chaos)

	l := ledger.New(s.pool)
	s.service = payments.New(s.pool, l)

	for id, balance := range map[*int64]int64{&s.customer: startBalance, &s.merchant: 0} {
		account, err := l.OpenAccount(t.Context(), "test", balance)
		if err != nil {
			t.Fatal(err)
		}
		*id = account.ID
	}
	return s
}

// startBank runs a fake bank and returns its address.
func (s *system) startBank(addr string, chaos bank.Chaos) string {
	s.t.Helper()
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		s.t.Fatal(err)
	}
	s.bank = grpc.NewServer()
	bankpb.RegisterBankServer(s.bank, bank.NewServer(s.pool, chaos))
	go s.bank.Serve(listener)
	s.t.Cleanup(s.bank.Stop)
	return listener.Addr().String()
}

// startWorker runs a worker in its own process and returns a function that
// kills it without any warning.
func (s *system) startWorker() (kill func()) {
	s.t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), runAsWorker+"=1",
		"DATABASE_URL="+s.cfg.DatabaseURL, "BANK_ADDR="+s.cfg.BankAddr, "TASK_QUEUE="+s.cfg.Queue)
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		s.t.Fatal(err)
	}
	kill = func() {
		_ = cmd.Process.Kill() // SIGKILL: no clean-up code runs
		_ = cmd.Wait()
	}
	s.t.Cleanup(kill)
	return kill
}

func (s *system) pay(count int) {
	s.t.Helper()
	for i := range count {
		_, _, err := s.service.Create(s.t.Context(), fmt.Sprintf("%s-%d", s.cfg.Queue, i),
			payments.Request{CustomerID: s.customer, MerchantID: s.merchant, Amount: int64(100 + i)})
		if err != nil {
			s.t.Fatal(err)
		}
	}
}

func (s *system) count(query string) (n int64) {
	s.t.Helper()
	if err := s.pool.QueryRow(s.t.Context(), query, s.customer).Scan(&n); err != nil {
		s.t.Fatal(err)
	}
	return n
}

func (s *system) pending() int64 {
	return s.count(`SELECT count(*) FROM payments WHERE customer_id = $1 AND status = 'pending'`)
}

func (s *system) bankTransfers() int64 {
	return s.count(`
		SELECT count(*) FROM payments p JOIN bank.transfers b ON b.reference = 'payment-' || p.id
		WHERE p.customer_id = $1`)
}

func (s *system) pendingRefunds() int64 {
	return s.count(`
		SELECT count(*) FROM refunds r JOIN payments p ON p.id = r.payment_id
		WHERE p.customer_id = $1 AND r.status = 'pending'`)
}

func (s *system) waitUntil(what string, limit time.Duration, done func() bool) {
	s.t.Helper()
	for deadline := time.Now().Add(limit); !done(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			s.t.Fatalf("gave up waiting until %s: %d payments and %d refunds still pending",
				what, s.pending(), s.pendingRefunds())
		}
	}
}

// checkBooks compares our records with the bank's, payment by payment.
func (s *system) checkBooks(count int64) {
	s.t.Helper()
	if got := s.bankTransfers(); got != count {
		s.t.Errorf("bank has %d transfers, want %d", got, count)
	}
	if got := s.count(`
		SELECT count(*) FROM payments p JOIN bank.transfers b ON b.reference = 'payment-' || p.id
		WHERE p.customer_id = $1 AND (b.approved <> (p.status = 'succeeded') OR b.amount <> p.amount)`); got != 0 {
		s.t.Errorf("%d payments disagree with the bank", got)
	}
	paid := s.count(`SELECT coalesce(sum(amount), 0)::bigint FROM payments WHERE customer_id = $1 AND status = 'succeeded'`)
	balance := func(id int64) (n int64) {
		if err := s.pool.QueryRow(s.t.Context(), `SELECT balance FROM accounts WHERE id = $1`, id).Scan(&n); err != nil {
			s.t.Fatal(err)
		}
		return n
	}
	if got := balance(s.merchant); got != paid {
		s.t.Errorf("merchant has %d, want %d", got, paid)
	}
	if got := balance(s.customer); got != startBalance-paid {
		s.t.Errorf("customer has %d, want %d", got, startBalance-paid)
	}
}

// The bank refuses, forgets to answer and declines. Nothing may be lost.
func TestUnreliableBank(t *testing.T) {
	t.Parallel()
	s := newSystem(t, bank.Chaos{
		MaxDelay: 50 * time.Millisecond, RefuseRate: 0.3, LostReplyRate: 0.1, DeclineRate: 0.3,
	})
	s.startWorker()
	s.pay(40)
	s.waitUntil("every payment is finished", 40*time.Second, func() bool { return s.pending() == 0 })
	s.checkBooks(40)
}

// The week 3 goal: kill the worker while the bank is working on payments.
func TestKilledWorker(t *testing.T) {
	t.Parallel()
	s := newSystem(t, bank.Chaos{MaxDelay: 1500 * time.Millisecond, DeclineRate: 0.2})
	kill := s.startWorker()
	s.pay(30)
	s.waitUntil("the bank has some payments", 20*time.Second, func() bool { return s.bankTransfers() >= 5 })
	kill()

	// The bank finishes what it was sent, but nobody is there to hear it.
	time.Sleep(1600 * time.Millisecond)
	unheard := s.count(`
		SELECT count(*) FROM payments p JOIN bank.transfers b ON b.reference = 'payment-' || p.id
		WHERE p.customer_id = $1 AND p.status = 'pending'`)
	t.Logf("after the kill: %d payments pending, %d of them already decided by the bank", s.pending(), unheard)
	if unheard == 0 {
		t.Fatal("the kill did not interrupt any payment, so this test proves nothing")
	}

	s.startWorker()
	s.waitUntil("every payment is finished", 40*time.Second, func() bool { return s.pending() == 0 })
	s.checkBooks(30)
}

// temporalSteps returns how many steps Temporal had to take over in the group that
// starts with this payment, and the error its workflow ended with.
func (s *system) temporalSteps(paymentID int64) (count int, workflowErr error) {
	s.t.Helper()
	c, err := process.NewTemporalClient(s.cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		s.t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(s.t.Context(), 20*time.Second)
	defer cancel()
	var id string
	s.waitUntil("the workflow is started", 20*time.Second, func() bool {
		found, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query: fmt.Sprintf(`WorkflowId STARTS_WITH "%s-payment-%d-"`, s.cfg.Queue, paymentID)})
		if err != nil {
			s.t.Fatal(err)
		}
		if len(found.GetExecutions()) == 0 {
			return false
		}
		id = found.GetExecutions()[0].GetExecution().GetWorkflowId()
		return true
	})
	workflowErr = c.GetWorkflow(ctx, id, "").Get(ctx, nil)
	if ctx.Err() != nil {
		s.t.Fatal("the workflow did not end")
	}
	history := c.GetWorkflowHistory(ctx, id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			s.t.Fatal(err)
		}
		if event.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED {
			count++
		}
	}
	return count, workflowErr
}

// When nothing goes wrong, the worker does every step itself.
func TestHealthyPaymentIsCheap(t *testing.T) {
	t.Parallel()
	s := newSystem(t, bank.Chaos{})
	s.startWorker()
	s.pay(1)
	steps, err := s.temporalSteps(s.count(`SELECT id FROM payments WHERE customer_id = $1`))
	if steps != 0 || err != nil {
		t.Errorf("Temporal ran %d steps and ended with %v, want 0 steps and no error", steps, err)
	}
	s.checkBooks(1)
}

// Trying again cannot fix a payment that the bank rejects, so it stops at once
// and keeps the money held until a person has looked at it. The other payments of
// its group are not affected.
func TestRejectedPaymentStops(t *testing.T) {
	t.Parallel()
	s := newSystem(t, bank.Chaos{})
	s.pay(3)
	id := s.count(`SELECT min(id) FROM payments WHERE customer_id = $1`)
	if _, err := s.pool.Exec(t.Context(), `INSERT INTO bank.transfers (reference, amount, approved) VALUES ($1, 999, true)`,
		fmt.Sprintf("payment-%d", id)); err != nil {
		t.Fatal(err)
	}
	s.startWorker()
	steps, err := s.temporalSteps(id)
	var failure *temporal.ApplicationError
	if !errors.As(err, &failure) || failure.Type() != "NeedsAttention" {
		t.Errorf("workflow ended with %v, want NeedsAttention", err)
	}
	if steps != 0 || s.pending() != 1 {
		t.Errorf("%d more steps and %d payments pending, want 0 and 1", steps, s.pending())
	}
	if got := s.count(`SELECT balance FROM accounts WHERE id = $1`); got != startBalance-100-101-102 {
		t.Errorf("customer has %d, want the money to stay held", got)
	}
}

func TestStartingTwiceIsHarmless(t *testing.T) {
	t.Parallel()
	s := newSystem(t, bank.Chaos{})
	temporalClient, err := process.NewTemporalClient(s.cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer temporalClient.Close()
	starter := process.Starter{Client: temporalClient, Queue: s.cfg.Queue}

	s.pay(1)
	id := s.count(`SELECT id FROM payments WHERE customer_id = $1`)
	start := func() {
		t.Helper()
		// Temporal can be slow to answer while many tests run.
		s.waitUntil("Temporal starts the payment", 20*time.Second, func() bool {
			return starter.StartPayments(t.Context(), []int64{id}) == nil
		})
	}
	start()
	start()
	s.startWorker()
	s.waitUntil("the payment is finished", 20*time.Second, func() bool { return s.pending() == 0 })
	start()
	time.Sleep(time.Second) // time for the last one to do harm
	s.checkBooks(1)
}

// While the bank is unreachable a payment must wait, not fail: the bank may
// already have moved the money.
func TestBankOutage(t *testing.T) {
	t.Parallel()
	s := newSystem(t, bank.Chaos{})
	s.bank.Stop()
	s.startWorker()
	s.pay(10)
	s.waitUntil("every payment is started", 20*time.Second, func() bool {
		return s.count(`SELECT count(*) FROM payments WHERE customer_id = $1 AND workflow_started_at IS NULL`) == 0
	})
	time.Sleep(4 * time.Second)
	if got := s.pending(); got != 10 {
		t.Errorf("%d payments pending while the bank is down, want 10", got)
	}
	s.startBank(s.cfg.BankAddr, bank.Chaos{})
	s.waitUntil("every payment is finished", 30*time.Second, func() bool { return s.pending() == 0 })
	s.checkBooks(10)
	if steps, err := s.temporalSteps(s.count(`SELECT min(id) FROM payments WHERE customer_id = $1`)); steps == 0 || err != nil {
		t.Errorf("Temporal ran %d steps and ended with %v, want it to take over during the outage", steps, err)
	}
}

// Refunds survive a killed worker in the same way as payments.
func TestKilledWorkerDuringRefunds(t *testing.T) {
	t.Parallel()
	s := newSystem(t, bank.Chaos{})
	kill := s.startWorker()
	s.pay(1)
	s.waitUntil("the payment is finished", 20*time.Second, func() bool { return s.pending() == 0 })
	paymentID := s.count(`SELECT id FROM payments WHERE customer_id = $1`)

	// From now on the bank is slow and sometimes says no.
	s.bank.Stop()
	s.startBank(s.cfg.BankAddr, bank.Chaos{MaxDelay: 1500 * time.Millisecond, DeclineRate: 0.3})
	for i := range 30 {
		if _, _, err := s.service.CreateRefund(t.Context(), fmt.Sprintf("%s-%d", s.cfg.Queue, i),
			payments.RefundRequest{PaymentID: paymentID, Amount: 3}); err != nil {
			t.Fatal(err)
		}
	}
	decided := func(status string) int64 {
		return s.count(`
			SELECT count(*) FROM refunds r
			JOIN payments p ON p.id = r.payment_id
			JOIN bank.transfers b ON b.reference = 'refund-' || r.id
			WHERE p.customer_id = $1 AND ` + status)
	}
	s.waitUntil("the bank has some refunds", 20*time.Second, func() bool { return decided("true") >= 5 })
	kill()
	time.Sleep(1600 * time.Millisecond)
	unheard := decided("r.status = 'pending'")
	t.Logf("after the kill: %d refunds pending, %d of them already decided by the bank", s.pendingRefunds(), unheard)
	if unheard == 0 {
		t.Fatal("the kill did not interrupt any refund, so this test proves nothing")
	}

	s.startWorker()
	s.waitUntil("every refund is finished", 40*time.Second, func() bool { return s.pendingRefunds() == 0 })
	if got := decided("b.approved <> (r.status = 'succeeded') OR b.amount <> r.amount"); got != 0 {
		t.Errorf("%d refunds disagree with the bank", got)
	}
	if got := decided("true"); got != 30 {
		t.Errorf("bank has %d refunds, want 30", got)
	}
	refunded := decided("b.approved") * 3
	if got := s.count(`SELECT refunded_amount FROM payments WHERE customer_id = $1`); got != refunded {
		t.Errorf("payment says %d was refunded, want %d", got, refunded)
	}
	if got := s.count(`SELECT balance FROM accounts WHERE id = $1`); got != startBalance-100+refunded {
		t.Errorf("customer has %d, want %d", got, startBalance-100+refunded)
	}
}

// The worker is killed after the merchant got the message but before it could
// save that. Another worker must send the same message again.
func TestWebhookSurvivesKilledWorker(t *testing.T) {
	t.Parallel()
	s := newSystem(t, bank.Chaos{})
	var secret string
	var attempts atomic.Int32
	ids, hang := make(chan string, 10), make(chan struct{})
	shop := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if err := webhooks.Verify(secret, r.Header, body, time.Now()); err != nil {
			t.Error(err)
		}
		ids <- r.Header.Get("Webhook-Id")
		if attempts.Add(1) == 1 {
			<-hang
		}
	}))
	defer shop.Close()
	defer close(hang)
	secret, err := webhooks.New(s.pool, slog.New(slog.DiscardHandler)).Set(t.Context(), s.merchant, shop.URL)
	if err != nil {
		t.Fatal(err)
	}

	receive := func() string {
		t.Helper()
		select {
		case id := <-ids:
			return id
		case <-time.After(20 * time.Second):
			t.Fatal("no message arrived")
			return ""
		}
	}
	kill := s.startWorker()
	s.pay(1)
	first := receive()
	kill()

	events := func(condition string) int64 {
		var n int64
		if err := s.pool.QueryRow(t.Context(),
			`SELECT count(*) FROM webhook_events WHERE account_id = $1 AND `+condition, s.merchant).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if events("delivered_at IS NULL AND next_attempt_at > now() + interval '15 seconds'") != 1 {
		t.Error("the killed worker's message is not waiting to be sent again")
	}
	// Do not wait for the killed worker's claim to run out.
	if _, err := s.pool.Exec(t.Context(),
		`UPDATE webhook_events SET next_attempt_at = now() WHERE account_id = $1`, s.merchant); err != nil {
		t.Fatal(err)
	}
	s.startWorker()
	if second := receive(); second != first {
		t.Errorf("sent again as %s, want %s", second, first)
	}
	s.waitUntil("the message is marked as delivered", 5*time.Second, func() bool { return events("delivered_at IS NOT NULL") == 1 })
}
