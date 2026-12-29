package reconcile_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/vishvam7738/payment-engine/internal/bank"
	"github.com/vishvam7738/payment-engine/internal/bank/bankpb"
	"github.com/vishvam7738/payment-engine/internal/dbtest"
	"github.com/vishvam7738/payment-engine/internal/ledger"
	"github.com/vishvam7738/payment-engine/internal/payments"
	"github.com/vishvam7738/payment-engine/internal/reconcile"
)

// noStarter leaves everything pending, so each test decides when to finish it.
type noStarter struct{}

func (noStarter) StartPayment(context.Context, int64) error { return nil }
func (noStarter) StartRefund(context.Context, int64) error  { return nil }

type fixture struct {
	t                  *testing.T
	pool               *pgxpool.Pool
	payments           *payments.Service
	bank               *bank.Client
	service            *reconcile.Service
	customer, merchant int64
}

// setup starts from books without mismatches. Tests share a database, so every
// test must repair what it broke.
func setup(t *testing.T) *fixture {
	t.Helper()
	log := slog.New(slog.DiscardHandler)
	f := &fixture{t: t, pool: dbtest.Pool(t, "reconcile")}
	l := ledger.New(f.pool)
	f.payments = payments.New(f.pool, l, noStarter{}, log)
	f.bank = connect(t, bank.NewServer(f.pool, bank.Chaos{DeclineRate: 0.3}))
	f.service = reconcile.New(f.pool, f.bank, log)
	for _, id := range []*int64{&f.customer, &f.merchant} {
		account, err := l.OpenAccount(t.Context(), "test", 1_000_000)
		if err != nil {
			t.Fatal(err)
		}
		*id = account.ID
	}
	f.want(nil)
	return f
}

func connect(t *testing.T, server bankpb.BankServer) *bank.Client {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	bankpb.RegisterBankServer(g, server)
	go g.Serve(listener)
	t.Cleanup(g.Stop)
	client, err := bank.NewClient(listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func (f *fixture) exec(sql string, args ...any) {
	f.t.Helper()
	if _, err := f.pool.Exec(f.t.Context(), sql, args...); err != nil {
		f.t.Fatal(err)
	}
}

var keys struct {
	sync.Mutex
	last int
}

func newKey() string {
	keys.Lock()
	defer keys.Unlock()
	keys.last++
	return fmt.Sprint("key-", keys.last)
}

func (f *fixture) pending(amount int64) int64 {
	f.t.Helper()
	p, _, err := f.payments.Create(f.t.Context(), newKey(),
		payments.Request{CustomerID: f.customer, MerchantID: f.merchant, Amount: amount})
	if err != nil {
		f.t.Error(err)
	}
	return p.ID
}

// askBank does what the worker does for a payment or refund.
func (f *fixture) askBank(reference string, id, amount int64,
	settle, release func(context.Context, int64, string) error) (approved bool) {
	f.t.Helper()
	result, err := f.bank.Transfer(f.t.Context(), reference, amount)
	if err != nil {
		f.t.Error(err)
		return false
	}
	finish := release
	if result.Approved {
		finish = settle
	}
	if err := finish(f.t.Context(), id, result.TransferID); err != nil {
		f.t.Error(err)
	}
	return result.Approved
}

func (f *fixture) pay(amount int64) (id int64, approved bool) {
	f.t.Helper()
	id = f.pending(amount)
	return id, f.askBank(fmt.Sprint("payment-", id), id, amount, f.payments.Settle, f.payments.Release)
}

func (f *fixture) paid(amount int64) int64 {
	f.t.Helper()
	for {
		if id, approved := f.pay(amount); approved || f.t.Failed() {
			return id
		}
	}
}

func (f *fixture) refund(paymentID, amount int64) int64 {
	f.t.Helper()
	r, _, err := f.payments.CreateRefund(f.t.Context(), newKey(), payments.RefundRequest{PaymentID: paymentID, Amount: amount})
	if err != nil {
		f.t.Error(err)
	}
	f.askBank(fmt.Sprint("refund-", r.ID), r.ID, amount, f.payments.SettleRefund, f.payments.ReleaseRefund)
	return r.ID
}

// want runs a check and compares what is open, as reference to kind.
func (f *fixture) want(want map[string]string) reconcile.Report {
	f.t.Helper()
	report, err := f.service.Run(f.t.Context())
	if err != nil {
		f.t.Fatal(err)
	}
	got := map[string]string{}
	for _, m := range report.Open {
		got[m.Reference] = m.Kind
	}
	if !maps.Equal(got, want) || len(report.Open) != len(want) {
		f.t.Fatalf("found %v, want %v", report.Open, want)
	}
	return report
}

// The week 5 goal: find every mismatch planted on purpose, and nothing else.
func TestFindsPlantedMismatches(t *testing.T) {
	f := setup(t)
	for range 20 {
		f.pay(100) // about a third of them are declined
	}
	refunded := f.paid(500)
	for range 5 {
		f.refund(refunded, 50)
	}
	f.pending(5_000_000) // fails: not enough money, so the bank never hears of it
	f.pending(10)        // the bank has not been asked yet
	f.want(nil)

	ref := func(id int64) string { return fmt.Sprint("payment-", id) }
	hidden, flipped, wrongAmount, stuck, changed := f.paid(1), f.paid(2), f.paid(3), f.pending(4), f.pending(5)
	refund := f.refund(f.paid(100), 100)
	const (
		hide   = `UPDATE bank.transfers SET created_at = created_at - interval '10 years' WHERE reference = $1`
		unhide = `UPDATE bank.transfers SET created_at = created_at + interval '10 years' WHERE reference = $1`
		flip   = `UPDATE bank.transfers SET approved = NOT approved WHERE reference = $1`
	)
	planted := []struct {
		kind, reference  string
		plant, repair    string
		plantArg, repArg any
	}{
		{"unknown_to_us", "payment-999999999", `INSERT INTO bank.transfers (reference, amount, approved) VALUES ($1, 700, TRUE)`,
			`DELETE FROM bank.transfers WHERE reference = $1`, "payment-999999999", "payment-999999999"},
		{"unknown_to_bank", ref(hidden), hide, unhide, ref(hidden), ref(hidden)},
		{"result_differs", ref(flipped), flip, flip, ref(flipped), ref(flipped)},
		{"result_differs", fmt.Sprint("refund-", refund), flip, flip, fmt.Sprint("refund-", refund), fmt.Sprint("refund-", refund)},
		{"amount_differs", ref(wrongAmount), `UPDATE bank.transfers SET amount = amount + 1 WHERE reference = $1`,
			`UPDATE bank.transfers SET amount = amount - 1 WHERE reference = $1`, ref(wrongAmount), ref(wrongAmount)},
		{"still_pending", ref(stuck),
			`INSERT INTO bank.transfers (reference, amount, approved, created_at) VALUES ($1, 4, TRUE, now() - interval '6 minutes')`,
			`DELETE FROM bank.transfers WHERE reference = $1`, ref(stuck), ref(stuck)},
		{"wrong_balance", fmt.Sprint("account-", f.customer), `UPDATE accounts SET balance = balance + 1 WHERE id = $1`,
			`UPDATE accounts SET balance = balance - 1 WHERE id = $1`, f.customer, f.customer},
		{"wrong_held_total", "payments_held", `UPDATE payments SET amount = amount + 1 WHERE id = $1`,
			`UPDATE payments SET amount = amount - 1 WHERE id = $1`, changed, changed},
		{"wrong_refund_total", ref(refunded), `UPDATE payments SET refunded_amount = refunded_amount + 1 WHERE id = $1`,
			`UPDATE payments SET refunded_amount = refunded_amount - 1 WHERE id = $1`, refunded, refunded},
	}
	want := map[string]string{}
	for _, p := range planted {
		f.exec(p.plant, p.plantArg)
		want[p.reference] = p.kind
	}
	first := f.want(want)
	again := f.want(want) // reported once, however often it is found
	for i, m := range again.Open {
		if m != first.Open[i] {
			t.Errorf("second run changed %v to %v", first.Open[i], m)
		}
	}

	for _, p := range planted {
		f.exec(p.repair, p.repArg)
	}
	if report := f.want(nil); report.Resolved != int64(len(planted)) {
		t.Errorf("%d mismatches were resolved, want %d", report.Resolved, len(planted))
	}
}

// Payments that are being processed must not look like mismatches.
func TestNoFalseAlarmsWhilePaymentsAreMoving(t *testing.T) {
	f := setup(t)
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for ctx.Err() == nil && !t.Failed() {
				if id, approved := f.pay(10); approved {
					f.refund(id, 4)
				}
			}
		})
	}
	runs := 0
	for ctx.Err() == nil {
		f.want(nil)
		runs++
	}
	wg.Wait()
	report := f.want(nil)
	t.Logf("%d runs without a false alarm, the last one over %d transfers", runs, report.TransfersChecked)
}

// A payment can finish long after it was created. The statement must go back far
// enough to check it, and must keep doing so while the mismatch is open.
func TestOldPaymentsAreChecked(t *testing.T) {
	f := setup(t)
	missing, wrong := f.paid(100), f.paid(200)
	f.exec(`UPDATE payments SET created_at = now() - interval '30 days' WHERE id IN ($1, $2)`, missing, wrong)
	f.exec(`UPDATE bank.transfers SET created_at = now() - interval '29 days', amount = 201 WHERE reference = 'payment-' || $1::bigint`, wrong)
	f.exec(`UPDATE bank.transfers SET created_at = now() - interval '10 years' WHERE reference = 'payment-' || $1::bigint`, missing)
	want := map[string]string{
		fmt.Sprint("payment-", missing): "unknown_to_bank",
		fmt.Sprint("payment-", wrong):   "amount_differs",
	}
	f.want(want)

	f.exec(`UPDATE payments SET finished_at = now() - interval '28 days' WHERE id IN ($1, $2)`, missing, wrong)
	f.want(want)

	f.exec(`UPDATE bank.transfers SET created_at = now() - interval '29 days', amount = 200 WHERE reference = 'payment-' || $1::bigint`, wrong)
	f.exec(`UPDATE bank.transfers SET created_at = now() - interval '29 days' WHERE reference = 'payment-' || $1::bigint`, missing)
	f.want(nil)
}

// The bank has decided, but the worker has not saved it yet. That is normal.
func TestFreshDecisionIsNotAMismatch(t *testing.T) {
	f := setup(t)
	id := f.pending(100)
	f.exec(`INSERT INTO bank.transfers (reference, amount, approved) VALUES ('payment-' || $1::bigint, 100, TRUE)`, id)
	f.want(nil)
	if err := f.payments.Settle(t.Context(), id, "bank-1"); err != nil {
		t.Fatal(err)
	}
	f.want(nil)
}

// scripted is a bank that sends the given lines, then runs a function and returns
// an error, if there are any.
type scripted struct {
	bankpb.UnimplementedBankServer
	lines []*bankpb.StatementLine
	then  func()
	err   error
}

func (s scripted) ListTransfers(_ *bankpb.ListTransfersRequest, stream grpc.ServerStreamingServer[bankpb.StatementLine]) error {
	for _, line := range s.lines {
		if err := stream.Send(line); err != nil {
			return err
		}
	}
	if s.then != nil {
		s.then()
	}
	return s.err
}

func line(reference string, amount int64) *bankpb.StatementLine {
	return &bankpb.StatementLine{Reference: reference, Amount: amount,
		Status: bankpb.TransferResponse_STATUS_APPROVED, CreatedAt: timestamppb.Now()}
}

// statement returns every transfer the fake bank has.
func (f *fixture) statement() (lines []*bankpb.StatementLine) {
	f.t.Helper()
	next, err := f.bank.Statement(f.t.Context(), time.Time{})
	if err != nil {
		f.t.Fatal(err)
	}
	for {
		l, err := next()
		if err == io.EOF {
			return lines
		}
		if err != nil {
			f.t.Fatal(err)
		}
		copied := line(l.Reference, l.Amount)
		if !l.Approved {
			copied.Status = bankpb.TransferResponse_STATUS_DECLINED
		}
		lines = append(lines, copied)
	}
}

// A payment can finish after the bank sent its statement but before we read our
// side. It is missing from the statement, and that is fine.
func TestPaymentFinishedDuringTheRun(t *testing.T) {
	f := setup(t)
	good := f.service
	f.service = reconcile.New(f.pool, connect(t, scripted{lines: f.statement(), then: func() { f.paid(100) }}),
		slog.New(slog.DiscardHandler))
	f.want(nil)
	f.service = good
	f.want(nil)
}

// If the bank stops halfway, the missing half must not be reported as missing.
func TestIncompleteStatementIsNotUsed(t *testing.T) {
	f := setup(t)
	id := f.paid(100)
	f.paid(200)
	count := func() (runs, open int) {
		if err := f.pool.QueryRow(t.Context(), `
			SELECT (SELECT count(*) FROM reconciliation_runs), (SELECT count(*) FROM mismatches WHERE resolved_at IS NULL)`).
			Scan(&runs, &open); err != nil {
			t.Fatal(err)
		}
		return runs, open
	}
	before, _ := count()
	unknown := line("payment-1", 1)
	unknown.Status = bankpb.TransferResponse_STATUS_UNSPECIFIED
	for name, b := range map[string]scripted{
		"cut off":        {lines: []*bankpb.StatementLine{line(fmt.Sprint("payment-", id), 100)}, err: status.Error(codes.Unavailable, "busy")},
		"unknown status": {lines: []*bankpb.StatementLine{unknown}},
	} {
		service := reconcile.New(f.pool, connect(t, b), slog.New(slog.DiscardHandler))
		if _, err := service.Run(t.Context()); err == nil {
			t.Errorf("%s: the run did not fail", name)
		}
		if runs, open := count(); runs != before || open != 0 {
			t.Errorf("%s: saved %d runs and %d mismatches, want none", name, runs-before, open)
		}
	}
	f.want(nil)
}

func TestBankSentTwice(t *testing.T) {
	f := setup(t)
	id := f.paid(100)
	reference := fmt.Sprint("payment-", id)
	good := f.service
	f.service = reconcile.New(f.pool, connect(t, scripted{lines: append(f.statement(), line(reference, 100))}), slog.New(slog.DiscardHandler))
	f.want(map[string]string{reference: "sent_twice"})
	f.service = good
	f.want(nil)
}

// Every worker calls RunDaily, but the check must run once a day.
func TestDailyRunHappensOnce(t *testing.T) {
	f := setup(t)
	f.exec(`UPDATE reconciliation_runs SET started_at = started_at - interval '25 hours'`)
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() { f.service.RunDaily(ctx) })
	}
	wg.Wait()
	var runs int
	if err := f.pool.QueryRow(t.Context(),
		`SELECT count(*) FROM reconciliation_runs WHERE started_at > now() - interval '1 hour'`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if runs != 1 {
		t.Errorf("5 workers did %d runs, want 1", runs)
	}
}
