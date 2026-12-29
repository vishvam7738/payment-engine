package metrics_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/vishvam7738/payment-engine/internal/dbtest"
	"github.com/vishvam7738/payment-engine/internal/metrics"
)

func TestServe(t *testing.T) {
	pool := dbtest.Pool(t, "metrics")
	if _, err := pool.Exec(t.Context(), `
		WITH a AS (INSERT INTO accounts (name) VALUES ('a'), ('b') RETURNING id),
			run AS (INSERT INTO reconciliation_runs (started_at) VALUES ('2026-01-01T00:00:00Z') RETURNING id),
			m AS (INSERT INTO mismatches (kind, reference, detail, last_run_id, resolved_at)
				SELECT 'k', r, '', run.id, done FROM run, (VALUES ('open', NULL), ('closed', now())) v(r, done))
		INSERT INTO payments (idempotency_key, customer_id, merchant_id, amount, description, status, created_at)
		SELECT 'k', min(id), max(id), 1, '', 'pending', now() - interval '1 hour' FROM a`); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()

	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- metrics.Serve(ctx, addr, pool, slog.New(slog.DiscardHandler)) }()
	reason := "bank_declined"
	metrics.Finished("payment", "failed", &reason, 2*time.Second)

	var body string
	for range 100 {
		if res, err := http.Get("http://" + addr + "/metrics"); err == nil {
			data, _ := io.ReadAll(res.Body)
			res.Body.Close()
			body = string(data)
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, want := range []string{
		`engine_pending{kind="payment"} 1`,
		`engine_pending{kind="refund"} 0`,
		`engine_oldest_pending_seconds{kind="payment"} 360`,
		"engine_mismatches_open 1",
		"engine_last_reconciliation_timestamp_seconds 1.7672256e+09",
		"engine_webhooks_waiting 0",
		`engine_finish_seconds_sum{kind="payment",reason="bank_declined",status="failed"} 2`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics do not contain %s", want)
		}
	}
	stop()
	if err := <-done; err != nil {
		t.Errorf("after stopping: %v", err)
	}
}
