// Package metrics measures the engine for Prometheus.
//
// Counters live in memory and can miss a few events in a crash. They are for
// charts. The ledger, not these, says how much money moved.
package metrics

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const scrapeTimeout = 3 * time.Second

var (
	// HTTPSeconds is how long the API took to answer.
	HTTPSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "engine_http_request_seconds",
		Help:    "Time to answer an API request.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
	}, []string{"route", "code"})

	// BankSeconds is how long one call to the bank took. Its result is approved,
	// declined, or error when we got no answer.
	BankSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "engine_bank_request_seconds",
		Help:    "Time for one call to the bank.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2, 5},
	}, []string{"result"})

	// WebhookAttempts counts tries to send a message: delivered or failed.
	WebhookAttempts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "engine_webhook_attempts_total",
		Help: "Attempts to send a webhook message.",
	}, []string{"result"})

	finishSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "engine_finish_seconds",
		Help:    "Time from creating a payment or refund to its final result.",
		Buckets: []float64{.01, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300, 1800},
	}, []string{"kind", "status", "reason"})
)

// Finished records the final result of a payment or refund.
func Finished(kind, status string, reason *string, took time.Duration) {
	why := ""
	if reason != nil {
		why = *reason
	}
	finishSeconds.WithLabelValues(kind, status, why).Observe(took.Seconds())
}

// Serve answers GET /metrics until ctx ends. The database numbers are read each
// time Prometheus asks.
func Serve(ctx context.Context, addr string, pool *pgxpool.Pool, log *slog.Logger) error {
	registry := prometheus.NewRegistry()
	registry.MustRegister(&database{pool, log})
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(
		prometheus.Gatherers{prometheus.DefaultGatherer, registry}, promhttp.HandlerOpts{}))

	server := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: scrapeTimeout}
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	if err := server.ListenAndServe(); ctx.Err() == nil {
		return err
	}
	return nil
}

var (
	pending = prometheus.NewDesc("engine_pending",
		"Payments and refunds waiting for the bank.", []string{"kind"}, nil)
	oldestPending = prometheus.NewDesc("engine_oldest_pending_seconds",
		"Age of the oldest pending payment or refund.", []string{"kind"}, nil)
	webhooksWaiting = prometheus.NewDesc("engine_webhooks_waiting",
		"Messages that merchants have not received yet.", nil, nil)
	mismatchesOpen = prometheus.NewDesc("engine_mismatches_open",
		"Problems found by reconciliation that are not fixed.", nil, nil)
	reconciledAt = prometheus.NewDesc("engine_last_reconciliation_timestamp_seconds",
		"When the last complete reconciliation started.", nil, nil)
)

// database reads numbers that must be right even after a restart. Every worker
// reports the same values, so a query must use max, not sum.
type database struct {
	pool *pgxpool.Pool
	log  *slog.Logger
}

func (d *database) Describe(ch chan<- *prometheus.Desc) {
	for _, desc := range []*prometheus.Desc{pending, oldestPending, webhooksWaiting, mismatchesOpen, reconciledAt} {
		ch <- desc
	}
}

func (d *database) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), scrapeTimeout)
	defer cancel()
	var payments, paymentAge, refunds, refundAge, webhooks, mismatches, reconciled float64
	if err := d.pool.QueryRow(ctx, `
		SELECT p.count, p.age, r.count, r.age,
			(SELECT count(*) FROM webhook_events WHERE next_attempt_at IS NOT NULL),
			(SELECT count(*) FROM mismatches WHERE resolved_at IS NULL),
			(SELECT coalesce(extract(epoch FROM max(started_at)), 0) FROM reconciliation_runs)
		FROM
			(SELECT count(*), coalesce(extract(epoch FROM now() - min(created_at)), 0) AS age
				FROM payments WHERE status = 'pending') p,
			(SELECT count(*), coalesce(extract(epoch FROM now() - min(created_at)), 0) AS age
				FROM refunds WHERE status = 'pending') r`).
		Scan(&payments, &paymentAge, &refunds, &refundAge, &webhooks, &mismatches, &reconciled); err != nil {
		// Leave the numbers out, so a chart shows a gap instead of a wrong zero.
		d.log.Error("read metrics", "error", err)
		return
	}
	gauge := func(desc *prometheus.Desc, value float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, value, labels...)
	}
	gauge(pending, payments, "payment")
	gauge(pending, refunds, "refund")
	gauge(oldestPending, paymentAge, "payment")
	gauge(oldestPending, refundAge, "refund")
	gauge(webhooksWaiting, webhooks)
	gauge(mismatchesOpen, mismatches)
	gauge(reconciledAt, reconciled)
}
