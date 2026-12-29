package process

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.temporal.io/sdk/client"
	sdklog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"

	"github.com/vishvam7738/payment-engine/internal/bank"
	"github.com/vishvam7738/payment-engine/internal/db"
	"github.com/vishvam7738/payment-engine/internal/env"
	"github.com/vishvam7738/payment-engine/internal/ledger"
	"github.com/vishvam7738/payment-engine/internal/metrics"
	"github.com/vishvam7738/payment-engine/internal/payments"
	"github.com/vishvam7738/payment-engine/internal/reconcile"
	"github.com/vishvam7738/payment-engine/internal/webhooks"
)

const (
	bankTimeout   = 2 * time.Second
	startInterval = 100 * time.Millisecond // how often to look for new payments
	startRetry    = 2 * time.Second        // after a problem, such as Temporal being down
	stopTimeout   = 10 * time.Second
)

// Config says where the other services are.
type Config struct {
	DatabaseURL  string
	TemporalAddr string
	BankAddr     string
	Queue        string // workers with the same one share the work
	MetricsAddr  string // where the worker shows its metrics; empty turns them off
}

// ConfigFromEnv returns the settings for local development, unless environment
// variables change them.
func ConfigFromEnv() Config {
	return Config{
		DatabaseURL:  db.URL(),
		TemporalAddr: env.Or("TEMPORAL_ADDR", "127.0.0.1:7243"),
		BankAddr:     env.Or("BANK_ADDR", "127.0.0.1:50061"),
		Queue:        env.Or("TASK_QUEUE", "payments"),
		MetricsAddr:  env.Or("METRICS_ADDR", ""),
	}
}

// NewTemporalClient connects when first used.
func NewTemporalClient(cfg Config, log *slog.Logger) (client.Client, error) {
	c, err := client.NewLazyClient(client.Options{
		HostPort: cfg.TemporalAddr,
		Logger:   sdklog.NewStructuredLogger(log),
	})
	if err != nil {
		return nil, fmt.Errorf("temporal client: %w", err)
	}
	return c, nil
}

// RunWorker finishes payments and refunds, sends webhooks and checks the books
// once a day, until ctx ends.
func RunWorker(ctx context.Context, cfg Config, log *slog.Logger) error {
	pool, err := db.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	temporalClient, err := NewTemporalClient(cfg, log)
	if err != nil {
		return err
	}
	defer temporalClient.Close()
	bankClient, err := bank.NewClient(cfg.BankAddr, bankTimeout)
	if err != nil {
		return err
	}
	defer bankClient.Close()

	service := payments.New(pool, ledger.New(pool))
	w := worker.New(temporalClient, cfg.Queue, worker.Options{WorkerStopTimeout: stopTimeout})
	w.RegisterWorkflow(PaymentsWorkflow)
	w.RegisterWorkflow(RefundsWorkflow)
	w.RegisterActivity(&Steps{Payments: service, Bank: bankClient})
	if err := w.Start(); err != nil {
		return fmt.Errorf("start worker (did you run `make up`?): %w", err)
	}
	defer w.Stop()
	log.Info("worker started", "queue", cfg.Queue)

	var background sync.WaitGroup
	defer background.Wait()
	background.Go(func() { webhooks.New(pool, log).Run(ctx) })
	background.Go(func() { reconcile.New(pool, bankClient, log).RunDaily(ctx) })
	if cfg.MetricsAddr != "" {
		background.Go(func() {
			// Payments matter more than charts, so carry on without them.
			if err := metrics.Serve(ctx, cfg.MetricsAddr, pool, log); err != nil {
				log.Error("no metrics from this worker", "error", err)
			}
		})
	}

	startWorkflows(ctx, service, Starter{temporalClient, cfg.Queue}, log)
	log.Info("worker stopping")
	return nil
}

// startWorkflows starts the background work of new payments and refunds until ctx
// ends.
func startWorkflows(ctx context.Context, service *payments.Service, starter Starter, log *slog.Logger) {
	for ctx.Err() == nil {
		started, err := service.StartNew(ctx, starter)
		wait := startInterval
		switch {
		case err != nil && ctx.Err() == nil:
			log.Error("payments will be started later", "error", err)
			wait = startRetry
		case started >= payments.GroupSize:
			continue // there may be more
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}
