// Command api serves the payment API over HTTP.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/vishvam7738/payment-engine/internal/api"
	"github.com/vishvam7738/payment-engine/internal/db"
	"github.com/vishvam7738/payment-engine/internal/env"
	"github.com/vishvam7738/payment-engine/internal/ledger"
	"github.com/vishvam7738/payment-engine/internal/payments"
	"github.com/vishvam7738/payment-engine/internal/process"
	"github.com/vishvam7738/payment-engine/internal/webhooks"
)

// Only reachable from this machine: there is no login yet.
const defaultAddr = "127.0.0.1:8085"

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("app", "api")
	if err := run(log); err != nil {
		log.Error("api stopped", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.Connect(ctx, db.URL())
	if err != nil {
		return err
	}
	defer pool.Close()

	cfg := process.ConfigFromEnv()
	temporalClient, err := process.NewTemporalClient(cfg, log)
	if err != nil {
		return err
	}
	defer temporalClient.Close()

	l := ledger.New(pool)
	service := payments.New(pool, l, process.Starter{Client: temporalClient, Queue: cfg.Queue}, log)
	addr := env.Or("ADDR", defaultAddr)
	server := &http.Server{
		Addr:              addr,
		Handler:           api.New(l, service, webhooks.New(pool, log), log),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       time.Minute,
	}

	failed := make(chan error, 1)
	go func() { failed <- server.ListenAndServe() }()
	log.Info("api listening", "addr", addr)

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}

	// Let payments that are already running finish.
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		return err
	}
	if err := <-failed; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
