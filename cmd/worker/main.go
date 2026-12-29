// Command worker finishes payments and refunds, sends webhooks and checks the
// books once a day. Run as many as you like.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/vishvam7738/payment-engine/internal/process"
)

const defaultMetricsAddr = "127.0.0.1:8088"

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("app", "worker")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg := process.ConfigFromEnv()
	if cfg.MetricsAddr == "" {
		cfg.MetricsAddr = defaultMetricsAddr
	}
	if err := process.RunWorker(ctx, cfg, log); err != nil {
		log.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}
