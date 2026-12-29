// Command worker finishes payments and refunds, and sends webhooks. Run as many
// as you like.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/vishvam7738/payment-engine/internal/process"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("app", "worker")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := process.RunWorker(ctx, process.ConfigFromEnv(), log); err != nil {
		log.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}
