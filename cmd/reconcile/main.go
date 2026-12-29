// Command reconcile compares our books with the bank's now, instead of waiting
// for the daily run. It exits with status 1 if anything does not match.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"time"

	"github.com/vishvam7738/payment-engine/internal/bank"
	"github.com/vishvam7738/payment-engine/internal/db"
	"github.com/vishvam7738/payment-engine/internal/process"
	"github.com/vishvam7738/payment-engine/internal/reconcile"
)

const (
	attempts  = 5 // the bank is unreliable, and an incomplete statement is useless
	callLimit = 2 * time.Second
)

func main() {
	report, err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	fmt.Printf("Compared %d bank transfers. Mismatches: %d. Resolved since the last run: %d.\n",
		report.TransfersChecked, len(report.Open), report.Resolved)
	for _, m := range report.Open {
		fmt.Printf("  %-18s %-16s %s\n", m.Kind, m.Reference, m.Detail)
	}
	if len(report.Open) > 0 {
		os.Exit(1)
	}
}

func run() (report reconcile.Report, err error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	cfg := process.ConfigFromEnv()
	pool, err := db.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return report, err
	}
	defer pool.Close()
	bankClient, err := bank.NewClient(cfg.BankAddr, callLimit)
	if err != nil {
		return report, err
	}
	defer bankClient.Close()

	service := reconcile.New(pool, bankClient, slog.New(slog.DiscardHandler))
	for range attempts {
		if report, err = service.Run(ctx); err == nil || ctx.Err() != nil {
			break
		}
		time.Sleep(time.Second)
	}
	return report, err
}
