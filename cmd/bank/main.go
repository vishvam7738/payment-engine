// Command bank runs the fake bank, which is slow and unreliable on purpose.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/vishvam7738/payment-engine/internal/bank"
	"github.com/vishvam7738/payment-engine/internal/bank/bankpb"
	"github.com/vishvam7738/payment-engine/internal/db"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:50061", "address to listen on")
	var chaos bank.Chaos
	flag.DurationVar(&chaos.MaxDelay, "max-delay", 800*time.Millisecond, "longest random delay per call")
	flag.Float64Var(&chaos.RefuseRate, "refuse", 0.15, "share of calls that fail before doing anything")
	flag.Float64Var(&chaos.LostReplyRate, "lost-reply", 0.15, "share of calls that work but never answer")
	flag.Float64Var(&chaos.DeclineRate, "decline", 0.1, "share of transfers the bank says no to")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("app", "bank")
	if err := run(log, *addr, chaos); err != nil {
		log.Error("bank stopped", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger, addr string, chaos bank.Chaos) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.Connect(ctx, db.URL())
	if err != nil {
		return err
	}
	defer pool.Close()
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	server := grpc.NewServer()
	bankpb.RegisterBankServer(server, bank.NewServer(pool, chaos))
	go func() {
		<-ctx.Done()
		server.GracefulStop()
	}()
	log.Info("bank listening", "addr", addr, "chaos", chaos)
	return server.Serve(listener)
}
