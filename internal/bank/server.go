// Package bank has a fake bank server and the client that talks to it.
package bank

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/vishvam7738/payment-engine/internal/bank/bankpb"
)

// Chaos sets how badly the bank behaves. Rates go from 0 (never) to 1 (always).
type Chaos struct {
	MaxDelay      time.Duration // each call waits a random time up to this
	RefuseRate    float64       // fails before doing anything
	LostReplyRate float64       // does the work, but the caller never hears back
	DeclineRate   float64       // says no to the transfer
}

// Server is the fake bank.
type Server struct {
	bankpb.UnimplementedBankServer
	pool  *pgxpool.Pool
	chaos Chaos
}

func NewServer(pool *pgxpool.Pool, chaos Chaos) *Server {
	return &Server{pool: pool, chaos: chaos}
}

func (s *Server) Transfer(ctx context.Context, req *bankpb.TransferRequest) (*bankpb.TransferResponse, error) {
	if req.GetReference() == "" || req.GetAmount() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "reference and a positive amount are required")
	}
	if s.chaos.MaxDelay > 0 {
		time.Sleep(rand.N(s.chaos.MaxDelay))
	}
	if chance(s.chaos.RefuseRate) {
		return nil, status.Error(codes.Unavailable, "bank is busy")
	}

	// Like a real bank, finish the transfer even if the caller has hung up.
	response, err := s.save(context.WithoutCancel(ctx), req)
	if err != nil {
		return nil, err
	}
	if chance(s.chaos.LostReplyRate) {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	return response, nil
}

// save records the transfer, or returns the first result for a known reference.
func (s *Server) save(ctx context.Context, req *bankpb.TransferRequest) (*bankpb.TransferResponse, error) {
	var id, amount int64
	var approved bool
	err := s.pool.QueryRow(ctx, `
		INSERT INTO bank.transfers (reference, amount, approved) VALUES ($1, $2, $3)
		ON CONFLICT (reference) DO NOTHING
		RETURNING id, amount, approved`,
		req.GetReference(), req.GetAmount(), !chance(s.chaos.DeclineRate)).Scan(&id, &amount, &approved)
	if errors.Is(err, pgx.ErrNoRows) {
		err = s.pool.QueryRow(ctx,
			`SELECT id, amount, approved FROM bank.transfers WHERE reference = $1`,
			req.GetReference()).Scan(&id, &amount, &approved)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "save transfer: %v", err)
	}
	if amount != req.GetAmount() {
		return nil, status.Error(codes.AlreadyExists, "reference was used for a different amount")
	}

	response := &bankpb.TransferResponse{
		TransferId: fmt.Sprintf("bank-%d", id),
		Status:     bankpb.TransferResponse_STATUS_DECLINED,
	}
	if approved {
		response.Status = bankpb.TransferResponse_STATUS_APPROVED
	}
	return response, nil
}

func chance(rate float64) bool { return rand.Float64() < rate }
