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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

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

	return &bankpb.TransferResponse{TransferId: transferID(id), Status: answer(approved)}, nil
}

func (s *Server) ListTransfers(req *bankpb.ListTransfersRequest, stream grpc.ServerStreamingServer[bankpb.StatementLine]) error {
	rows, err := s.pool.Query(stream.Context(), `
		SELECT id, reference, amount, approved, created_at FROM bank.transfers
		WHERE created_at >= $1 ORDER BY id`, req.GetSince().AsTime())
	if err != nil {
		return status.Errorf(codes.Internal, "read transfers: %v", err)
	}
	defer rows.Close()
	cutOff := chance(s.chaos.RefuseRate) // stop after the first line
	for rows.Next() {
		var id, amount int64
		var reference string
		var approved bool
		var createdAt time.Time
		if err := rows.Scan(&id, &reference, &amount, &approved, &createdAt); err != nil {
			return status.Errorf(codes.Internal, "read transfers: %v", err)
		}
		if err := stream.Send(&bankpb.StatementLine{
			TransferId: transferID(id), Reference: reference, Amount: amount,
			Status: answer(approved), CreatedAt: timestamppb.New(createdAt),
		}); err != nil {
			return err
		}
		if cutOff {
			return status.Error(codes.Unavailable, "bank is busy")
		}
	}
	if err := rows.Err(); err != nil {
		return status.Errorf(codes.Internal, "read transfers: %v", err)
	}
	return nil
}

func transferID(id int64) string { return fmt.Sprintf("bank-%d", id) }

func answer(approved bool) bankpb.TransferResponse_Status {
	if approved {
		return bankpb.TransferResponse_STATUS_APPROVED
	}
	return bankpb.TransferResponse_STATUS_DECLINED
}

func chance(rate float64) bool { return rand.Float64() < rate }
