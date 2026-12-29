package bank

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/vishvam7738/payment-engine/internal/bank/bankpb"
	"github.com/vishvam7738/payment-engine/internal/metrics"
)

// ErrRejected means the request itself is wrong, so sending it again is useless.
var ErrRejected = errors.New("bank rejected the request")

// Result is the bank's final answer.
type Result struct {
	TransferID string
	Approved   bool
}

type Client struct {
	conn    *grpc.ClientConn
	timeout time.Duration
}

// NewClient connects when first used, so the bank may be down at this point.
func NewClient(addr string, timeout time.Duration) (*Client, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("bank client: %w", err)
	}
	return &Client{conn: conn, timeout: timeout}, nil
}

func (c *Client) Close() error { return c.conn.Close() }

// Transfer asks the bank to move money.
//
// Any error other than ErrRejected means the result is unknown. The caller must
// ask again with the same reference, and must not treat the payment as failed.
func (c *Client) Transfer(ctx context.Context, reference string, amount int64) (Result, error) {
	start := time.Now()
	result, err := c.transfer(ctx, reference, amount)
	label := "declined"
	if err != nil {
		label = "error"
	} else if result.Approved {
		label = "approved"
	}
	metrics.BankSeconds.WithLabelValues(label).Observe(time.Since(start).Seconds())
	return result, err
}

func (c *Client) transfer(ctx context.Context, reference string, amount int64) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	response, err := bankpb.NewBankClient(c.conn).Transfer(ctx,
		&bankpb.TransferRequest{Reference: reference, Amount: amount})
	switch status.Code(err) {
	case codes.OK:
	case codes.InvalidArgument, codes.AlreadyExists:
		return Result{}, fmt.Errorf("%w: %w", ErrRejected, err)
	default:
		return Result{}, fmt.Errorf("bank transfer: %w", err)
	}

	approved, err := isApproved(response.GetStatus())
	if err != nil {
		return Result{}, err
	}
	return Result{TransferID: response.GetTransferId(), Approved: approved}, nil
}

// Line is one transfer on the bank statement.
type Line struct {
	Reference string
	Amount    int64
	Approved  bool
	CreatedAt time.Time
}

// Statement returns a function that gives the next transfer the bank made since a
// time, and io.EOF after the last one.
//
// Any other error means the statement is incomplete and must not be used:
// transfers would look missing when they are not. Cancel ctx to stop early.
func (c *Client) Statement(ctx context.Context, since time.Time) (next func() (Line, error), err error) {
	stream, err := bankpb.NewBankClient(c.conn).ListTransfers(ctx,
		&bankpb.ListTransfersRequest{Since: timestamppb.New(since)})
	if err != nil {
		return nil, fmt.Errorf("bank statement: %w", err)
	}
	return func() (Line, error) {
		line, err := stream.Recv()
		if err == io.EOF {
			return Line{}, io.EOF
		}
		if err != nil {
			return Line{}, fmt.Errorf("bank statement: %w", err)
		}
		approved, err := isApproved(line.GetStatus())
		if err != nil {
			return Line{}, err
		}
		return Line{line.GetReference(), line.GetAmount(), approved, line.GetCreatedAt().AsTime()}, nil
	}, nil
}

func isApproved(s bankpb.TransferResponse_Status) (bool, error) {
	switch s {
	case bankpb.TransferResponse_STATUS_APPROVED:
		return true, nil
	case bankpb.TransferResponse_STATUS_DECLINED:
		return false, nil
	default:
		return false, fmt.Errorf("bank sent an unknown status: %v", s)
	}
}
