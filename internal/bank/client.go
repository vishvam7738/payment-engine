package bank

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/vishvam7738/payment-engine/internal/bank/bankpb"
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

	switch response.GetStatus() {
	case bankpb.TransferResponse_STATUS_APPROVED:
		return Result{TransferID: response.GetTransferId(), Approved: true}, nil
	case bankpb.TransferResponse_STATUS_DECLINED:
		return Result{TransferID: response.GetTransferId()}, nil
	default:
		return Result{}, fmt.Errorf("bank sent an unknown status: %v", response.GetStatus())
	}
}
