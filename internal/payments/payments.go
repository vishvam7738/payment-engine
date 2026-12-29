// Package payments charges customers exactly once per idempotency key.
package payments

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vishvam7738/payment-engine/internal/ledger"
)

type Status string

const (
	StatusPending   Status = "pending"
	StatusSucceeded Status = "succeeded"
	StatusFailed    Status = "failed"
)

const ReasonInsufficientFunds = "insufficient_funds"

var (
	ErrNotFound = errors.New("payment not found")
	// ErrKeyReused means the key was already used for a different payment.
	ErrKeyReused = errors.New("idempotency key was already used for a different payment")
)

// Request is what the caller asks for. Two requests with the same key must be
// equal, so every field here is compared on a retry.
type Request struct {
	CustomerID  int64  `json:"customer_id"`
	MerchantID  int64  `json:"merchant_id"`
	Amount      int64  `json:"amount"` // paise
	Description string `json:"description"`
}

type Payment struct {
	ID int64 `json:"id"`
	Request
	Status        Status    `json:"status"`
	FailureReason *string   `json:"failure_reason,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

type Service struct {
	pool   *pgxpool.Pool
	ledger *ledger.Ledger
}

func New(pool *pgxpool.Pool, l *ledger.Ledger) *Service {
	return &Service{pool: pool, ledger: l}
}

const columns = `id, customer_id, merchant_id, amount, description, status, failure_reason, created_at`

func scan(row pgx.Row) (Payment, error) {
	var p Payment
	err := row.Scan(&p.ID, &p.CustomerID, &p.MerchantID, &p.Amount, &p.Description,
		&p.Status, &p.FailureReason, &p.CreatedAt)
	return p, err
}

// Create charges the customer and pays the merchant.
//
// Calling it again with the same key and request returns the first result with
// replayed set to true, and moves no money. A payment that fails for lack of
// funds is a saved result too, not an error.
//
// The payment row and the movement of money are saved in one database
// transaction. A crash leaves both or neither, so retrying is always safe.
func (s *Service) Create(ctx context.Context, key string, req Request) (p Payment, replayed bool, err error) {
	if req.Amount <= 0 || req.Amount > ledger.MaxAmount {
		return Payment{}, false, ledger.ErrInvalidAmount
	}
	if req.CustomerID == req.MerchantID {
		return Payment{}, false, ledger.ErrSameAccount
	}

	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := checkAccounts(ctx, tx, req); err != nil {
			return err
		}

		// Claim the key. If another request holds it, this waits for that
		// request to finish. It inserts nothing if the other one committed.
		p, err = scan(tx.QueryRow(ctx, `
			INSERT INTO payments (idempotency_key, customer_id, merchant_id, amount, description, status)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (idempotency_key) DO NOTHING
			RETURNING `+columns,
			key, req.CustomerID, req.MerchantID, req.Amount, req.Description, StatusPending))
		if errors.Is(err, pgx.ErrNoRows) {
			replayed = true
			p, err = findByKey(ctx, tx, key, req)
			return err
		}
		if err != nil {
			return fmt.Errorf("insert payment: %w", err)
		}

		p, err = s.charge(ctx, tx, p)
		return err
	})
	if err != nil {
		return Payment{}, false, fmt.Errorf("create payment: %w", err)
	}
	return p, replayed, nil
}

// Get returns one payment.
func (s *Service) Get(ctx context.Context, id int64) (Payment, error) {
	p, err := scan(s.pool.QueryRow(ctx, `SELECT `+columns+` FROM payments WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, ErrNotFound
	}
	if err != nil {
		return Payment{}, fmt.Errorf("read payment: %w", err)
	}
	return p, nil
}

// checkAccounts makes sure both accounts exist and neither is internal.
// Otherwise a caller could pay from the clearing account, which has no limit.
func checkAccounts(ctx context.Context, tx pgx.Tx, req Request) error {
	var found int
	if err := tx.QueryRow(ctx,
		`SELECT count(*) FROM accounts WHERE id IN ($1, $2) AND NOT allow_negative`,
		req.CustomerID, req.MerchantID).Scan(&found); err != nil {
		return fmt.Errorf("check accounts: %w", err)
	}
	if found != 2 {
		return ledger.ErrAccountNotFound
	}
	return nil
}

func findByKey(ctx context.Context, tx pgx.Tx, key string, req Request) (Payment, error) {
	p, err := scan(tx.QueryRow(ctx, `SELECT `+columns+` FROM payments WHERE idempotency_key = $1`, key))
	if err != nil {
		return Payment{}, fmt.Errorf("read payment by key: %w", err)
	}
	if p.Request != req {
		return Payment{}, ErrKeyReused
	}
	return p, nil
}

// charge moves the money for a new payment and saves the result.
func (s *Service) charge(ctx context.Context, tx pgx.Tx, p Payment) (Payment, error) {
	status, reason := StatusSucceeded, (*string)(nil)
	var transactionID *int64

	id, err := s.ledger.TransferTx(ctx, tx, p.CustomerID, p.MerchantID, p.Amount,
		fmt.Sprintf("payment %d", p.ID))
	switch {
	case err == nil:
		transactionID = &id
	case errors.Is(err, ledger.ErrInsufficientFunds):
		status, reason = StatusFailed, new(string)
		*reason = ReasonInsufficientFunds
	default:
		return Payment{}, err
	}

	p, err = scan(tx.QueryRow(ctx, `
		UPDATE payments SET status = $2, failure_reason = $3, ledger_transaction_id = $4
		WHERE id = $1
		RETURNING `+columns, p.ID, status, reason, transactionID))
	if err != nil {
		return Payment{}, fmt.Errorf("save payment result: %w", err)
	}
	return p, nil
}
