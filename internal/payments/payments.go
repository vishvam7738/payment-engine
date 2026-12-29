// Package payments charges and refunds customers exactly once per idempotency
// key.
package payments

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vishvam7738/payment-engine/internal/ledger"
	"github.com/vishvam7738/payment-engine/internal/metrics"
	"github.com/vishvam7738/payment-engine/internal/webhooks"
)

// Status is used for payments and refunds.
type Status string

const (
	StatusPending   Status = "pending"   // money is held, waiting for the bank
	StatusSucceeded Status = "succeeded" // the money was paid out
	StatusFailed    Status = "failed"    // the money is back where it came from
)

const (
	ReasonInsufficientFunds = "insufficient_funds"
	ReasonBankDeclined      = "bank_declined"
)

const (
	startTimeout   = 2 * time.Second
	startBatchSize = 100
)

var (
	ErrNotFound = errors.New("payment not found")
	// ErrKeyReused means the key was already used for something else.
	ErrKeyReused = errors.New("idempotency key was already used for a different request")
	// ErrAlreadyFinished means the payment or refund already ended the other way.
	ErrAlreadyFinished = errors.New("already finished with a different result")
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
	Status         Status     `json:"status"`
	FailureReason  *string    `json:"failure_reason,omitempty"`
	RefundedAmount int64      `json:"refunded_amount"` // includes refunds in progress
	BankTransferID *string    `json:"bank_transfer_id,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	FinishedAt     *time.Time `json:"finished_at,omitempty"`
}

// Starter starts the background work that finishes a pending payment or refund.
// Starting the same one twice must be harmless.
type Starter interface {
	StartPayment(ctx context.Context, id int64) error
	StartRefund(ctx context.Context, id int64) error
}

type Service struct {
	pool    *pgxpool.Pool
	ledger  *ledger.Ledger
	starter Starter
	log     *slog.Logger
}

func New(pool *pgxpool.Pool, l *ledger.Ledger, starter Starter, log *slog.Logger) *Service {
	return &Service{pool: pool, ledger: l, starter: starter, log: log}
}

const columns = `id, customer_id, merchant_id, amount, description, status, failure_reason, refunded_amount, bank_transfer_id,
	created_at, finished_at`

func scan(row pgx.Row) (Payment, error) {
	var p Payment
	err := row.Scan(&p.ID, &p.CustomerID, &p.MerchantID, &p.Amount, &p.Description,
		&p.Status, &p.FailureReason, &p.RefundedAmount, &p.BankTransferID,
		&p.CreatedAt, &p.FinishedAt)
	return p, err
}

// Create holds the customer's money and starts the payment. The bank decides
// later, so a new payment is pending.
//
// Calling it again with the same key and request returns the same payment with
// replayed set to true, and moves no money. A payment that fails for lack of
// funds is a saved result too, not an error.
//
// The payment row and the hold are saved in one database transaction. A crash
// leaves both or neither, so retrying is always safe.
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

		p, err = s.hold(ctx, tx, p)
		return err
	})
	if err != nil {
		return Payment{}, false, fmt.Errorf("create payment: %w", err)
	}

	if !replayed {
		if p.Status == StatusPending {
			s.startNow(ctx, s.paymentWork(), p.ID)
		} else {
			p.measure()
		}
	}
	return p, replayed, nil
}

// work is a table whose pending rows are finished in the background.
type work struct {
	table string
	start func(ctx context.Context, id int64) error
}

func (s *Service) paymentWork() work { return work{"payments", s.starter.StartPayment} }
func (s *Service) refundWork() work  { return work{"refunds", s.starter.StartRefund} }

// startNow starts a row that was just saved. A problem here must not fail the
// request, because StartMissed will pick the row up.
func (s *Service) startNow(ctx context.Context, w work, id int64) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), startTimeout)
	defer cancel()
	if err := s.start(ctx, w, id); err != nil {
		s.log.Warn("will be started later", "table", w.table, "id", id, "error", err)
	}
}

func (s *Service) start(ctx context.Context, w work, id int64) error {
	if err := w.start(ctx, id); err != nil {
		return err
	}
	// If we crash before this line, StartMissed starts it again. That is safe.
	_, err := s.pool.Exec(ctx, `UPDATE `+w.table+` SET workflow_started_at = now() WHERE id = $1`, id)
	return err
}

// StartMissed starts pending payments and refunds that were saved but could not
// be started, because of a crash or because Temporal was down. It returns how
// many it started. Ones newer than minAge are still being started by the API.
func (s *Service) StartMissed(ctx context.Context, minAge time.Duration) (started int, err error) {
	for _, w := range []work{s.paymentWork(), s.refundWork()} {
		rows, err := s.pool.Query(ctx, `
			SELECT id FROM `+w.table+`
			WHERE status = 'pending' AND workflow_started_at IS NULL AND created_at <= now() - $1::interval
			ORDER BY created_at
			LIMIT $2`, minAge, startBatchSize)
		if err != nil {
			return started, fmt.Errorf("find missed %s: %w", w.table, err)
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return started, fmt.Errorf("find missed %s: %w", w.table, err)
		}
		for _, id := range ids {
			if err := s.start(ctx, w, id); err != nil {
				return started, fmt.Errorf("start %s %d: %w", w.table, id, err)
			}
			started++
		}
	}
	return started, nil
}

// Settle gives the held money to the merchant, because the bank approved.
// Calling it again does nothing.
func (s *Service) Settle(ctx context.Context, id int64, bankTransferID string) error {
	return s.finish(ctx, id, StatusSucceeded, func(tx pgx.Tx, p Payment, heldID int64) (Payment, error) {
		transactionID, err := s.ledger.TransferTx(ctx, tx, heldID, p.MerchantID, p.Amount,
			fmt.Sprintf("payment %d: paid", p.ID))
		if err != nil {
			return Payment{}, err
		}
		return scan(tx.QueryRow(ctx, `
			UPDATE payments SET status = $2, ledger_transaction_id = $3, bank_transfer_id = $4, finished_at = now()
			WHERE id = $1 RETURNING `+columns, p.ID, StatusSucceeded, transactionID, bankTransferID))
	})
}

// Release gives the held money back to the customer, because the bank declined.
// Calling it again does nothing.
func (s *Service) Release(ctx context.Context, id int64, bankTransferID string) error {
	return s.finish(ctx, id, StatusFailed, func(tx pgx.Tx, p Payment, heldID int64) (Payment, error) {
		transactionID, err := s.ledger.TransferTx(ctx, tx, heldID, p.CustomerID, p.Amount,
			fmt.Sprintf("payment %d: returned", p.ID))
		if err != nil {
			return Payment{}, err
		}
		return scan(tx.QueryRow(ctx, `
			UPDATE payments SET status = $2, failure_reason = $3, release_transaction_id = $4, bank_transfer_id = $5,
				finished_at = now()
			WHERE id = $1 RETURNING `+columns, p.ID, StatusFailed, ReasonBankDeclined, transactionID, bankTransferID))
	})
}

// finish locks a pending payment and runs move, which moves the held money and
// saves the result. If an earlier attempt already did that, it does nothing.
func (s *Service) finish(ctx context.Context, id int64, want Status,
	move func(tx pgx.Tx, p Payment, heldID int64) (Payment, error)) error {
	var p Payment
	already := false
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) (err error) {
		if p, err = lock(ctx, tx, id); err != nil {
			return err
		}
		if p.Status == want {
			already = true
			return nil
		}
		if p.Status != StatusPending {
			return ErrAlreadyFinished
		}
		heldID, err := ledger.InternalAccount(ctx, tx, ledger.CodePaymentsHeld)
		if err != nil {
			return err
		}
		if p, err = move(tx, p, heldID); err != nil {
			return err
		}
		return tellMerchant(ctx, tx, p)
	})
	if err != nil {
		return fmt.Errorf("finish payment %d as %s: %w", id, want, err)
	}
	if !already {
		p.measure()
	}
	return nil
}

// measure must only be called once the result is saved.
func (p Payment) measure() {
	metrics.Finished("payment", string(p.Status), p.FailureReason, p.FinishedAt.Sub(p.CreatedAt))
}

// lock returns the payment and stops other changes to it, and to its refunds,
// until the database transaction ends.
func lock(ctx context.Context, tx pgx.Tx, id int64) (Payment, error) {
	p, err := scan(tx.QueryRow(ctx, `SELECT `+columns+` FROM payments WHERE id = $1 FOR NO KEY UPDATE`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, ErrNotFound
	}
	if err != nil {
		return Payment{}, fmt.Errorf("lock payment: %w", err)
	}
	return p, nil
}

// tellMerchant saves a message such as "payment.succeeded" to be sent later.
func tellMerchant(ctx context.Context, tx pgx.Tx, p Payment) error {
	return webhooks.Enqueue(ctx, tx, p.MerchantID, "payment."+string(p.Status), p)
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
// Otherwise a caller could spend money that belongs to the system.
func checkAccounts(ctx context.Context, tx pgx.Tx, req Request) error {
	var found int
	if err := tx.QueryRow(ctx,
		`SELECT count(*) FROM accounts WHERE id IN ($1, $2) AND code IS NULL`,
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

// hold moves the customer's money to the held account, so it cannot be spent
// twice while the bank decides. Without enough money, the payment fails.
func (s *Service) hold(ctx context.Context, tx pgx.Tx, p Payment) (Payment, error) {
	heldID, err := ledger.InternalAccount(ctx, tx, ledger.CodePaymentsHeld)
	if err != nil {
		return Payment{}, err
	}
	transactionID, err := s.ledger.TransferTx(ctx, tx, p.CustomerID, heldID, p.Amount,
		fmt.Sprintf("payment %d: held", p.ID))

	var row pgx.Row
	switch {
	case err == nil:
		row = tx.QueryRow(ctx,
			`UPDATE payments SET hold_transaction_id = $2 WHERE id = $1 RETURNING `+columns,
			p.ID, transactionID)
	case errors.Is(err, ledger.ErrInsufficientFunds):
		row = tx.QueryRow(ctx,
			`UPDATE payments SET status = $2, failure_reason = $3, finished_at = now() WHERE id = $1 RETURNING `+columns,
			p.ID, StatusFailed, ReasonInsufficientFunds)
	default:
		return Payment{}, err
	}
	p, err = scan(row)
	if err != nil {
		return Payment{}, fmt.Errorf("save payment: %w", err)
	}
	if p.Status == StatusFailed {
		return p, tellMerchant(ctx, tx, p)
	}
	return p, nil
}
