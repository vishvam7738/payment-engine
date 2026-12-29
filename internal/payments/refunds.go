package payments

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/vishvam7738/payment-engine/internal/ledger"
	"github.com/vishvam7738/payment-engine/internal/metrics"
	"github.com/vishvam7738/payment-engine/internal/webhooks"
)

// Reasons only refunds can fail for. They can also fail for the same reasons as
// payments.
const (
	ReasonPaymentNotPaid = "payment_not_paid"
	ReasonExceedsPayment = "exceeds_payment"
)

var ErrRefundNotFound = errors.New("refund not found")

// RefundRequest is what the caller asks for. As with payments, two requests with
// the same key must be equal.
type RefundRequest struct {
	PaymentID int64  `json:"payment_id"`
	Amount    int64  `json:"amount"` // paise
	Reason    string `json:"reason"`
}

type Refund struct {
	ID int64 `json:"id"`
	RefundRequest
	Status         Status     `json:"status"`
	FailureReason  *string    `json:"failure_reason,omitempty"`
	BankTransferID *string    `json:"bank_transfer_id,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	FinishedAt     *time.Time `json:"finished_at,omitempty"`
}

const refundColumns = `id, payment_id, amount, reason, status, failure_reason, bank_transfer_id,
	created_at, finished_at`

func scanRefund(row pgx.Row) (Refund, error) {
	var r Refund
	err := row.Scan(&r.ID, &r.PaymentID, &r.Amount, &r.Reason,
		&r.Status, &r.FailureReason, &r.BankTransferID, &r.CreatedAt, &r.FinishedAt)
	return r, err
}

// CreateRefund takes the money back from the merchant and starts the refund. The
// bank decides later, so a new refund is pending.
//
// It works like Create: the same key and request always return the same refund,
// and a refund that is not allowed is a saved result, not an error.
func (s *Service) CreateRefund(ctx context.Context, key string, req RefundRequest) (r Refund, replayed bool, err error) {
	if req.Amount <= 0 || req.Amount > ledger.MaxAmount {
		return Refund{}, false, ledger.ErrInvalidAmount
	}

	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// From here on, refunds of this payment happen one at a time. Two of them
		// can never both see the same amount left and refund it twice.
		p, err := lock(ctx, tx, req.PaymentID)
		if err != nil {
			return err
		}

		r, err = scanRefund(tx.QueryRow(ctx, `
			INSERT INTO refunds (idempotency_key, payment_id, amount, reason, status)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (idempotency_key) DO NOTHING
			RETURNING `+refundColumns,
			key, req.PaymentID, req.Amount, req.Reason, StatusPending))
		if errors.Is(err, pgx.ErrNoRows) {
			replayed = true
			r, err = findRefundByKey(ctx, tx, key, req)
			return err
		}
		if err != nil {
			return fmt.Errorf("insert refund: %w", err)
		}

		r, err = s.holdRefund(ctx, tx, p, r)
		return err
	})
	if err != nil {
		return Refund{}, false, fmt.Errorf("create refund: %w", err)
	}

	if !replayed {
		if r.Status == StatusPending {
			s.startNow(ctx, s.refundWork(), r.ID)
		} else {
			r.measure()
		}
	}
	return r, replayed, nil
}

// holdRefund moves the merchant's money to the held account and counts it against
// the payment. If the refund is not allowed, it fails and nothing moves.
func (s *Service) holdRefund(ctx context.Context, tx pgx.Tx, p Payment, r Refund) (Refund, error) {
	if p.Status != StatusSucceeded {
		return rejectRefund(ctx, tx, p, r, ReasonPaymentNotPaid)
	}
	if r.Amount > p.Amount-p.RefundedAmount {
		return rejectRefund(ctx, tx, p, r, ReasonExceedsPayment)
	}

	heldID, err := ledger.InternalAccount(ctx, tx, ledger.CodeRefundsHeld)
	if err != nil {
		return Refund{}, err
	}
	transactionID, err := s.ledger.TransferTx(ctx, tx, p.MerchantID, heldID, r.Amount,
		fmt.Sprintf("refund %d of payment %d: held", r.ID, p.ID))
	if errors.Is(err, ledger.ErrInsufficientFunds) {
		return rejectRefund(ctx, tx, p, r, ReasonInsufficientFunds)
	}
	if err != nil {
		return Refund{}, err
	}
	if err := addRefunded(ctx, tx, p.ID, r.Amount); err != nil {
		return Refund{}, err
	}
	r, err = scanRefund(tx.QueryRow(ctx,
		`UPDATE refunds SET hold_transaction_id = $2 WHERE id = $1 RETURNING `+refundColumns,
		r.ID, transactionID))
	if err != nil {
		return Refund{}, fmt.Errorf("save refund: %w", err)
	}
	return r, nil
}

// rejectRefund saves the refusal, so a late retry with the same key gets the same
// answer even if the refund would be allowed by then.
func rejectRefund(ctx context.Context, tx pgx.Tx, p Payment, r Refund, reason string) (Refund, error) {
	r, err := scanRefund(tx.QueryRow(ctx,
		`UPDATE refunds SET status = $2, failure_reason = $3, finished_at = now() WHERE id = $1 RETURNING `+refundColumns,
		r.ID, StatusFailed, reason))
	if err != nil {
		return Refund{}, fmt.Errorf("save refund: %w", err)
	}
	return r, tellMerchantRefund(ctx, tx, p, r)
}

// SettleRefund gives the held money to the customer, because the bank approved.
// Calling it again does nothing.
func (s *Service) SettleRefund(ctx context.Context, id int64, bankTransferID string) error {
	return s.finishRefund(ctx, id, StatusSucceeded, func(tx pgx.Tx, p Payment, r Refund, heldID int64) (Refund, error) {
		transactionID, err := s.ledger.TransferTx(ctx, tx, heldID, p.CustomerID, r.Amount,
			fmt.Sprintf("refund %d of payment %d: paid", r.ID, p.ID))
		if err != nil {
			return Refund{}, err
		}
		return scanRefund(tx.QueryRow(ctx, `
			UPDATE refunds SET status = $2, ledger_transaction_id = $3, bank_transfer_id = $4, finished_at = now()
			WHERE id = $1 RETURNING `+refundColumns, r.ID, StatusSucceeded, transactionID, bankTransferID))
	})
}

// ReleaseRefund gives the held money back to the merchant, because the bank
// declined. That amount can then be refunded again. Calling it again does nothing.
func (s *Service) ReleaseRefund(ctx context.Context, id int64, bankTransferID string) error {
	return s.finishRefund(ctx, id, StatusFailed, func(tx pgx.Tx, p Payment, r Refund, heldID int64) (Refund, error) {
		transactionID, err := s.ledger.TransferTx(ctx, tx, heldID, p.MerchantID, r.Amount,
			fmt.Sprintf("refund %d of payment %d: returned", r.ID, p.ID))
		if err != nil {
			return Refund{}, err
		}
		if err := addRefunded(ctx, tx, p.ID, -r.Amount); err != nil {
			return Refund{}, err
		}
		return scanRefund(tx.QueryRow(ctx, `
			UPDATE refunds SET status = $2, failure_reason = $3, release_transaction_id = $4, bank_transfer_id = $5,
				finished_at = now()
			WHERE id = $1 RETURNING `+refundColumns, r.ID, StatusFailed, ReasonBankDeclined, transactionID, bankTransferID))
	})
}

// finishRefund is finish for refunds. It locks the payment, not the refund, so
// every change to a payment's refunds goes through the same lock.
func (s *Service) finishRefund(ctx context.Context, id int64, want Status,
	move func(tx pgx.Tx, p Payment, r Refund, heldID int64) (Refund, error)) error {
	var r Refund
	already := false
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) (err error) {
		if r, err = getRefund(ctx, tx, id); err != nil {
			return err
		}
		p, err := lock(ctx, tx, r.PaymentID)
		if err != nil {
			return err
		}
		// Read it again: it may have changed while we waited for the lock.
		if r, err = getRefund(ctx, tx, id); err != nil {
			return err
		}
		if r.Status == want {
			already = true
			return nil
		}
		if r.Status != StatusPending {
			return ErrAlreadyFinished
		}
		heldID, err := ledger.InternalAccount(ctx, tx, ledger.CodeRefundsHeld)
		if err != nil {
			return err
		}
		if r, err = move(tx, p, r, heldID); err != nil {
			return err
		}
		return tellMerchantRefund(ctx, tx, p, r)
	})
	if err != nil {
		return fmt.Errorf("finish refund %d as %s: %w", id, want, err)
	}
	if !already {
		r.measure()
	}
	return nil
}

// measure must only be called once the result is saved.
func (r Refund) measure() {
	metrics.Finished("refund", string(r.Status), r.FailureReason, r.FinishedAt.Sub(r.CreatedAt))
}

// GetRefund returns one refund.
func (s *Service) GetRefund(ctx context.Context, id int64) (Refund, error) {
	return getRefund(ctx, s.pool, id)
}

type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func getRefund(ctx context.Context, q querier, id int64) (Refund, error) {
	r, err := scanRefund(q.QueryRow(ctx, `SELECT `+refundColumns+` FROM refunds WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Refund{}, ErrRefundNotFound
	}
	if err != nil {
		return Refund{}, fmt.Errorf("read refund: %w", err)
	}
	return r, nil
}

func findRefundByKey(ctx context.Context, tx pgx.Tx, key string, req RefundRequest) (Refund, error) {
	r, err := scanRefund(tx.QueryRow(ctx, `SELECT `+refundColumns+` FROM refunds WHERE idempotency_key = $1`, key))
	if err != nil {
		return Refund{}, fmt.Errorf("read refund by key: %w", err)
	}
	if r.RefundRequest != req {
		return Refund{}, ErrKeyReused
	}
	return r, nil
}

func addRefunded(ctx context.Context, tx pgx.Tx, paymentID, amount int64) error {
	if _, err := tx.Exec(ctx,
		`UPDATE payments SET refunded_amount = refunded_amount + $2 WHERE id = $1`, paymentID, amount); err != nil {
		return fmt.Errorf("update refunded amount: %w", err)
	}
	return nil
}

func tellMerchantRefund(ctx context.Context, tx pgx.Tx, p Payment, r Refund) error {
	return webhooks.Enqueue(ctx, tx, p.MerchantID, "refund."+string(r.Status), r)
}
