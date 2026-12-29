// Package reconcile finds mistakes. Once a day it compares every payment and
// refund with the bank's own statement, and checks that our books agree with
// themselves. It only reports: a person decides how to fix a mismatch.
package reconcile

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vishvam7738/payment-engine/internal/bank"
)

const (
	interval      = 24 * time.Hour
	checkInterval = time.Minute // how often to see whether a run is due
	runTimeout    = 15 * time.Minute

	// overlap makes every run look back a bit further than it has to, because the
	// bank's clock and ours can differ.
	overlap = time.Hour
	// grace is how long after the bank's decision a payment may still be pending.
	grace = 5 * time.Minute

	// runLock makes runs happen one at a time.
	runLock = 727402
)

// Mismatch is one problem. Its kind is one of:
//
//	unknown_to_us       the bank made a transfer that we have no record of
//	unknown_to_bank     we finished a payment that the bank has no record of
//	sent_twice          the bank made two transfers for one payment
//	result_differs      one side says it worked, the other says it did not
//	amount_differs      the amounts are not the same
//	still_pending       the bank decided a while ago, but we have not finished
//	wrong_balance       an account's balance is not the total of its entries
//	wrong_held_total    held money is not the total of what is pending
//	wrong_refund_total  refunded_amount is not the total of the refunds
type Mismatch struct {
	Kind        string
	Reference   string // for example payment-12
	Detail      string
	FirstSeenAt time.Time
}

type Report struct {
	TransfersChecked int64
	Open             []Mismatch
	Resolved         int64 // were open before this run, and are fine now
}

type Service struct {
	pool *pgxpool.Pool
	bank *bank.Client
	log  *slog.Logger
}

func New(pool *pgxpool.Pool, b *bank.Client, log *slog.Logger) *Service {
	return &Service{pool: pool, bank: b, log: log}
}

// RunDaily runs once a day until ctx ends. Several workers can call it: only one
// of them does each day's run. If a run fails, it is tried again soon.
func (s *Service) RunDaily(ctx context.Context) {
	for ctx.Err() == nil {
		report, ran, err := s.run(ctx, interval)
		switch {
		case err != nil && ctx.Err() == nil:
			s.log.Error("reconciliation will be tried again", "error", err)
		case ran:
			s.log.Info("reconciliation finished", "transfers", report.TransfersChecked,
				"mismatches", len(report.Open), "resolved", report.Resolved)
			for _, m := range report.Open {
				s.log.Error("mismatch", "kind", m.Kind, "reference", m.Reference, "detail", m.Detail)
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(checkInterval):
		}
	}
}

// Run checks everything that changed since the last run.
func (s *Service) Run(ctx context.Context) (Report, error) {
	report, _, err := s.run(ctx, 0)
	return report, err
}

// run does nothing if minAge is set and the last run is newer than that, or is
// still going.
//
// It is one database transaction, so a failed run saves nothing. The transaction
// stays open while the bank sends its statement, but it holds no lock that a
// payment could need.
func (s *Service) run(ctx context.Context, minAge time.Duration) (report Report, ran bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, runTimeout)
	defer cancel()

	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if due, err := takeTurn(ctx, tx, minAge); err != nil || !due {
			return err
		}
		ran = true

		since, err := startOfStatement(ctx, tx)
		if err != nil {
			return fmt.Errorf("choose start of statement: %w", err)
		}
		if report.TransfersChecked, err = s.loadStatement(ctx, tx, since); err != nil {
			return err
		}

		var runID int64
		if err := tx.QueryRow(ctx,
			`INSERT INTO reconciliation_runs (transfers_checked) VALUES ($1) RETURNING id`,
			report.TransfersChecked).Scan(&runID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, compareWithBank, runID, since, overlap, grace); err != nil {
			return fmt.Errorf("compare with the bank: %w", err)
		}
		if _, err := tx.Exec(ctx, checkOwnBooks, runID); err != nil {
			return fmt.Errorf("check our own books: %w", err)
		}
		// This run looked at everything that was open, so what it did not find
		// again is fine now.
		tag, err := tx.Exec(ctx,
			`UPDATE mismatches SET resolved_at = now() WHERE resolved_at IS NULL AND last_run_id <> $1`, runID)
		if err != nil {
			return err
		}
		report.Resolved = tag.RowsAffected()

		rows, err := tx.Query(ctx, `
			SELECT kind, reference, detail, first_seen_at FROM mismatches
			WHERE resolved_at IS NULL ORDER BY id`)
		if err != nil {
			return err
		}
		report.Open, err = pgx.CollectRows(rows, pgx.RowToStructByPos[Mismatch])
		return err
	})
	if err != nil {
		return Report{}, false, fmt.Errorf("reconcile: %w", err)
	}
	return report, ran, nil
}

// takeTurn makes runs happen one at a time, and reports whether this one should
// go ahead.
func takeTurn(ctx context.Context, tx pgx.Tx, minAge time.Duration) (due bool, err error) {
	if minAge == 0 {
		_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, runLock)
		return err == nil, err
	}
	// Do not wait for another worker's run: that would only keep a database
	// connection busy, and there is nothing left to do afterwards.
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1)`, runLock).Scan(&due); err != nil || !due {
		return false, err
	}
	err = tx.QueryRow(ctx, `
		SELECT NOT EXISTS (SELECT 1 FROM reconciliation_runs WHERE started_at > now() - $1::interval)`,
		minAge).Scan(&due)
	return due, err
}

// startOfStatement goes back far enough to cover everything that finished since
// the last run, however long ago it was created, and every open mismatch. The
// first run covers everything.
func startOfStatement(ctx context.Context, tx pgx.Tx) (since time.Time, err error) {
	err = tx.QueryRow(ctx, `
		WITH last AS (
			SELECT coalesce(max(started_at), '2000-01-01') - $1::interval AS run FROM reconciliation_runs
		)
		SELECT least(
			run,
			(SELECT min(created_at) FROM payments WHERE finished_at >= run),
			(SELECT min(created_at) FROM refunds WHERE finished_at >= run),
			(SELECT min(occurred_at) FROM mismatches WHERE resolved_at IS NULL)
		) - $1::interval
		FROM last`, overlap).Scan(&since)
	return since, err
}

// loadStatement copies the bank's statement into a temporary table.
func (s *Service) loadStatement(ctx context.Context, tx pgx.Tx, since time.Time) (lines int64, err error) {
	if _, err := tx.Exec(ctx, `
		CREATE TEMP TABLE bank_statement (
			reference  TEXT        NOT NULL,
			amount     BIGINT      NOT NULL,
			approved   BOOLEAN     NOT NULL,
			created_at TIMESTAMPTZ NOT NULL
		) ON COMMIT DROP`); err != nil {
		return 0, err
	}
	next, err := s.bank.Statement(ctx, since)
	if err != nil {
		return 0, err
	}
	return tx.CopyFrom(ctx, pgx.Identifier{"bank_statement"},
		[]string{"reference", "amount", "approved", "created_at"},
		pgx.CopyFromFunc(func() ([]any, error) {
			line, err := next()
			if err == io.EOF {
				return nil, nil
			}
			return []any{line.Reference, line.Amount, line.Approved, line.CreatedAt}, err
		}))
}

const saveMismatches = `
INSERT INTO mismatches (kind, reference, detail, occurred_at, last_run_id)
SELECT kind, reference, detail, occurred_at, $1 FROM found WHERE kind IS NOT NULL
ON CONFLICT (kind, reference) DO UPDATE SET
	detail = EXCLUDED.detail,
	occurred_at = EXCLUDED.occurred_at,
	last_run_id = EXCLUDED.last_run_id,
	first_seen_at = CASE WHEN mismatches.resolved_at IS NULL THEN mismatches.first_seen_at ELSE now() END,
	resolved_at = NULL`

// compareWithBank matches the two sides by reference. Payments keep changing
// while this runs, so timing matters:
//
//   - Our side is read after the statement. We save a payment before asking the
//     bank, so every transfer on the statement must already be here.
//   - A payment of ours can only be missing at the bank if it finished before the
//     statement was requested. now() is when this database transaction started.
const compareWithBank = `
WITH bank AS (
	SELECT reference, count(*) AS times, max(amount) AS amount, bool_or(approved) AS approved,
		min(created_at) AS created_at
	FROM bank_statement GROUP BY reference
), ours AS (
	SELECT 'payment-' || id AS reference, amount, status, bank_transfer_id, created_at, finished_at FROM payments
	UNION ALL
	SELECT 'refund-' || id, amount, status, bank_transfer_id, created_at, finished_at FROM refunds
), found AS (
	SELECT
		CASE
			WHEN bank.times > 1 THEN 'sent_twice'
			WHEN ours.reference IS NULL THEN 'unknown_to_us'
			WHEN bank.reference IS NULL THEN 'unknown_to_bank'
			WHEN ours.status = 'pending' THEN 'still_pending'
			WHEN bank.approved <> (ours.status = 'succeeded') THEN 'result_differs'
			WHEN bank.amount <> ours.amount THEN 'amount_differs'
		END AS kind,
		coalesce(bank.reference, ours.reference) AS reference,
		concat(
			'we say ', coalesce(ours.status || ' ' || ours.amount, 'nothing'),
			', the bank says ', coalesce(
				CASE WHEN bank.approved THEN 'approved ' ELSE 'declined ' END || bank.amount, 'nothing')
		) AS detail,
		coalesce(bank.created_at, ours.created_at) AS occurred_at
	FROM bank FULL JOIN ours ON ours.reference = bank.reference
	WHERE bank.reference IS NOT NULL
			AND (ours.status IS DISTINCT FROM 'pending' OR bank.created_at < now() - $4::interval)
		OR bank.reference IS NULL
			AND ours.bank_transfer_id IS NOT NULL
			AND ours.created_at >= $2::timestamptz + $3::interval
			AND ours.finished_at < now()
)` + saveMismatches

// checkOwnBooks needs no outside data. It is a single statement, so it sees one
// moment in time and is not confused by payments that are being saved.
const checkOwnBooks = `
WITH totals AS (
	SELECT account_id, sum(amount) AS total FROM ledger_entries GROUP BY account_id
), found AS (
	SELECT 'wrong_balance' AS kind, 'account-' || a.id AS reference, NULL::timestamptz AS occurred_at,
		format('the balance is %s, its entries add up to %s', a.balance, coalesce(e.total, 0)) AS detail
	FROM accounts a
	LEFT JOIN totals e ON e.account_id = a.id
	WHERE a.keeps_balance AND a.balance <> coalesce(e.total, 0)
	UNION ALL
	SELECT 'wrong_held_total', a.code, NULL,
		format('%s is held, pending ones add up to %s', coalesce(held.total, 0), pending.total)
	FROM accounts a
	LEFT JOIN totals held ON held.account_id = a.id
	JOIN (
		SELECT 'payments_held' AS code, coalesce(sum(amount), 0) AS total FROM payments WHERE status = 'pending'
		UNION ALL
		SELECT 'refunds_held', coalesce(sum(amount), 0) FROM refunds WHERE status = 'pending'
	) pending ON pending.code = a.code
	WHERE coalesce(held.total, 0) <> pending.total
	UNION ALL
	SELECT 'wrong_refund_total', 'payment-' || p.id, NULL,
		format('refunded_amount is %s, the refunds add up to %s', p.refunded_amount, coalesce(r.total, 0))
	FROM payments p
	LEFT JOIN (SELECT payment_id, sum(amount) AS total FROM refunds WHERE status <> 'failed' GROUP BY payment_id) r
		ON r.payment_id = p.id
	WHERE p.refunded_amount <> coalesce(r.total, 0)
)` + saveMismatches
