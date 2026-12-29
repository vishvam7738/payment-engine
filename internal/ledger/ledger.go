// Package ledger moves money between accounts using double-entry bookkeeping.
// All amounts are whole paise.
package ledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// MaxAmount is the most one transfer can move: 10 crore rupees, in paise.
const MaxAmount = 10_000_000_000

// Codes of the internal accounts. Customers and merchants have no code.
const (
	CodeClearing     = "bank_clearing" // where money enters and leaves the system
	CodePaymentsHeld = "payments_held" // payments waiting for the bank's answer
	CodeRefundsHeld  = "refunds_held"  // refunds waiting for the bank's answer
)

var (
	ErrInvalidAmount     = fmt.Errorf("amount must be between 1 and %d paise", MaxAmount)
	ErrSameAccount       = errors.New("cannot transfer to the same account")
	ErrAccountNotFound   = errors.New("account not found")
	ErrInsufficientFunds = errors.New("insufficient funds")
)

type Account struct {
	ID      int64  `json:"id"`
	Name    string `json:"name"`
	Balance int64  `json:"balance"`
}

type Ledger struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Ledger {
	return &Ledger{pool: pool}
}

// CreateAccount adds an account with a zero balance. Set allowNegative only for
// internal accounts, such as the bank clearing account.
func (l *Ledger) CreateAccount(ctx context.Context, name string, allowNegative bool) (int64, error) {
	var id int64
	err := l.pool.QueryRow(ctx,
		`INSERT INTO accounts (name, allow_negative) VALUES ($1, $2) RETURNING id`,
		name, allowNegative).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("create account: %w", err)
	}
	return id, nil
}

// OpenAccount creates a customer or merchant account. An opening balance above
// zero is paid in from the bank clearing account.
func (l *Ledger) OpenAccount(ctx context.Context, name string, openingBalance int64) (Account, error) {
	account := Account{Name: name, Balance: openingBalance}
	err := pgx.BeginFunc(ctx, l.pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx,
			`INSERT INTO accounts (name) VALUES ($1) RETURNING id`, name).Scan(&account.ID); err != nil {
			return err
		}
		if openingBalance == 0 {
			return nil
		}
		clearingID, err := InternalAccount(ctx, tx, CodeClearing)
		if err != nil {
			return err
		}
		_, err = l.TransferTx(ctx, tx, clearingID, account.ID, openingBalance, "opening balance")
		return err
	})
	if err != nil {
		return Account{}, fmt.Errorf("open account: %w", err)
	}
	return account, nil
}

// Account returns an account with its current balance.
func (l *Ledger) Account(ctx context.Context, id int64) (Account, error) {
	account := Account{ID: id}
	err := l.pool.QueryRow(ctx,
		`SELECT name, CASE WHEN keeps_balance THEN balance ELSE
			(SELECT coalesce(sum(amount), 0)::bigint FROM ledger_entries WHERE account_id = $1) END
		FROM accounts WHERE id = $1`, id).Scan(&account.Name, &account.Balance)
	if errors.Is(err, pgx.ErrNoRows) {
		return Account{}, ErrAccountNotFound
	}
	if err != nil {
		return Account{}, fmt.Errorf("read account: %w", err)
	}
	return account, nil
}

// InternalAccount returns the ID of the internal account with the given code.
func InternalAccount(ctx context.Context, tx pgx.Tx, code string) (int64, error) {
	var id int64
	if err := tx.QueryRow(ctx, `SELECT id FROM accounts WHERE code = $1`, code).Scan(&id); err != nil {
		return 0, fmt.Errorf("find internal account %s: %w", code, err)
	}
	return id, nil
}

// Transfer moves amount paise from one account to another and returns the
// ledger transaction ID. Either everything is saved or nothing is.
func (l *Ledger) Transfer(ctx context.Context, fromID, toID, amount int64, description string) (int64, error) {
	var transactionID int64
	err := pgx.BeginFunc(ctx, l.pool, func(tx pgx.Tx) error {
		var err error
		transactionID, err = l.TransferTx(ctx, tx, fromID, toID, amount, description)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("transfer: %w", err)
	}
	return transactionID, nil
}

// TransferTx is Transfer inside the caller's database transaction, so the
// caller can save other changes together with the movement of money.
//
// If it returns one of this package's errors, it has changed nothing and the
// caller may still commit.
func (l *Ledger) TransferTx(ctx context.Context, tx pgx.Tx, fromID, toID, amount int64, description string) (int64, error) {
	if amount <= 0 || amount > MaxAmount {
		return 0, ErrInvalidAmount
	}
	if fromID == toID {
		return 0, ErrSameAccount
	}

	accounts, err := lockAccounts(ctx, tx, fromID, toID)
	if err != nil {
		return 0, err
	}

	// Safe to check only now: nobody else can change these balances until this
	// database transaction ends.
	from := accounts[fromID]
	if from.keepsBalance && !from.allowNegative && from.balance < amount {
		return 0, ErrInsufficientFunds
	}

	var transactionID int64
	if err := tx.QueryRow(ctx,
		`INSERT INTO ledger_transactions (description) VALUES ($1) RETURNING id`,
		description).Scan(&transactionID); err != nil {
		return 0, fmt.Errorf("insert ledger transaction: %w", err)
	}
	if err := post(ctx, tx, transactionID, fromID, -amount, from.keepsBalance); err != nil {
		return 0, err
	}
	if err := post(ctx, tx, transactionID, toID, amount, accounts[toID].keepsBalance); err != nil {
		return 0, err
	}
	return transactionID, nil
}

type lockedAccount struct {
	balance       int64
	allowNegative bool
	keepsBalance  bool
}

// lockAccounts locks both accounts until the database transaction ends.
//
// ORDER BY id makes every transfer lock the lower ID first. Without it, A to B
// and B to A could each hold one lock and wait forever for the other.
//
// NO KEY UPDATE still blocks other transfers, but not the shared lock that
// PostgreSQL takes on an account when a new payment row points at it. With plain
// FOR UPDATE, two payments between the same accounts can deadlock.
//
// Accounts that keep no balance are not locked, because nothing in them changes.
// Every payment goes through one of those, so a lock would make them all wait.
func lockAccounts(ctx context.Context, tx pgx.Tx, a, b int64) (map[int64]lockedAccount, error) {
	rows, err := tx.Query(ctx, `
		WITH locked AS (
			SELECT id, balance, allow_negative
			FROM accounts
			WHERE id IN ($1, $2) AND keeps_balance
			ORDER BY id
			FOR NO KEY UPDATE
		)
		SELECT id, balance, allow_negative, TRUE FROM locked
		UNION ALL
		SELECT id, 0, allow_negative, FALSE FROM accounts WHERE id IN ($1, $2) AND NOT keeps_balance`, a, b)
	if err != nil {
		return nil, fmt.Errorf("lock accounts: %w", err)
	}
	defer rows.Close()

	accounts := make(map[int64]lockedAccount, 2)
	for rows.Next() {
		var id int64
		var account lockedAccount
		if err := rows.Scan(&id, &account.balance, &account.allowNegative, &account.keepsBalance); err != nil {
			return nil, fmt.Errorf("lock accounts: %w", err)
		}
		accounts[id] = account
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("lock accounts: %w", err)
	}
	if len(accounts) != 2 {
		return nil, ErrAccountNotFound
	}
	return accounts, nil
}

// post records one ledger entry and applies it to the account's balance, if it
// keeps one.
func post(ctx context.Context, tx pgx.Tx, transactionID, accountID, amount int64, keepsBalance bool) error {
	if _, err := tx.Exec(ctx,
		`INSERT INTO ledger_entries (transaction_id, account_id, amount) VALUES ($1, $2, $3)`,
		transactionID, accountID, amount); err != nil {
		return fmt.Errorf("insert ledger entry: %w", err)
	}
	if !keepsBalance {
		return nil
	}
	if _, err := tx.Exec(ctx,
		`UPDATE accounts SET balance = balance + $2 WHERE id = $1`,
		accountID, amount); err != nil {
		return fmt.Errorf("update balance: %w", err)
	}
	return nil
}
