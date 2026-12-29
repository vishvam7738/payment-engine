// Package webhooks tells merchants when their payments and refunds finish.
//
// A message is saved in the same database transaction as the change it is
// about, and sent afterwards until the merchant confirms it. Messages are signed
// the way https://www.standardwebhooks.com describes, so merchants can check
// them with an existing library.
package webhooks

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vishvam7738/payment-engine/internal/ledger"
	"github.com/vishvam7738/payment-engine/internal/metrics"
)

const (
	senders      = 8 // messages sent at the same time by one worker
	pollInterval = 500 * time.Millisecond
	sendTimeout  = 15 * time.Second
	// claimTime is how long a message belongs to the worker that took it. If
	// that worker crashes, another one sends it after this. It must be longer
	// than sendTimeout.
	claimTime  = 30 * time.Second
	firstRetry = time.Second
	maxRetry   = time.Hour
	giveUpAge  = 3 * 24 * time.Hour
)

type Service struct {
	pool   *pgxpool.Pool
	client *http.Client
	log    *slog.Logger
}

func New(pool *pgxpool.Pool, log *slog.Logger) *Service {
	return &Service{pool: pool, log: log, client: &http.Client{
		Timeout: sendTimeout,
		// A redirect counts as a failure. Following it could send the message
		// somewhere the merchant never registered.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// Set saves where to send a merchant's messages and returns a new secret for
// checking them. It replaces the previous address and secret.
func (s *Service) Set(ctx context.Context, accountID int64, url string) (secret string, err error) {
	secret = newSecret()
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO webhooks (account_id, url, secret)
		SELECT id, $2, $3 FROM accounts WHERE id = $1 AND code IS NULL
		ON CONFLICT (account_id) DO UPDATE SET url = EXCLUDED.url, secret = EXCLUDED.secret`,
		accountID, url, secret)
	if err != nil {
		return "", fmt.Errorf("save webhook: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return "", ledger.ErrAccountNotFound
	}
	return secret, nil
}

// Enqueue saves a message in the caller's database transaction. It does nothing
// if the merchant has no webhook.
func Enqueue(ctx context.Context, tx pgx.Tx, accountID int64, eventType string, data any) error {
	payload, err := json.Marshal(struct {
		Type      string    `json:"type"`
		Timestamp time.Time `json:"timestamp"`
		Data      any       `json:"data"`
	}{eventType, time.Now().UTC(), data})
	if err != nil {
		return fmt.Errorf("encode webhook event: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO webhook_events (account_id, type, payload)
		SELECT account_id, $2, $3::json FROM webhooks WHERE account_id = $1`,
		accountID, eventType, payload); err != nil {
		return fmt.Errorf("save webhook event: %w", err)
	}
	return nil
}

// Run sends messages until ctx ends, then waits for the ones being sent.
func (s *Service) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range senders {
		wg.Go(func() {
			for ctx.Err() == nil {
				found, err := s.SendNext(ctx)
				if err != nil && ctx.Err() == nil {
					s.log.Error("send webhook", "error", err)
				}
				if found && err == nil {
					continue // there may be more
				}
				select {
				case <-ctx.Done():
				case <-time.After(pollInterval):
				}
			}
		})
	}
	wg.Wait()
}

type event struct {
	id        int64
	payload   []byte
	attempts  int
	createdAt time.Time
	url       string
	secret    string
}

// SendNext sends the message that has been due the longest, and reports whether
// there was one. A message the merchant did not accept is not an error: it is
// saved to be tried again later.
func (s *Service) SendNext(ctx context.Context) (found bool, err error) {
	e, err := s.claim(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim webhook event: %w", err)
	}

	// Once claimed, finish the attempt even if the worker is stopping.
	ctx = context.WithoutCancel(ctx)
	if sendErr := s.send(ctx, e); sendErr != nil {
		metrics.WebhookAttempts.WithLabelValues("failed").Inc()
		err = s.retryLater(ctx, e, sendErr)
	} else {
		metrics.WebhookAttempts.WithLabelValues("delivered").Inc()
		_, err = s.pool.Exec(ctx, `
			UPDATE webhook_events SET delivered_at = now(), next_attempt_at = NULL, last_error = NULL
			WHERE id = $1 AND delivered_at IS NULL`, e.id)
	}
	if err != nil {
		return true, fmt.Errorf("save result of webhook event %d: %w", e.id, err)
	}
	return true, nil
}

// claim takes one message by moving its next attempt into the future, so no
// database lock is held while talking to the merchant. SKIP LOCKED lets several
// senders each take a different message without waiting for each other.
func (s *Service) claim(ctx context.Context) (e event, err error) {
	err = s.pool.QueryRow(ctx, `
		UPDATE webhook_events e
		SET attempts = attempts + 1, next_attempt_at = now() + $1::interval
		FROM webhooks w
		WHERE w.account_id = e.account_id AND e.id = (
			SELECT id FROM webhook_events
			WHERE next_attempt_at <= now()
			ORDER BY next_attempt_at
			LIMIT 1
			FOR UPDATE SKIP LOCKED)
		RETURNING e.id, e.payload, e.attempts, e.created_at, w.url, w.secret`,
		claimTime).Scan(&e.id, &e.payload, &e.attempts, &e.createdAt, &e.url, &e.secret)
	return e, err
}

// send makes one attempt. Only a 2xx answer means the merchant has the message.
func (s *Service) send(ctx context.Context, e event) error {
	// The ID is the same on every attempt, so the merchant can skip repeats.
	id, timestamp := fmt.Sprintf("evt_%d", e.id), strconv.FormatInt(time.Now().Unix(), 10)
	signature, err := sign(e.secret, id, timestamp, e.payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.url, bytes.NewReader(e.payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(headerID, id)
	req.Header.Set(headerTimestamp, timestamp)
	req.Header.Set(headerSignature, signature)

	res, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	_, _ = io.CopyN(io.Discard, res.Body, 4<<10) // lets the connection be reused
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return fmt.Errorf("merchant answered %d", res.StatusCode)
	}
	return nil
}

func (s *Service) retryLater(ctx context.Context, e event, sendErr error) error {
	var wait *time.Duration // nil means give up
	if time.Since(e.createdAt) < giveUpAge {
		wait = new(retryDelay(e.attempts))
	} else {
		s.log.Warn("gave up on webhook event", "event", e.id, "attempts", e.attempts, "error", sendErr)
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE webhook_events SET next_attempt_at = now() + $2::interval, last_error = $3
		WHERE id = $1 AND delivered_at IS NULL`, e.id, wait, storable(sendErr))
	return err
}

// storable makes an error safe to save. It can quote whatever the merchant's
// server sent, and PostgreSQL refuses text that is not valid UTF-8.
func storable(err error) string {
	text := err.Error()
	text = text[:min(len(text), 500)]
	return strings.ReplaceAll(strings.ToValidUTF8(text, "?"), "\x00", "?")
}

// retryDelay doubles after every attempt, up to an hour. Half of it is random,
// so messages that failed together are not all sent again at the same moment.
func retryDelay(attempts int) time.Duration {
	delay := maxRetry
	if attempts < 13 { // 2^12 seconds is already over an hour
		delay = min(maxRetry, firstRetry<<(attempts-1))
	}
	return delay/2 + rand.N(delay/2)
}
