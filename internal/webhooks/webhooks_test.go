package webhooks_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vishvam7738/payment-engine/internal/dbtest"
	"github.com/vishvam7738/payment-engine/internal/ledger"
	"github.com/vishvam7738/payment-engine/internal/webhooks"
)

// The example comes from the Standard Webhooks project's own tests, so passing
// means other people's libraries accept our signatures.
func TestVerify(t *testing.T) {
	const (
		secret    = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
		id        = "msg_p5jXN8AQM9LWM0D4loKWxJek"
		timestamp = "1614265330"
		body      = `{"test": 2432232314}`
		signature = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="
	)
	sentAt := time.Unix(1614265330, 0)

	for _, tt := range []struct {
		name, secret, id, timestamp, body, signature string
		now                                          time.Time
		valid                                        bool
	}{
		{"official example", secret, id, timestamp, body, signature, sentAt, true},
		{"second of two signatures", secret, id, timestamp, body, "v1,b2xk " + signature, sentAt, true},
		{"four minutes later", secret, id, timestamp, body, signature, sentAt.Add(4 * time.Minute), true},
		{"six minutes later", secret, id, timestamp, body, signature, sentAt.Add(6 * time.Minute), false},
		{"six minutes early", secret, id, timestamp, body, signature, sentAt.Add(-6 * time.Minute), false},
		{"other secret", "whsec_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", id, timestamp, body, signature, sentAt, false},
		{"changed ID", secret, "msg_other", timestamp, body, signature, sentAt, false},
		{"changed time", secret, id, "1614265331", body, signature, sentAt, false},
		{"changed body", secret, id, timestamp, `{"test": 1}`, signature, sentAt, false},
		{"no signature", secret, id, timestamp, body, "", sentAt, false},
		{"no time", secret, id, "", body, signature, sentAt, false},
	} {
		header := http.Header{}
		header.Set("webhook-id", tt.id)
		header.Set("webhook-timestamp", tt.timestamp)
		header.Set("webhook-signature", tt.signature)
		err := webhooks.Verify(tt.secret, header, []byte(tt.body), tt.now)
		if tt.valid && err != nil || !tt.valid && !errors.Is(err, webhooks.ErrBadSignature) {
			t.Errorf("%s: got %v, want valid = %v", tt.name, err, tt.valid)
		}
	}
}

type message struct{ id, body string }

// merchant is a server that receives webhooks. It checks every signature.
type merchant struct {
	t       *testing.T
	pool    *pgxpool.Pool
	service *webhooks.Service
	account int64
	secret  string

	mu       sync.Mutex
	answer   http.HandlerFunc // nil means 200
	messages []message
}

func newMerchant(t *testing.T) *merchant {
	t.Helper()
	m := &merchant{t: t, pool: dbtest.Pool(t, "webhooks")}
	m.service = webhooks.New(m.pool, slog.New(slog.DiscardHandler))
	account, err := ledger.New(m.pool).OpenAccount(t.Context(), "shop", 0)
	if err != nil {
		t.Fatal(err)
	}
	m.account = account.ID

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if err := webhooks.Verify(m.secret, r.Header, body, time.Now()); err != nil {
			t.Error(err)
		}
		m.mu.Lock()
		m.messages = append(m.messages, message{r.Header.Get("Webhook-Id"), string(body)})
		answer := m.answer
		m.mu.Unlock()
		if answer != nil {
			answer(w, r)
		}
	}))
	t.Cleanup(server.Close)
	if m.secret, err = m.service.Set(t.Context(), m.account, server.URL); err != nil {
		t.Fatal(err)
	}
	return m
}

func (m *merchant) setAnswer(answer http.HandlerFunc) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.answer = answer
}

func (m *merchant) enqueue(data any) {
	m.t.Helper()
	if err := pgx.BeginFunc(m.t.Context(), m.pool, func(tx pgx.Tx) error {
		return webhooks.Enqueue(m.t.Context(), tx, m.account, "test.event", data)
	}); err != nil {
		m.t.Fatal(err)
	}
}

func (m *merchant) update(set string, args ...any) {
	m.t.Helper()
	if _, err := m.pool.Exec(m.t.Context(),
		`UPDATE webhook_events SET `+set+` WHERE account_id = $1`, append([]any{m.account}, args...)...); err != nil {
		m.t.Fatal(err)
	}
}

func (m *merchant) sendNext(want bool) {
	m.t.Helper()
	found, err := m.service.SendNext(m.t.Context())
	if err != nil {
		m.t.Fatal(err)
	}
	if found != want {
		m.t.Fatalf("found a message to send: %v, want %v", found, want)
	}
}

func (m *merchant) state() (delivered bool, retryIn *time.Duration, lastError *string) {
	m.t.Helper()
	if err := m.pool.QueryRow(m.t.Context(), `
		SELECT delivered_at IS NOT NULL, next_attempt_at - now(), last_error
		FROM webhook_events WHERE account_id = $1`, m.account).Scan(&delivered, &retryIn, &lastError); err != nil {
		m.t.Fatal(err)
	}
	return delivered, retryIn, lastError
}

func TestSentAgainUntilAccepted(t *testing.T) {
	m := newMerchant(t)
	var followed bool
	elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed = true }))
	defer elsewhere.Close()

	m.enqueue("hello")
	for _, answer := range []http.HandlerFunc{
		func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) },
		func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, elsewhere.URL, http.StatusTemporaryRedirect)
		},
		func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, // hangs up
		func(w http.ResponseWriter, _ *http.Request) { // sends text PostgreSQL cannot store
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			fmt.Fprint(conn, "HTTP/1.1 200 OK\r\nbro\xff\x00ken: a\r\n\r\n")
			conn.Close()
		},
	} {
		m.setAnswer(answer)
		m.sendNext(true)
		if delivered, retryIn, lastError := m.state(); delivered || retryIn == nil || lastError == nil {
			t.Fatalf("after a failure: delivered %v, retry in %v, error %v", delivered, retryIn, lastError)
		}
		m.sendNext(false) // not due yet
		m.update("next_attempt_at = now()")
	}

	m.setAnswer(nil)
	m.sendNext(true)
	if delivered, retryIn, lastError := m.state(); !delivered || retryIn != nil || lastError != nil {
		t.Errorf("after success: delivered %v, retry in %v, error %v", delivered, retryIn, lastError)
	}
	m.sendNext(false)

	if len(m.messages) != 5 {
		t.Fatalf("merchant got %d messages, want 5", len(m.messages))
	}
	for _, got := range m.messages {
		if got != m.messages[0] {
			t.Errorf("a retry was different: %v and %v", got, m.messages[0])
		}
	}
	if followed {
		t.Error("the message was sent to an address the merchant never registered")
	}
}

func TestRetryDelay(t *testing.T) {
	m := newMerchant(t)
	m.setAnswer(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	m.enqueue("hello")
	for previous, longest := range map[int]time.Duration{
		0: time.Second, 3: 8 * time.Second, 11: 2048 * time.Second, 12: time.Hour, 500: time.Hour,
	} {
		m.update("next_attempt_at = now(), attempts = $2", previous)
		m.sendNext(true)
		// A little time passes between saving the retry and reading it here.
		if _, retryIn, _ := m.state(); retryIn == nil || *retryIn > longest || *retryIn < longest/2-time.Second/4 {
			t.Errorf("attempt %d: retry in %v, want between %v and %v", previous+1, retryIn, longest/2, longest)
		}
	}

	m.update("next_attempt_at = now(), created_at = now() - interval '4 days'")
	m.sendNext(true)
	if delivered, retryIn, lastError := m.state(); delivered || retryIn != nil || lastError == nil {
		t.Errorf("after 4 days: delivered %v, retry in %v, error %v; want it given up", delivered, retryIn, lastError)
	}
}

// Two workers share the same messages.
func TestEachMessageIsSentOnce(t *testing.T) {
	m := newMerchant(t)
	const count = 200
	for i := range count {
		m.enqueue(i)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	var workers sync.WaitGroup
	for range 2 {
		workers.Go(func() { webhooks.New(m.pool, slog.New(slog.DiscardHandler)).Run(ctx) })
	}
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		var left int
		if err := m.pool.QueryRow(ctx,
			`SELECT count(*) FROM webhook_events WHERE account_id = $1 AND delivered_at IS NULL`, m.account).Scan(&left); err != nil {
			t.Fatal(err)
		}
		if left == 0 {
			break
		}
	}
	stop()
	workers.Wait()

	times := map[string]int{}
	for _, got := range m.messages {
		times[got.id]++
	}
	if len(m.messages) != count || len(times) != count {
		t.Errorf("sent %d messages with %d different IDs, want %d of each", len(m.messages), len(times), count)
	}
}

func TestNothingIsSentIfTheChangeWasNotSaved(t *testing.T) {
	m := newMerchant(t)
	failed := errors.New("something else in the transaction failed")
	err := pgx.BeginFunc(t.Context(), m.pool, func(tx pgx.Tx) error {
		if err := webhooks.Enqueue(t.Context(), tx, m.account, "test.event", 1); err != nil {
			t.Error(err)
		}
		return failed
	})
	if !errors.Is(err, failed) {
		t.Fatal(err)
	}
	m.sendNext(false)
}

func TestSet(t *testing.T) {
	m := newMerchant(t)
	secret, err := m.service.Set(t.Context(), m.account, "http://127.0.0.1:1/new")
	if err != nil {
		t.Fatal(err)
	}
	if secret == m.secret {
		t.Error("the secret did not change")
	}
	var clearing int64
	if err := m.pool.QueryRow(t.Context(), `SELECT id FROM accounts WHERE code = 'bank_clearing'`).Scan(&clearing); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{-1, clearing} {
		if _, err := m.service.Set(t.Context(), id, "http://127.0.0.1:1"); !errors.Is(err, ledger.ErrAccountNotFound) {
			t.Errorf("account %d: got %v, want ErrAccountNotFound", id, err)
		}
	}
}
