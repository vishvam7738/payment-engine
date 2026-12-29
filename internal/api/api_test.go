package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vishvam7738/payment-engine/internal/api"
	"github.com/vishvam7738/payment-engine/internal/dbtest"
	"github.com/vishvam7738/payment-engine/internal/ledger"
	"github.com/vishvam7738/payment-engine/internal/payments"
	"github.com/vishvam7738/payment-engine/internal/webhooks"
)

type client struct {
	url      string
	pool     *pgxpool.Pool
	payments *payments.Service
}

// noStarter leaves everything pending, so each test decides what the bank says.
type noStarter struct{}

func (noStarter) StartPayment(context.Context, int64) error { return nil }
func (noStarter) StartRefund(context.Context, int64) error  { return nil }

func newClient(t *testing.T) *client {
	t.Helper()
	pool := dbtest.Pool(t, "api")
	l := ledger.New(pool)
	log := slog.New(slog.DiscardHandler)
	service := payments.New(pool, l, noStarter{}, log)
	server := httptest.NewServer(api.New(l, service, webhooks.New(pool, log), log))
	t.Cleanup(server.Close)
	return &client{url: server.URL, pool: pool, payments: service}
}

// approve finishes the payment in the response as if the bank had said yes.
func (c *client) approve(t *testing.T, res response) {
	t.Helper()
	if res.status != http.StatusAccepted {
		t.Errorf("got %d %s, want a pending payment with 202", res.status, res.body)
		return
	}
	if err := c.payments.Settle(t.Context(), decode[payments.Payment](t, res.body).ID, "bank-test"); err != nil {
		t.Error(err)
	}
}

type response struct {
	status   int
	replayed bool
	body     string
}

func (c *client) do(ctx context.Context, method, path, key, body string) (response, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.url+path, strings.NewReader(body))
	if err != nil {
		return response{}, err
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return response{}, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	return response{res.StatusCode, res.Header.Get("Idempotent-Replayed") == "true", string(data)}, err
}

func (c *client) pay(t *testing.T, key string, from, to, amount int64) response {
	t.Helper()
	res, err := c.do(t.Context(), "POST", "/v1/payments", key, payBody(from, to, amount))
	if err != nil {
		t.Errorf("pay: %v", err)
	}
	return res
}

func payBody(from, to, amount int64) string {
	return fmt.Sprintf(`{"customer_id":%d,"merchant_id":%d,"amount":%d,"description":"order"}`, from, to, amount)
}

func (c *client) open(t *testing.T, balance int64) int64 {
	t.Helper()
	res, err := c.do(t.Context(), "POST", "/v1/accounts", "", fmt.Sprintf(`{"name":"test","opening_balance":%d}`, balance))
	if err != nil || res.status != http.StatusCreated {
		t.Fatalf("open account: status %d, body %s, error %v", res.status, res.body, err)
	}
	return decode[ledger.Account](t, res.body).ID
}

func (c *client) wantBalance(t *testing.T, id, want int64) {
	t.Helper()
	res, err := c.do(t.Context(), "GET", fmt.Sprintf("/v1/accounts/%d", id), "", "")
	if err != nil {
		t.Fatal(err)
	}
	if got := decode[ledger.Account](t, res.body).Balance; got != want {
		t.Errorf("account %d has %d, want %d", id, got, want)
	}
}

func decode[T any](t *testing.T, body string) T {
	t.Helper()
	var v T
	if err := json.NewDecoder(bytes.NewBufferString(body)).Decode(&v); err != nil {
		t.Errorf("decode %q: %v", body, err)
	}
	return v
}

// newKey is unique across test runs, because the test database is kept.
var keyCounter atomic.Int64

func newKey() string {
	return fmt.Sprintf("test-%d-%d", time.Now().UnixNano(), keyCounter.Add(1))
}

// The week 2 goal: the same request sent 50 times at once charges once.
func TestSameRequest50TimesChargesOnce(t *testing.T) {
	c := newClient(t)
	customer, merchant, key := c.open(t, 100_000), c.open(t, 0), newKey()

	responses := make([]response, 50)
	var wg sync.WaitGroup
	for i := range responses {
		wg.Go(func() { responses[i] = c.pay(t, key, customer, merchant, 49_900) })
	}
	wg.Wait()

	firsts := 0
	for _, r := range responses {
		if r.status != http.StatusAccepted || r.body != responses[0].body {
			t.Fatalf("got %d %s, want the same 202 response every time", r.status, r.body)
		}
		if !r.replayed {
			firsts++
		}
	}
	if firsts != 1 {
		t.Errorf("%d responses were first-time charges, want 1", firsts)
	}
	c.wantBalance(t, customer, 50_100)
	c.wantBalance(t, merchant, 0)
	c.approve(t, responses[0])
	c.wantBalance(t, merchant, 49_900)

	if res := c.pay(t, key, customer, merchant, 49_900); res.status != http.StatusOK || !res.replayed {
		t.Errorf("retry after success got %d %s, want 200", res.status, res.body)
	}
	c.wantBalance(t, customer, 50_100)
}

func TestKeyCannotBeReusedForDifferentPayment(t *testing.T) {
	c := newClient(t)
	customer, merchant, other, key := c.open(t, 1_000), c.open(t, 0), c.open(t, 0), newKey()
	c.pay(t, key, customer, merchant, 100)

	for name, body := range map[string]string{
		"amount":      payBody(customer, merchant, 200),
		"merchant":    payBody(customer, other, 100),
		"description": strings.Replace(payBody(customer, merchant, 100), "order", "changed", 1),
	} {
		res, err := c.do(t.Context(), "POST", "/v1/payments", key, body)
		if err != nil || res.status != http.StatusUnprocessableEntity {
			t.Errorf("different %s: got %d %s, want 422", name, res.status, res.body)
		}
	}
	c.wantBalance(t, customer, 900)
}

// A failed payment is final. Retrying must not charge once money arrives.
func TestFailedPaymentStaysFailed(t *testing.T) {
	c := newClient(t)
	customer, merchant, rich, key := c.open(t, 50), c.open(t, 0), c.open(t, 1_000), newKey()

	first := c.pay(t, key, customer, merchant, 100)
	p := decode[payments.Payment](t, first.body)
	if first.status != http.StatusPaymentRequired || p.Status != payments.StatusFailed ||
		p.FailureReason == nil || *p.FailureReason != payments.ReasonInsufficientFunds {
		t.Fatalf("got %d %s, want a failed payment with 402", first.status, first.body)
	}

	c.approve(t, c.pay(t, newKey(), rich, customer, 1_000))
	retry := c.pay(t, key, customer, merchant, 100)
	if retry.status != first.status || retry.body != first.body || !retry.replayed {
		t.Errorf("retry got %d %s, want the first response again", retry.status, retry.body)
	}
	c.wantBalance(t, customer, 1_050)

	if res := c.pay(t, newKey(), customer, merchant, 100); res.status != http.StatusAccepted {
		t.Errorf("new key got %d %s, want 202", res.status, res.body)
	}
}

// The client gives up while the payment is stuck, then retries with the same key.
func TestRetryAfterTimeoutChargesOnce(t *testing.T) {
	c := newClient(t)
	customer, merchant, key := c.open(t, 1_000), c.open(t, 0), newKey()

	// Hold the customer's account so the first request cannot finish.
	tx, err := c.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(t.Context(), `SELECT 1 FROM accounts WHERE id = $1 FOR UPDATE`, customer); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if res, err := c.do(ctx, "POST", "/v1/payments", key, payBody(customer, merchant, 400)); err == nil {
		t.Fatalf("got %d %s, want a timeout", res.status, res.body)
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}

	for range 2 {
		if res := c.pay(t, key, customer, merchant, 400); res.status != http.StatusAccepted {
			t.Fatalf("retry got %d %s, want 202", res.status, res.body)
		}
	}
	c.wantBalance(t, customer, 600)
}

// Different payments between the same two accounts, in both directions.
func TestParallelPaymentsDoNotDeadlock(t *testing.T) {
	c := newClient(t)
	a, b := c.open(t, 100_000), c.open(t, 100_000)

	jobs := make(chan int)
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for i := range jobs {
				if t.Failed() {
					continue
				}
				from, to := a, b
				if i%2 == 1 {
					from, to = b, a
				}
				c.approve(t, c.pay(t, newKey(), from, to, 10))
			}
		})
	}
	for i := range 300 {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	c.wantBalance(t, a, 100_000)
	c.wantBalance(t, b, 100_000)
}

func TestBadPaymentRequests(t *testing.T) {
	c := newClient(t)
	customer, merchant := c.open(t, 1_000), c.open(t, 0)
	var clearing int64
	if err := c.pool.QueryRow(t.Context(), `SELECT id FROM accounts WHERE code = 'bank_clearing'`).Scan(&clearing); err != nil {
		t.Fatal(err)
	}
	valid := payBody(customer, merchant, 100)

	tests := []struct {
		name, key, body string
		want            int
	}{
		{"no key", "", valid, 400},
		{"key too long", strings.Repeat("k", 256), valid, 400},
		{"key with a space", "a b", valid, 400},
		{"not JSON", newKey(), "hello", 400},
		{"two objects", newKey(), valid + valid, 400},
		{"unknown field", newKey(), `{"amout":100}`, 400},
		{"decimal amount", newKey(), strings.Replace(valid, ":100,", ":10.5,", 1), 400},
		{"zero amount", newKey(), payBody(customer, merchant, 0), 400},
		{"negative amount", newKey(), payBody(customer, merchant, -100), 400},
		{"huge amount", newKey(), payBody(customer, merchant, ledger.MaxAmount+1), 400},
		{"same account", newKey(), payBody(customer, customer, 100), 400},
		{"unknown customer", newKey(), payBody(-1, merchant, 100), 404},
		{"unknown merchant", newKey(), payBody(customer, -1, 100), 404},
		{"paying from the clearing account", newKey(), payBody(clearing, merchant, 100), 404},
		{"null character", newKey(), strings.Replace(valid, "order", `a\u0000b`, 1), 400},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := c.do(t.Context(), "POST", "/v1/payments", tt.key, tt.body)
			if err != nil {
				t.Fatal(err)
			}
			if res.status != tt.want || !strings.Contains(res.body, `"error"`) {
				t.Errorf("got %d %s, want %d with an error", res.status, res.body, tt.want)
			}
		})
	}
	c.wantBalance(t, customer, 1_000)
	c.wantBalance(t, merchant, 0)
}

func TestGetPayment(t *testing.T) {
	c := newClient(t)
	created := c.pay(t, newKey(), c.open(t, 500), c.open(t, 0), 200)
	id := decode[payments.Payment](t, created.body).ID

	for path, want := range map[string]int{
		fmt.Sprintf("/v1/payments/%d", id): 200,
		"/v1/payments/-1":                  404,
		"/v1/payments/abc":                 400,
	} {
		res, err := c.do(t.Context(), "GET", path, "", "")
		if err != nil || res.status != want {
			t.Errorf("GET %s: got %d %s, want %d", path, res.status, res.body, want)
		}
		if want == 200 && res.body != created.body {
			t.Errorf("got %s, want %s", res.body, created.body)
		}
	}
}

func (c *client) refund(t *testing.T, key string, paymentID, amount int64) response {
	t.Helper()
	res, err := c.do(t.Context(), "POST", fmt.Sprintf("/v1/payments/%d/refunds", paymentID), key,
		fmt.Sprintf(`{"amount":%d,"reason":"damaged"}`, amount))
	if err != nil {
		t.Errorf("refund: %v", err)
	}
	return res
}

func TestRefund(t *testing.T) {
	c := newClient(t)
	customer, merchant, key := c.open(t, 1_000), c.open(t, 0), newKey()
	paid := c.pay(t, newKey(), customer, merchant, 400)
	c.approve(t, paid)
	paymentID := decode[payments.Payment](t, paid.body).ID

	created := c.refund(t, key, paymentID, 300)
	r := decode[payments.Refund](t, created.body)
	if created.status != http.StatusAccepted || created.replayed || r.Amount != 300 ||
		r.PaymentID != paymentID || r.Reason != "damaged" || r.Status != payments.StatusPending {
		t.Fatalf("got %d %s, want a pending refund with 202", created.status, created.body)
	}
	if res := c.refund(t, key, paymentID, 300); res.body != created.body || !res.replayed {
		t.Errorf("retry got %d %s, want the first response again", res.status, res.body)
	}
	if err := c.payments.SettleRefund(t.Context(), r.ID, "bank-test"); err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		name, key         string
		paymentID, amount int64
		want              int
		text              string
	}{
		{"retry after success", key, paymentID, 300, 200, `"succeeded"`},
		{"same key, other amount", key, paymentID, 100, 422, "idempotency_key_reused"},
		{"more than is left", newKey(), paymentID, 101, 409, payments.ReasonExceedsPayment},
		{"what is left", newKey(), paymentID, 100, 202, `"pending"`},
		{"zero", newKey(), paymentID, 0, 400, "invalid_request"},
		{"negative", newKey(), paymentID, -5, 400, "invalid_request"},
		{"no key", "", paymentID, 1, 400, "Idempotency-Key"},
		{"unknown payment", newKey(), -1, 1, 404, "payment_not_found"},
	} {
		if res := c.refund(t, tt.key, tt.paymentID, tt.amount); res.status != tt.want || !strings.Contains(res.body, tt.text) {
			t.Errorf("%s: got %d %s, want %d with %s", tt.name, res.status, res.body, tt.want, tt.text)
		}
	}
	c.wantBalance(t, customer, 900)
	c.wantBalance(t, merchant, 0)

	for path, want := range map[string]string{
		fmt.Sprintf("/v1/refunds/%d", r.ID):       `"succeeded"`,
		fmt.Sprintf("/v1/payments/%d", paymentID): `"refunded_amount":400`,
		"/v1/refunds/-1":                          "refund_not_found",
	} {
		if res, err := c.do(t.Context(), "GET", path, "", ""); err != nil || !strings.Contains(res.body, want) {
			t.Errorf("GET %s: got %d %s, want %s", path, res.status, res.body, want)
		}
	}
}

func TestSetWebhook(t *testing.T) {
	c := newClient(t)
	merchant := c.open(t, 0)
	for _, tt := range []struct {
		account   int64
		url, want string
		status    int
	}{
		{merchant, "https://shop.example/hooks", `"secret":"whsec_`, 200},
		{merchant, "", "url must be", 400},
		{merchant, "shop.example/hooks", "url must be", 400},
		{merchant, "ftp://shop.example", "url must be", 400},
		{merchant, "https://", "url must be", 400},
		{merchant, "https://shop.example/" + strings.Repeat("a", 500), "at most", 400},
		{-1, "https://shop.example", "account_not_found", 404},
	} {
		res, err := c.do(t.Context(), "PUT", fmt.Sprintf("/v1/accounts/%d/webhook", tt.account), "", fmt.Sprintf(`{"url":%q}`, tt.url))
		if err != nil || res.status != tt.status || !strings.Contains(res.body, tt.want) {
			t.Errorf("%q: got %d %s, want %d with %s", tt.url, res.status, res.body, tt.status, tt.want)
		}
	}
}

func TestMetricsUseRoutesNotPaths(t *testing.T) {
	c := newClient(t)
	for _, path := range []string{"/v1/payments/-1", "/v1/payments/-2"} {
		if _, err := c.do(t.Context(), "GET", path, "", ""); err != nil {
			t.Fatal(err)
		}
	}
	res, err := c.do(t.Context(), "GET", "/metrics", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(res.body, `engine_http_request_seconds_count{code="404",route="GET /v1/payments/{id}"}`) {
		t.Error("the route was not measured")
	}
	if strings.Contains(res.body, "/v1/payments/-1") {
		t.Error("a payment ID is part of a metric, so every payment would add a new one")
	}
}
