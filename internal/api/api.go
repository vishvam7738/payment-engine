// Package api is the HTTP interface to the payment engine.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/vishvam7738/payment-engine/internal/ledger"
	"github.com/vishvam7738/payment-engine/internal/metrics"
	"github.com/vishvam7738/payment-engine/internal/payments"
	"github.com/vishvam7738/payment-engine/internal/webhooks"
)

const (
	maxBodyBytes   = 64 << 10
	maxKeyLength   = 255
	maxTextLength  = 500
	requestTimeout = 10 * time.Second
)

type server struct {
	ledger   *ledger.Ledger
	payments *payments.Service
	webhooks *webhooks.Service
	log      *slog.Logger
}

// New returns a handler for every route.
func New(l *ledger.Ledger, p *payments.Service, w *webhooks.Service, log *slog.Logger) http.Handler {
	s := &server{ledger: l, payments: p, webhooks: w, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("POST /v1/accounts", s.handle(s.openAccount))
	mux.HandleFunc("GET /v1/accounts/{id}", s.handle(s.getAccount))
	mux.HandleFunc("PUT /v1/accounts/{id}/webhook", s.handle(s.setWebhook))
	mux.HandleFunc("POST /v1/payments", s.handle(s.createPayment))
	mux.HandleFunc("GET /v1/payments/{id}", s.handle(s.getPayment))
	mux.HandleFunc("POST /v1/payments/{id}/refunds", s.handle(s.createRefund))
	mux.HandleFunc("GET /v1/refunds/{id}", s.handle(s.getRefund))
	return mux
}

// apiError is a problem the caller is told about.
type apiError struct {
	status  int
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *apiError) Error() string { return e.Message }

func badRequest(format string, args ...any) error {
	return &apiError{http.StatusBadRequest, "invalid_request", fmt.Sprintf(format, args...)}
}

// statusWriter remembers the status code of the response.
type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(code int) {
	w.code = code
	w.ResponseWriter.WriteHeader(code)
}

// handle adds a time limit, measures the request and turns returned errors into
// JSON responses.
func (s *server) handle(h func(http.ResponseWriter, *http.Request) error) http.HandlerFunc {
	return func(rw http.ResponseWriter, r *http.Request) {
		start, w := time.Now(), &statusWriter{rw, http.StatusOK}
		defer func() {
			// The pattern, not the path: every payment ID would be a new series.
			metrics.HTTPSeconds.WithLabelValues(r.Pattern, strconv.Itoa(w.code)).Observe(time.Since(start).Seconds())
		}()
		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		defer cancel()

		err := h(w, r.WithContext(ctx))
		if err == nil {
			return
		}
		e := toAPIError(err)
		if e.status >= http.StatusInternalServerError {
			s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
		}
		writeJSON(w, e.status, map[string]*apiError{"error": e})
	}
}

func toAPIError(err error) *apiError {
	var e *apiError
	switch {
	case errors.As(err, &e):
		return e
	case errors.Is(err, ledger.ErrInvalidAmount):
		return &apiError{http.StatusBadRequest, "invalid_request", ledger.ErrInvalidAmount.Error()}
	case errors.Is(err, ledger.ErrSameAccount):
		return &apiError{http.StatusBadRequest, "invalid_request", "customer and merchant must be different accounts"}
	case errors.Is(err, ledger.ErrAccountNotFound):
		return &apiError{http.StatusNotFound, "account_not_found", "account not found"}
	case errors.Is(err, payments.ErrNotFound):
		return &apiError{http.StatusNotFound, "payment_not_found", "payment not found"}
	case errors.Is(err, payments.ErrRefundNotFound):
		return &apiError{http.StatusNotFound, "refund_not_found", "refund not found"}
	case errors.Is(err, payments.ErrKeyReused):
		return &apiError{http.StatusUnprocessableEntity, "idempotency_key_reused", payments.ErrKeyReused.Error()}
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return &apiError{http.StatusServiceUnavailable, "timeout", "took too long; retry with the same idempotency key"}
	default:
		return &apiError{http.StatusInternalServerError, "internal", "something went wrong; retry with the same idempotency key"}
	}
}

func (s *server) openAccount(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Name           string `json:"name"`
		OpeningBalance int64  `json:"opening_balance"` // paise
	}
	if err := readJSON(w, r, &req); err != nil {
		return err
	}
	if strings.TrimSpace(req.Name) == "" {
		return badRequest("name is required")
	}
	if err := checkText("name", req.Name); err != nil {
		return err
	}
	if req.OpeningBalance < 0 || req.OpeningBalance > ledger.MaxAmount {
		return badRequest("opening_balance must be between 0 and %d paise", ledger.MaxAmount)
	}
	account, err := s.ledger.OpenAccount(r.Context(), req.Name, req.OpeningBalance)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusCreated, account)
	return nil
}

func (s *server) getAccount(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	account, err := s.ledger.Account(r.Context(), id)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, account)
	return nil
}

func (s *server) setWebhook(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	var req struct {
		URL string `json:"url"`
	}
	if err := readJSON(w, r, &req); err != nil {
		return err
	}
	if err := checkText("url", req.URL); err != nil {
		return err
	}
	u, err := url.Parse(req.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return badRequest("url must be a full http or https address")
	}
	secret, err := s.webhooks.Set(r.Context(), id, req.URL)
	if err != nil {
		return err
	}
	// The only time the secret is shown.
	writeJSON(w, http.StatusOK, map[string]string{"url": req.URL, "secret": secret})
	return nil
}

func (s *server) createPayment(w http.ResponseWriter, r *http.Request) error {
	key := r.Header.Get("Idempotency-Key")
	if err := checkKey(key); err != nil {
		return err
	}
	var req payments.Request
	if err := readJSON(w, r, &req); err != nil {
		return err
	}
	if err := checkText("description", req.Description); err != nil {
		return err
	}

	payment, replayed, err := s.payments.Create(r.Context(), key, req)
	if err != nil {
		return err
	}
	writeResult(w, payment.Status, http.StatusPaymentRequired, replayed, payment)
	return nil
}

// writeResult answers a request to create a payment or refund. A retry gets the
// same one as it is now, and a header that marks it as a retry.
func writeResult(w http.ResponseWriter, status payments.Status, failedCode int, replayed bool, body any) {
	if replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	code := http.StatusAccepted // pending: the caller should check back
	switch status {
	case payments.StatusSucceeded:
		code = http.StatusOK
	case payments.StatusFailed:
		code = failedCode
	}
	writeJSON(w, code, body)
}

func (s *server) getPayment(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	payment, err := s.payments.Get(r.Context(), id)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, payment)
	return nil
}

func (s *server) createRefund(w http.ResponseWriter, r *http.Request) error {
	paymentID, err := pathID(r)
	if err != nil {
		return err
	}
	key := r.Header.Get("Idempotency-Key")
	if err := checkKey(key); err != nil {
		return err
	}
	var req struct {
		Amount int64  `json:"amount"` // paise
		Reason string `json:"reason"`
	}
	if err := readJSON(w, r, &req); err != nil {
		return err
	}
	if err := checkText("reason", req.Reason); err != nil {
		return err
	}

	refund, replayed, err := s.payments.CreateRefund(r.Context(), key,
		payments.RefundRequest{PaymentID: paymentID, Amount: req.Amount, Reason: req.Reason})
	if err != nil {
		return err
	}
	writeResult(w, refund.Status, http.StatusConflict, replayed, refund)
	return nil
}

func (s *server) getRefund(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	refund, err := s.payments.GetRefund(r.Context(), id)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, refund)
	return nil
}

func pathID(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		return 0, badRequest("id must be a number")
	}
	return id, nil
}

func checkKey(key string) error {
	if key == "" {
		return badRequest("Idempotency-Key header is required")
	}
	if len(key) > maxKeyLength {
		return badRequest("Idempotency-Key can be at most %d characters", maxKeyLength)
	}
	for _, c := range []byte(key) {
		if c < '!' || c > '~' {
			return badRequest("Idempotency-Key can only contain letters, digits and symbols")
		}
	}
	return nil
}

func checkText(field, text string) error {
	if len(text) > maxTextLength {
		return badRequest("%s can be at most %d bytes", field, maxTextLength)
	}
	if strings.ContainsRune(text, 0) { // PostgreSQL cannot store it
		return badRequest("%s contains an invalid character", field)
	}
	return nil
}

// readJSON rejects unknown fields, so a misspelled one is not silently ignored.
func readJSON(w http.ResponseWriter, r *http.Request, into any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		var wrongType *json.UnmarshalTypeError
		if errors.As(err, &wrongType) && wrongType.Type.String() == "int64" {
			return badRequest("%s must be a whole number", wrongType.Field)
		}
		return badRequest("invalid JSON body: %v", err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return badRequest("body must contain a single JSON object")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body) // the caller has gone if this fails
}
