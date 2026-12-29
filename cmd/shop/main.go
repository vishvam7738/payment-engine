// Command shop plays the part of a merchant. It receives webhooks, checks their
// signatures and prints them.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/vishvam7738/payment-engine/internal/webhooks"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8087", "address to listen on")
	flag.Parse()
	s := &shop{secret: os.Getenv("WEBHOOK_SECRET"), seen: map[string]bool{}}
	if s.secret == "" {
		log.Fatal("set WEBHOOK_SECRET to the secret the API returned")
	}
	server := &http.Server{Addr: *addr, Handler: s, ReadTimeout: 10 * time.Second}
	log.Fatal(server.ListenAndServe())
}

type shop struct {
	secret string
	mu     sync.Mutex
	seen   map[string]bool // a real shop would keep this in its database
}

func (s *shop) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		http.Error(w, "cannot read the body", http.StatusBadRequest)
		return
	}
	if err := webhooks.Verify(s.secret, r.Header, body, time.Now()); err != nil {
		fmt.Println("REJECTED:", err)
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	var event struct {
		Type string
		Data struct {
			ID            int64
			Amount        int64
			FailureReason string `json:"failure_reason"`
		}
	}
	if err := json.Unmarshal(body, &event); err != nil {
		http.Error(w, "cannot read the event", http.StatusBadRequest)
		return
	}

	// The same message can arrive twice, for example if our answer got lost.
	id := r.Header.Get("Webhook-Id")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seen[id] {
		return
	}
	s.seen[id] = true
	fmt.Printf("%-18s #%d  %d paise  %s\n", event.Type, event.Data.ID, event.Data.Amount, event.Data.FailureReason)
}
