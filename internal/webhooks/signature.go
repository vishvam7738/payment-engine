package webhooks

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	headerID        = "Webhook-Id"
	headerTimestamp = "Webhook-Timestamp"
	headerSignature = "Webhook-Signature"

	secretPrefix = "whsec_"
	// maxClockGap is how old a message can be. It stops someone who recorded a
	// real message from sending it again later.
	maxClockGap = 5 * time.Minute
)

// ErrBadSignature means the message did not come from us, was changed on the
// way, or is too old.
var ErrBadSignature = errors.New("webhook signature is not valid")

func newSecret() string {
	key := make([]byte, 32)
	rand.Read(key) // never fails: the program stops if there is no randomness
	return secretPrefix + base64.StdEncoding.EncodeToString(key)
}

// sign covers the ID and the time as well as the body, so none of them can be
// changed without breaking the signature.
func sign(secret, id, timestamp string, body []byte) (string, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, secretPrefix))
	if err != nil {
		return "", fmt.Errorf("decode webhook secret: %w", err)
	}
	mac := hmac.New(sha256.New, key)
	fmt.Fprintf(mac, "%s.%s.", id, timestamp)
	mac.Write(body)
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil)), nil
}

// Verify is what a merchant runs on every message before trusting it.
func Verify(secret string, header http.Header, body []byte, now time.Time) error {
	timestamp := header.Get(headerTimestamp)
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return ErrBadSignature
	}
	if now.Sub(time.Unix(seconds, 0)).Abs() > maxClockGap {
		return ErrBadSignature
	}
	want, err := sign(secret, header.Get(headerID), timestamp, body)
	if err != nil {
		return err
	}
	// There can be several signatures while a secret is being replaced.
	for _, got := range strings.Fields(header.Get(headerSignature)) {
		// Takes the same time wherever the first difference is, so timing it
		// does not help anyone guess the signature.
		if hmac.Equal([]byte(got), []byte(want)) {
			return nil
		}
	}
	return ErrBadSignature
}
