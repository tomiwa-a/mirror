// Package webhook delivers signed HTTP POSTs.
package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
)

const maxResponseBytes = 64 << 10

type Config struct {
	Name        string
	URL         string
	Secret      string
	Timeout     time.Duration
	Concurrency int
}

type Sink struct {
	cfg    Config
	client *http.Client
	limit  chan struct{}
	now    func() time.Time
}

func New(cfg Config) *Sink {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	return &Sink{
		cfg: cfg,
		client: &http.Client{
			Timeout: cfg.Timeout,
			// A redirect is a misconfigured endpoint, not something to chase.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		limit: make(chan struct{}, cfg.Concurrency),
		now:   time.Now,
	}
}

func (s *Sink) Name() string { return s.cfg.Name }

// Sign returns the v1 signature receivers verify: HMAC-SHA256 over "timestamp.body".
func Sign(secret, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp + "."))
	mac.Write(body)
	return "v1=" + hex.EncodeToString(mac.Sum(nil))
}

func (s *Sink) Send(ctx context.Context, ev event.Event) error {
	body, err := json.Marshal(ev)
	if err != nil {
		return sink.Permanent(err)
	}

	select {
	case s.limit <- struct{}{}:
		defer func() { <-s.limit }()
	case <-ctx.Done():
		return ctx.Err()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return sink.Permanent(err)
	}
	timestamp := strconv.FormatInt(s.now().Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Mirror-Event-Id", ev.ID)
	req.Header.Set("X-Mirror-Event-Type", ev.Type)
	req.Header.Set("X-Mirror-Timestamp", timestamp)
	req.Header.Set("X-Mirror-Signature", Sign(s.cfg.Secret, timestamp, body))

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBytes))

	return classify(resp.StatusCode)
}

// classify treats 2xx as delivered, 408/425/429 and 5xx as worth retrying, and
// every other status (including redirects) as a permanent rejection.
func classify(status int) error {
	switch {
	case status >= 200 && status < 300:
		return nil
	case status == http.StatusRequestTimeout, status == http.StatusTooEarly,
		status == http.StatusTooManyRequests, status >= 500:
		return fmt.Errorf("endpoint returned %d", status)
	default:
		return sink.Permanent(fmt.Errorf("endpoint returned %d", status))
	}
}
