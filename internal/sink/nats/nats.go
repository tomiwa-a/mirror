// Package nats publishes events to a JetStream stream.
package nats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
)

const ackTimeout = 5 * time.Second

type Config struct {
	Name            string
	URL             string
	User            string
	Password        string
	NKeySeed        string
	Stream          string
	SubjectPrefix   string
	DuplicateWindow time.Duration
}

type Sink struct {
	cfg Config
	nc  *nats.Conn
	js  jetstream.JetStream
}

func New(ctx context.Context, cfg Config, logger *slog.Logger) (*Sink, error) {
	opts := []nats.Option{nats.Name("mirror"), nats.MaxReconnects(-1)}
	if cfg.User != "" {
		opts = append(opts, nats.UserInfo(cfg.User, cfg.Password))
	}
	if cfg.NKeySeed != "" {
		kp, err := nkeys.FromSeed([]byte(cfg.NKeySeed))
		if err != nil {
			return nil, fmt.Errorf("nkey_seed: %w", err)
		}
		pub, err := kp.PublicKey()
		if err != nil {
			return nil, fmt.Errorf("nkey_seed: %w", err)
		}
		opts = append(opts, nats.Nkey(pub, kp.Sign))
	}
	nc, err := nats.Connect(cfg.URL, opts...)
	if err != nil {
		return nil, fmt.Errorf("connect %s: %w", cfg.URL, err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, err
	}

	s := &Sink{cfg: cfg, nc: nc, js: js}
	if err := s.ensureStream(ctx, logger); err != nil {
		nc.Close()
		return nil, err
	}
	return s, nil
}

func (s *Sink) Name() string { return s.cfg.Name }
func (s *Sink) Close()       { s.nc.Drain() }

// ensureStream creates the stream when absent. An existing stream is never
// rewritten, but a dedupe window shorter than configured is reported because
// it silently reintroduces duplicates after a long outage.
func (s *Sink) ensureStream(ctx context.Context, logger *slog.Logger) error {
	stream, err := s.js.Stream(ctx, s.cfg.Stream)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		_, err = s.js.CreateStream(ctx, jetstream.StreamConfig{
			Name:       s.cfg.Stream,
			Subjects:   []string{s.cfg.SubjectPrefix + ".>"},
			Storage:    jetstream.FileStorage,
			Duplicates: s.cfg.DuplicateWindow,
		})
		if err != nil {
			return fmt.Errorf("create stream %s: %w", s.cfg.Stream, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("look up stream %s: %w", s.cfg.Stream, err)
	}

	if got := stream.CachedInfo().Config.Duplicates; got < s.cfg.DuplicateWindow {
		logger.Warn("stream dedupe window is shorter than configured",
			"stream", s.cfg.Stream, "actual", got.String(), "configured", s.cfg.DuplicateWindow.String())
	}
	return nil
}

func (s *Sink) Check(ctx context.Context) error {
	if s.nc.Status() != nats.CONNECTED {
		return fmt.Errorf("nats is %s", s.nc.Status())
	}
	_, err := s.js.Stream(ctx, s.cfg.Stream)
	return err
}

func (s *Sink) Send(ctx context.Context, ev event.Event) error {
	msg, err := message(s.cfg.SubjectPrefix, ev)
	if err != nil {
		return sink.Permanent(err)
	}

	ctx, cancel := context.WithTimeout(ctx, ackTimeout)
	defer cancel()

	// A duplicate ack means the stream already has this id: that is success.
	_, err = s.js.PublishMsg(ctx, msg)
	return err
}

// message builds the stream message. Nats-Msg-Id is the event id, so a
// redelivery inside the stream's dedupe window is dropped by the server.
func message(prefix string, ev event.Event) (*nats.Msg, error) {
	if !validToken(ev.Type) {
		return nil, fmt.Errorf("event type %q is not a valid subject", ev.Type)
	}
	body, err := json.Marshal(ev)
	if err != nil {
		return nil, err
	}

	msg := nats.NewMsg(prefix + "." + ev.Type)
	msg.Data = body
	msg.Header.Set(jetstream.MsgIDHeader, ev.ID)
	msg.Header.Set("X-Mirror-Key", ev.Key)
	return msg, nil
}

func validToken(s string) bool {
	if s == "" || strings.ContainsAny(s, " \t\r\n*>") {
		return false
	}
	for _, part := range strings.Split(s, ".") {
		if part == "" {
			return false
		}
	}
	return true
}
