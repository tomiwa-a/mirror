// Package kafka publishes events to a Kafka topic. It speaks the Kafka
// protocol, so it also covers Redpanda, Confluent, AWS MSK and Azure Event Hubs.
package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/sink"
)

type Sink struct {
	name    string
	topic   string
	timeout time.Duration
	client  *kgo.Client
}

func newSink(name string, cfg settings) (*Sink, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID),
		// All in-sync replicas ack, and with franz-go's default idempotent
		// producer, retries within a session neither duplicate nor reorder.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.DefaultProduceTopic(cfg.Topic),
	}

	if cfg.TLS.Enabled {
		tlsCfg, err := cfg.TLS.config()
		if err != nil {
			return nil, err
		}
		opts = append(opts, kgo.DialTLSConfig(tlsCfg))
	}
	if mech, err := cfg.SASL.mechanism(); err != nil {
		return nil, err
	} else if mech != nil {
		opts = append(opts, kgo.SASL(mech))
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	return &Sink{name: name, topic: cfg.Topic, timeout: cfg.Timeout, client: client}, nil
}

func (s *Sink) Name() string { return s.name }
func (s *Sink) Close()       { s.client.Close() }

// Check verifies the brokers answer, the credentials work, and the topic
// exists. Topics are never created on the fly: a typo should fail loudly.
func (s *Sink) Check(ctx context.Context) error {
	details, err := kadm.NewClient(s.client).ListTopics(ctx, s.topic)
	if err != nil {
		return fmt.Errorf("list topics: %w", err)
	}
	detail, ok := details[s.topic]
	if !ok || errors.Is(detail.Err, kerr.UnknownTopicOrPartition) {
		return fmt.Errorf("topic %q does not exist", s.topic)
	}
	return detail.Err
}

func (s *Sink) Send(ctx context.Context, ev event.Event) error {
	body, err := json.Marshal(ev)
	if err != nil {
		return sink.Permanent(err)
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// The key is the ordering lane, so a lane always lands on one partition.
	err = s.client.ProduceSync(ctx, &kgo.Record{
		Key:   []byte(ev.Key),
		Value: body,
		Headers: []kgo.RecordHeader{
			{Key: "event-id", Value: []byte(ev.ID)},
			{Key: "event-type", Value: []byte(ev.Type)},
		},
	}).FirstErr()
	return classify(err)
}

// A missing topic or broker outage stays retryable: once the operator fixes it,
// the event still lands.
func classify(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, kerr.MessageTooLarge),
		errors.Is(err, kerr.InvalidTopicException),
		errors.Is(err, kerr.TopicAuthorizationFailed),
		errors.Is(err, kerr.ClusterAuthorizationFailed):
		return sink.Permanent(err)
	default:
		return err
	}
}

func (t tlsSettings) config() (*tls.Config, error) {
	cfg := &tls.Config{InsecureSkipVerify: t.InsecureSkipVerify, MinVersion: tls.VersionTLS12} //nolint:gosec // opt-in, for test clusters
	if t.CAFile == "" {
		return cfg, nil
	}
	pem, err := os.ReadFile(t.CAFile)
	if err != nil {
		return nil, fmt.Errorf("tls.ca_file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("tls.ca_file: no certificates found")
	}
	cfg.RootCAs = pool
	return cfg, nil
}

func (s saslSettings) mechanism() (sasl.Mechanism, error) {
	switch s.Mechanism {
	case "":
		return nil, nil
	case "plain":
		return plain.Auth{User: s.User, Pass: s.Password}.AsMechanism(), nil
	case "scram-sha-256":
		return scram.Auth{User: s.User, Pass: s.Password}.AsSha256Mechanism(), nil
	case "scram-sha-512":
		return scram.Auth{User: s.User, Pass: s.Password}.AsSha512Mechanism(), nil
	}
	return nil, fmt.Errorf("sasl.mechanism %q is not supported", s.Mechanism)
}
