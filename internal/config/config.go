package config

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Version    string          `yaml:"version"`
	Workers    int             `yaml:"workers"`
	Source     Source          `yaml:"source"`
	Sinks      map[string]Sink `yaml:"sinks"`
	Routes     []Route         `yaml:"routes"`
	Checkpoint Checkpoint      `yaml:"checkpoint"`
	DLQ        DLQ             `yaml:"dlq"`
	Metrics    Metrics         `yaml:"metrics"`
	Log        Log             `yaml:"log"`
}

type Source struct {
	Postgres Postgres `yaml:"postgres"`
	Outbox   Outbox   `yaml:"outbox"`
}

type Postgres struct {
	DSN         string   `yaml:"dsn"`
	Slot        string   `yaml:"slot"`
	Publication string   `yaml:"publication"`
	Tables      []string `yaml:"tables"`
	StartAt     string   `yaml:"start_at"`
}

type Outbox struct {
	Table   string            `yaml:"table"`
	Columns map[string]string `yaml:"columns"`
}

type Sink struct {
	Type            string `yaml:"type"`
	URL             string `yaml:"url"`
	User            string `yaml:"user"`
	Password        string `yaml:"password"`
	NKeySeed        string `yaml:"nkey_seed"`
	Stream          string `yaml:"stream"`
	SubjectPrefix   string `yaml:"subject_prefix"`
	DuplicateWindow string `yaml:"duplicate_window"`
	Secret          string `yaml:"secret"`
	Timeout         string `yaml:"timeout"`
	MaxAttempts     int    `yaml:"max_attempts"`
	Backoff         string `yaml:"backoff"`
	Concurrency     int    `yaml:"concurrency"`
}

type Route struct {
	Match Match  `yaml:"match"`
	Sink  string `yaml:"sink"`
}

type Match struct {
	EventType string `yaml:"event_type"`
}

type Checkpoint struct {
	Interval string `yaml:"interval"`
}

type DLQ struct {
	Path string `yaml:"path"`
}

type Metrics struct {
	Listen string `yaml:"listen"`
}

type Log struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

func DefaultColumns() map[string]string {
	return map[string]string{
		"id":           "id",
		"aggregate":    "aggregate",
		"aggregate_id": "aggregate_id",
		"event_type":   "event_type",
		"payload":      "payload",
		"created_at":   "created_at",
	}
}

var envPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

func Load(file string) (*Config, error) {
	raw, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}

	expanded, err := expandEnv(string(raw))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}

	cfg := new(Config)
	decoder := yaml.NewDecoder(strings.NewReader(expanded))
	decoder.KnownFields(true)
	if err := decoder.Decode(cfg); err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}

	cfg.applyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	return cfg, nil
}

func (c *Config) applyDefaults() {
	if c.Version == "" {
		c.Version = "1"
	}
	if c.Workers == 0 {
		c.Workers = 8
	}
	if c.Source.Postgres.StartAt == "" {
		c.Source.Postgres.StartAt = "now"
	}
	if c.Source.Outbox.Table == "" {
		c.Source.Outbox.Table = "public.mirror_outbox"
	}
	if len(c.Source.Outbox.Columns) == 0 {
		c.Source.Outbox.Columns = DefaultColumns()
	}
	if c.Checkpoint.Interval == "" {
		c.Checkpoint.Interval = "1s"
	}
	if c.Log.Level == "" {
		c.Log.Level = "info"
	}
	if c.Log.Format == "" {
		c.Log.Format = "json"
	}
	if c.Metrics.Listen == "" {
		c.Metrics.Listen = ":9090"
	}

	for name, sink := range c.Sinks {
		switch sink.Type {
		case "nats":
			if sink.SubjectPrefix == "" {
				sink.SubjectPrefix = "events"
			}
			if sink.DuplicateWindow == "" {
				sink.DuplicateWindow = "1h"
			}
		case "webhook":
			if sink.Timeout == "" {
				sink.Timeout = "10s"
			}
			if sink.MaxAttempts == 0 {
				sink.MaxAttempts = 8
			}
			if sink.Backoff == "" {
				sink.Backoff = "exponential"
			}
			if sink.Concurrency == 0 {
				sink.Concurrency = 4
			}
		}
		c.Sinks[name] = sink
	}
}

func expandEnv(s string) (string, error) {
	var missing []string

	out := envPattern.ReplaceAllStringFunc(s, func(match string) string {
		name := envPattern.FindStringSubmatch(match)[1]
		value, ok := os.LookupEnv(name)
		if !ok {
			missing = append(missing, name)
			return match
		}
		return value
	})

	if len(missing) == 0 {
		return out, nil
	}

	sort.Strings(missing)
	return "", fmt.Errorf("missing environment variables: %s", strings.Join(dedupe(missing), ", "))
}

func dedupe(values []string) []string {
	out := values[:0]
	for i, value := range values {
		if i == 0 || value != values[i-1] {
			out = append(out, value)
		}
	}
	return out
}
