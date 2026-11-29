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
	Outbox Outbox `yaml:"outbox"`
	// Exactly one key naming a source type, holding that source's own settings.
	Types map[string]map[string]any `yaml:",inline"`
}

// Kind returns the configured source type and its raw settings.
func (s Source) Kind() (string, map[string]any, bool) {
	if len(s.Types) != 1 {
		return "", nil, false
	}
	for kind, settings := range s.Types {
		return kind, settings, true
	}
	return "", nil, false
}

type Outbox struct {
	Table   string            `yaml:"table"` // empty means the source's default
	Columns map[string]string `yaml:"columns"`
}

// Sink holds the keys every sink shares. Everything else is the sink's own
// settings, kept raw and validated by the sink itself.
type Sink struct {
	Type        string         `yaml:"type"`
	MaxAttempts int            `yaml:"max_attempts"`
	BackoffBase string         `yaml:"backoff_base"`
	BackoffMax  string         `yaml:"backoff_max"`
	Concurrency int            `yaml:"concurrency"`
	BatchSize   int            `yaml:"batch_size"`
	FlushEvery  string         `yaml:"flush_interval"`
	Settings    map[string]any `yaml:",inline"`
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
	// Path is the file sources that keep their own position write to.
	Path string `yaml:"path"`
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
	if len(c.Source.Outbox.Columns) == 0 {
		c.Source.Outbox.Columns = DefaultColumns()
	}
	if c.Checkpoint.Interval == "" {
		c.Checkpoint.Interval = "1s"
	}
	if c.Checkpoint.Path == "" {
		c.Checkpoint.Path = "./mirror-checkpoint.db"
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
