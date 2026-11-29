package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/observability"
	"github.com/tomiwa-a/mirror/internal/sink"
)

func newSinkCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "sink", Short: "Work with configured sinks"}
	cmd.AddCommand(newSinkTestCmd(), newSinkSetupCmd())
	return cmd
}

func newSinkTestCmd() *cobra.Command {
	var configPath string
	var send bool

	cmd := &cobra.Command{
		Use:   "test <sink>",
		Short: "Check a sink's connection and credentials before going live",
		Long: `Connects to the named sink and, where the sink supports it, checks that the
destination exists and the credentials work. Nothing is published.

With --send it also publishes one clearly marked probe event (type
mirror.probe), which real consumers of that destination will see.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig(configPath)
			if err != nil {
				return err
			}
			name := args[0]
			sc, ok := cfg.Sinks[name]
			if !ok {
				return fmt.Errorf("no sink named %q in %s", name, configPath)
			}
			reg, err := sink.Lookup(sc.Type)
			if err != nil {
				return err
			}

			ctx, cancel := context.WithTimeout(cmd.Context(), 30*time.Second)
			defer cancel()
			out := cmd.OutOrStdout()

			logger := observability.NewLogger(cfg.Log.Level, cfg.Log.Format, cmd.ErrOrStderr())
			s, err := reg.New(ctx, specFor(name, sc, logger))
			if err != nil {
				return fmt.Errorf("connect: %w", err)
			}
			if c, ok := s.(sink.Closer); ok {
				defer c.Close()
			}
			fmt.Fprintf(out, "connected  %s (%s)\n", name, sc.Type)

			if checker, ok := s.(sink.Checker); ok {
				if err := checker.Check(ctx); err != nil {
					return fmt.Errorf("check: %w", err)
				}
				fmt.Fprintln(out, "check      destination reachable, credentials accepted")
			} else {
				fmt.Fprintf(out, "check      %s has no connectivity check; use --send to verify end to end\n", sc.Type)
			}

			if !send {
				return nil
			}
			probe := probeEvent()
			if err := s.Send(ctx, probe); err != nil {
				return fmt.Errorf("send: %w", err)
			}
			fmt.Fprintf(out, "send       probe %s delivered\n", probe.ID)
			return nil
		},
	}

	cmd.Flags().StringVarP(&configPath, "config", "c", "mirror.yaml", "config file")
	cmd.Flags().BoolVar(&send, "send", false, "also publish one marked probe event")
	return cmd
}

func probeEvent() event.Event {
	now := time.Now().UTC()
	payload, _ := json.Marshal(map[string]any{"probe": true, "sent_at": now.Format(time.RFC3339)})
	return event.Event{
		ID:          event.NewID("probe", now.Format(time.RFC3339Nano)),
		Version:     event.Version,
		Source:      "mirror",
		Op:          event.OpInsert,
		Key:         event.Key("mirror", "probe"),
		Aggregate:   "mirror",
		AggregateID: "probe",
		Type:        "mirror.probe",
		Payload:     payload,
		OccurredAt:  now,
	}
}

func newSinkSetupCmd() *cobra.Command {
	var configPath string

	cmd := &cobra.Command{
		Use:   "setup <sink>",
		Short: "Create what a sink needs in its destination, such as a table",
		Long: `Prepares the destination for sinks that need it (ClickHouse creates its table).
Safe to run again: nothing that already exists is changed.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig(configPath)
			if err != nil {
				return err
			}
			name := args[0]
			sc, ok := cfg.Sinks[name]
			if !ok {
				return fmt.Errorf("no sink named %q in %s", name, configPath)
			}
			reg, err := sink.Lookup(sc.Type)
			if err != nil {
				return err
			}

			ctx, cancel := context.WithTimeout(cmd.Context(), 30*time.Second)
			defer cancel()

			logger := observability.NewLogger(cfg.Log.Level, cfg.Log.Format, cmd.ErrOrStderr())
			s, err := reg.New(ctx, specFor(name, sc, logger))
			if err != nil {
				return fmt.Errorf("connect: %w", err)
			}
			if c, ok := s.(sink.Closer); ok {
				defer c.Close()
			}
			setuper, ok := s.(sink.Setuper)
			if !ok {
				return fmt.Errorf("%s sinks need no setup", sc.Type)
			}
			statement, err := setuper.Setup(ctx)
			if err != nil {
				return fmt.Errorf("setup: %w", err)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "ready      %s\n\n%s\n", name, statement)
			return nil
		},
	}
	cmd.Flags().StringVarP(&configPath, "config", "c", "mirror.yaml", "path to the config file")
	return cmd
}
