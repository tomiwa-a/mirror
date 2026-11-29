package cli

import (
	"bufio"
	"errors"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/tomiwa-a/mirror/internal/dlq"
	"github.com/tomiwa-a/mirror/internal/observability"
	"github.com/tomiwa-a/mirror/internal/pipeline"
	"github.com/tomiwa-a/mirror/internal/sink"
)

func newReplayCmd() *cobra.Command {
	var configPath, sinkName, eventID string
	var all, yes bool

	cmd := &cobra.Command{
		Use:   "replay",
		Short: "Re-send dead-lettered events with their original ids",
		RunE: func(cmd *cobra.Command, args []string) error {
			if !all && eventID == "" {
				return errors.New("pass --all or --event-id")
			}
			cfg, err := loadConfig(configPath)
			if err != nil {
				return err
			}
			ctx := cmd.Context()
			out := cmd.OutOrStdout()

			store, err := dlq.Open(cfg.DLQ.Path)
			if err != nil {
				return err
			}
			defer store.Close()

			entries, err := store.List(ctx, sinkName)
			if err != nil {
				return err
			}
			if eventID != "" {
				entries = filter(entries, func(e dlq.Entry) bool { return e.Event.ID == eventID })
			}
			if len(entries) == 0 {
				fmt.Fprintln(out, "nothing to replay")
				return nil
			}

			if all && eventID == "" && !yes {
				fmt.Fprintf(out, "replay %d event(s)? [y/N] ", len(entries))
				answer, _ := bufio.NewReader(cmd.InOrStdin()).ReadString('\n')
				if strings.ToLower(strings.TrimSpace(answer)) != "y" {
					return errors.New("aborted")
				}
			}

			logger := observability.NewLogger(cfg.Log.Level, cfg.Log.Format, cmd.ErrOrStderr())
			targets, closeSinks, err := buildSinks(ctx, cfg, logger)
			if err != nil {
				return err
			}
			defer closeSinks()
			rt, err := buildRouter(cfg)
			if err != nil {
				return err
			}

			var sent, failed int
			for _, e := range entries {
				names := []string{e.Sink}
				if e.Sink == pipeline.Unrouted {
					// Re-route against the current config; it may now match several sinks.
					if names = rt.Match(e.Event.Type); len(names) == 0 {
						fmt.Fprintf(out, "skip %s: still no route for %s\n", e.Event.ID, e.Event.Type)
						failed++
						continue
					}
				}

				ok := true
				for _, name := range names {
					target, found := targets[name]
					if !found {
						fmt.Fprintf(out, "skip %s: sink %q is not configured\n", e.Event.ID, name)
						ok = false
						continue
					}
					if _, err := sink.Deliver(ctx, target.Sink, target.Retry, e.Event); err != nil {
						fmt.Fprintf(out, "fail %s -> %s: %v\n", e.Event.ID, name, err)
						ok = false
					}
				}
				if !ok {
					failed++
					continue
				}
				if err := store.Delete(ctx, e.Event.ID, e.Sink); err != nil {
					return err
				}
				sent++
			}

			fmt.Fprintf(out, "replayed %d, failed %d\n", sent, failed)
			if failed > 0 {
				return errors.New("some events could not be replayed")
			}
			return nil
		},
	}

	cmd.Flags().StringVarP(&configPath, "config", "c", "mirror.yaml", "config file")
	cmd.Flags().StringVar(&sinkName, "sink", "", "only replay events dead-lettered for this sink")
	cmd.Flags().StringVar(&eventID, "event-id", "", "only replay this event")
	cmd.Flags().BoolVar(&all, "all", false, "replay every matching event")
	cmd.Flags().BoolVar(&yes, "yes", false, "skip the confirmation prompt")
	return cmd
}

func filter[T any](items []T, keep func(T) bool) []T {
	var out []T
	for _, item := range items {
		if keep(item) {
			out = append(out, item)
		}
	}
	return out
}
