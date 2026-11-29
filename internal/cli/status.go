package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/dlq"
	"github.com/tomiwa-a/mirror/internal/observability"
	"github.com/tomiwa-a/mirror/internal/source/postgres"
)

type runtimeStatus struct {
	Ready    bool                                `json:"ready"`
	Sinks    map[string]observability.SinkCounts `json:"sinks"`
	Lanes    int                                 `json:"lanes"`
	Buffered int                                 `json:"buffered"`
	Unrouted int64                               `json:"unrouted"`
}

func newStatusCmd() *cobra.Command {
	var configPath string

	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show the slot, dead-letter depth, and live counters",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(configPath)
			if err != nil {
				return err
			}
			ctx := cmd.Context()
			out := cmd.OutOrStdout()

			client, err := postgres.Connect(ctx, postgresConfig(cfg))
			if err != nil {
				return err
			}
			defer client.Close(ctx)

			stats, err := client.SlotStats(ctx)
			if err != nil {
				return err
			}
			printSlot(out, cfg.Source.Postgres.Slot, stats)

			store, err := dlq.Open(cfg.DLQ.Path)
			if err != nil {
				return err
			}
			defer store.Close()
			depth, err := store.Depth(ctx)
			if err != nil {
				return err
			}
			printDepth(out, depth)

			if rt, err := fetchRuntime(ctx, cfg.Metrics.Listen); err != nil {
				fmt.Fprintln(out, "runtime     not reachable (is mirror run up?)")
			} else {
				printRuntime(out, rt)
			}
			return nil
		},
	}
	cmd.Flags().StringVarP(&configPath, "config", "c", "mirror.yaml", "config file")
	return cmd
}

func printSlot(w io.Writer, name string, s postgres.SlotStats) {
	if !s.Exists {
		fmt.Fprintf(w, "slot        %s does not exist yet\n", name)
		return
	}
	behind := int64(s.CurrentLSN) - int64(s.ConfirmedFlush)
	fmt.Fprintf(w, "slot        %s active=%t wal_status=%s\n", name, s.Active, s.WALStatus)
	fmt.Fprintf(w, "position    confirmed %s, current %s (%s behind)\n",
		s.ConfirmedFlush, s.CurrentLSN, humanBytes(behind))
	fmt.Fprintf(w, "retained    %s of WAL held by the slot\n", humanBytes(s.RetainedBytes))
}

func printDepth(w io.Writer, depth map[string]int) {
	if len(depth) == 0 {
		fmt.Fprintln(w, "dlq         empty")
		return
	}
	names := make([]string, 0, len(depth))
	for name := range depth {
		names = append(names, name)
	}
	slices.Sort(names)

	parts := make([]string, len(names))
	for i, name := range names {
		parts[i] = fmt.Sprintf("%s=%d", name, depth[name])
	}
	fmt.Fprintf(w, "dlq         %s\n", strings.Join(parts, " "))
}

func printRuntime(w io.Writer, rt runtimeStatus) {
	fmt.Fprintf(w, "runtime     ready=%t lanes=%d buffered=%d unrouted=%d\n", rt.Ready, rt.Lanes, rt.Buffered, rt.Unrouted)
	names := make([]string, 0, len(rt.Sinks))
	for name := range rt.Sinks {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		fmt.Fprintf(w, "sink        %s published=%d failed=%d\n", name, rt.Sinks[name].Published, rt.Sinks[name].Failed)
	}
}

func fetchRuntime(ctx context.Context, listen string) (runtimeStatus, error) {
	host := listen
	if strings.HasPrefix(host, ":") {
		host = "localhost" + host
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+host+"/status", nil)
	if err != nil {
		return runtimeStatus{}, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return runtimeStatus{}, err
	}
	defer resp.Body.Close()

	var rt runtimeStatus
	err = json.NewDecoder(resp.Body).Decode(&rt)
	return rt, err
}
