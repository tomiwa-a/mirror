package cli

import (
	"errors"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/tomiwa-a/mirror/internal/config"
	"github.com/tomiwa-a/mirror/internal/source/postgres"
)

const starterConfig = `version: "1"

source:
  postgres:
    dsn: "${DATABASE_URL}"
    slot: mirror_slot
    publication: mirror_pub
    tables: [public.mirror_outbox]
    start_at: now
  outbox:
    table: public.mirror_outbox

sinks:
  events:
    type: nats
    url: "${NATS_URL}"
    stream: EVENTS

routes:
  - match: { event_type: "*" }
    sink: events

dlq:
  path: ./mirror-dlq.db
`

func newInitCmd() *cobra.Command {
	var dsn string
	var configPath string
	var force bool

	cmd := &cobra.Command{
		Use:   "init",
		Short: "Create the outbox table and a starter config",
		RunE: func(cmd *cobra.Command, args []string) error {
			if dsn == "" {
				return errors.New("--dsn is required")
			}

			if _, err := os.Stat(configPath); err == nil && !force {
				return fmt.Errorf("%s already exists; pass --force to overwrite", configPath)
			} else if err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}

			ctx := cmd.Context()
			client, err := postgres.Connect(ctx, postgres.Config{
				DSN:         dsn,
				Publication: "mirror_pub",
				OutboxTable: "public.mirror_outbox",
				Columns:     config.DefaultColumns(),
			})
			if err != nil {
				return err
			}
			defer client.Close(ctx)

			if err := client.Init(ctx); err != nil {
				return err
			}
			if err := os.WriteFile(configPath, []byte(starterConfig), 0o600); err != nil {
				return err
			}

			out := cmd.OutOrStdout()
			fmt.Fprintln(out, "created public.mirror_outbox and publication mirror_pub")
			fmt.Fprintf(out, "wrote %s\n\n", configPath)
			fmt.Fprintf(out, "next:\n  export DATABASE_URL=... NATS_URL=...\n  mirror validate %s\n  mirror run --config %s --dry-run\n",
				configPath, configPath)
			return nil
		},
	}

	cmd.Flags().StringVar(&dsn, "dsn", "", "Postgres DSN")
	cmd.Flags().StringVar(&configPath, "config", "mirror.yaml", "config file to write")
	cmd.Flags().BoolVar(&force, "force", false, "overwrite an existing config")
	return cmd
}
