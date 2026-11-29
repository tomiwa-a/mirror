package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/tomiwa-a/mirror/internal/event"
)

const standbyInterval = 10 * time.Second

type Reader struct {
	client  *Client
	decoder *Decoder
	logger  *slog.Logger
}

func NewReader(client *Client, decoder *Decoder, logger *slog.Logger) *Reader {
	if logger == nil {
		logger = slog.Default()
	}
	return &Reader{client: client, decoder: decoder, logger: logger}
}

func (r *Reader) Stream(ctx context.Context, start pglogrepl.LSN, emit func(event.Event) error) error {
	repl, err := r.client.replication(ctx)
	if err != nil {
		return err
	}

	pluginArgs := []string{
		"proto_version '1'",
		"publication_names " + quoteLiteral(r.client.cfg.Publication),
	}
	if err := pglogrepl.StartReplication(ctx, repl, r.client.cfg.Slot, start,
		pglogrepl.StartReplicationOptions{PluginArgs: pluginArgs}); err != nil {
		return fmt.Errorf("start replication: %w", err)
	}

	r.logger.Info("streaming", "slot", r.client.cfg.Slot, "lsn", start.String())

	ack := start
	lastStatus := time.Now()

	for {
		if time.Since(lastStatus) >= standbyInterval {
			if err := r.sendStatus(ctx, repl, ack); err != nil {
				return err
			}
			lastStatus = time.Now()
		}

		recvCtx, cancel := context.WithTimeout(ctx, standbyInterval)
		raw, err := repl.ReceiveMessage(recvCtx)
		cancel()

		if err != nil {
			if pgconn.Timeout(err) {
				continue
			}
			if ctx.Err() != nil {
				break
			}
			return fmt.Errorf("receive: %w", err)
		}

		copyData, ok := raw.(*pgproto3.CopyData)
		if !ok || len(copyData.Data) == 0 {
			continue
		}

		switch copyData.Data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			keepalive, err := pglogrepl.ParsePrimaryKeepaliveMessage(copyData.Data[1:])
			if err != nil {
				return err
			}
			if keepalive.ReplyRequested {
				if err := r.sendStatus(ctx, repl, ack); err != nil {
					return err
				}
				lastStatus = time.Now()
			}

		case pglogrepl.XLogDataByteID:
			xld, err := pglogrepl.ParseXLogData(copyData.Data[1:])
			if err != nil {
				return err
			}

			result, err := r.decoder.Decode(xld.WALData, xld.WALStart)
			if err != nil {
				return fmt.Errorf("decode at %s: %w", xld.WALStart, err)
			}
			if result.Event != nil {
				if err := emit(*result.Event); err != nil {
					return err
				}
			}
			if result.Committed {
				ack = result.CommitLSN
			}
		}
	}

	finalCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	if err := r.sendStatus(finalCtx, repl, ack); err != nil {
		r.logger.Warn("final status update failed", "error", err)
		return nil
	}
	r.logger.Info("stopped", "acknowledged", ack.String())
	return nil
}

func (r *Reader) sendStatus(ctx context.Context, repl *pgconn.PgConn, lsn pglogrepl.LSN) error {
	if err := pglogrepl.SendStandbyStatusUpdate(ctx, repl,
		pglogrepl.StandbyStatusUpdate{WALWritePosition: lsn}); err != nil {
		return fmt.Errorf("send status: %w", err)
	}
	return nil
}
