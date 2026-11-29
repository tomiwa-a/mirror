package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/tomiwa-a/mirror/internal/event"
	"github.com/tomiwa-a/mirror/internal/failpoint"
)

// ErrDecode marks a protocol or mapping failure. Reconnecting cannot fix it.
var ErrDecode = errors.New("decode failure")

const defaultStatusInterval = 10 * time.Second

// Handler receives decoded events. Commit marks a transaction boundary and Ack
// reports the highest LSN that is safe to confirm to Postgres.
type Handler interface {
	Submit(ctx context.Context, ev event.Event) error
	Commit(lsn uint64)
	Ack() uint64
}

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

func (r *Reader) statusInterval() time.Duration {
	if d := r.client.cfg.StatusInterval; d > 0 {
		return d
	}
	return defaultStatusInterval
}

func (r *Reader) Stream(ctx context.Context, start pglogrepl.LSN, h Handler) error {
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

	lastStatus := time.Now()
	for ctx.Err() == nil {
		if time.Since(lastStatus) >= r.statusInterval() {
			if err := r.sendStatus(ctx, repl, ackOf(h, start)); err != nil {
				return err
			}
			lastStatus = time.Now()
		}

		sent, err := r.receive(ctx, repl, h, start)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			return err
		}
		if sent {
			lastStatus = time.Now()
		}
	}

	finalCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	ack := ackOf(h, start)
	if err := r.sendStatus(finalCtx, repl, ack); err != nil {
		r.logger.Warn("final status update failed", "error", err)
		return nil
	}
	r.logger.Info("stopped", "acknowledged", ack.String())
	return nil
}

// receive handles one message and reports whether it sent a status update.
func (r *Reader) receive(ctx context.Context, repl *pgconn.PgConn, h Handler, start pglogrepl.LSN) (bool, error) {
	recvCtx, cancel := context.WithTimeout(ctx, r.statusInterval())
	raw, err := repl.ReceiveMessage(recvCtx)
	cancel()
	if err != nil {
		if pgconn.Timeout(err) && ctx.Err() == nil {
			return false, nil
		}
		return false, fmt.Errorf("receive: %w", err)
	}

	msg, ok := raw.(*pgproto3.CopyData)
	if !ok || len(msg.Data) == 0 {
		return false, nil
	}

	switch msg.Data[0] {
	case pglogrepl.PrimaryKeepaliveMessageByteID:
		keepalive, err := pglogrepl.ParsePrimaryKeepaliveMessage(msg.Data[1:])
		if err != nil {
			return false, err
		}
		if keepalive.ReplyRequested {
			return true, r.sendStatus(ctx, repl, ackOf(h, start))
		}

	case pglogrepl.XLogDataByteID:
		xld, err := pglogrepl.ParseXLogData(msg.Data[1:])
		if err != nil {
			return false, err
		}
		result, err := r.decoder.Decode(xld.WALData, xld.WALStart)
		if err != nil {
			return false, fmt.Errorf("decode at %s: %w: %w", xld.WALStart, ErrDecode, err)
		}
		if result.Event != nil {
			if err := h.Submit(ctx, *result.Event); err != nil {
				return false, err
			}
			failpoint.Hit(failpoint.MidTransaction)
		}
		if result.Committed {
			h.Commit(uint64(result.CommitLSN))
		}
	}
	return false, nil
}

func ackOf(h Handler, start pglogrepl.LSN) pglogrepl.LSN {
	return max(start, pglogrepl.LSN(h.Ack()))
}

func (r *Reader) sendStatus(ctx context.Context, repl *pgconn.PgConn, lsn pglogrepl.LSN) error {
	if err := pglogrepl.SendStandbyStatusUpdate(ctx, repl,
		pglogrepl.StandbyStatusUpdate{WALWritePosition: lsn}); err != nil {
		return fmt.Errorf("send status: %w", err)
	}
	return nil
}
