package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/conduitsync/conduit/internal/connector"
)

// position is the persisted CDC cursor.
type position struct {
	LSN string `json:"lsn"`
}

func encodePosition(l pglogrepl.LSN) json.RawMessage {
	b, _ := json.Marshal(position{LSN: l.String()})
	return b
}

func decodePosition(raw json.RawMessage) (pglogrepl.LSN, bool, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return 0, false, nil
	}
	var p position
	if err := json.Unmarshal(raw, &p); err != nil {
		return 0, false, fmt.Errorf("postgres: invalid CDC position %s: %w", s, err)
	}
	l, err := pglogrepl.ParseLSN(p.LSN)
	if err != nil {
		return 0, false, fmt.Errorf("postgres: invalid CDC position %s: %w", s, err)
	}
	return l, true, nil
}

// slotInfo is the subset of pg_replication_slots the runner checks. It is
// read through to_jsonb so that columns added or missing across server
// versions do not break the query.
type slotInfo struct {
	Plugin             string  `json:"plugin"`
	SlotType           string  `json:"slot_type"`
	Database           string  `json:"database"`
	Active             bool    `json:"active"`
	WALStatus          *string `json:"wal_status"`
	InvalidationReason *string `json:"invalidation_reason"`
	ConfirmedFlushLSN  *string `json:"confirmed_flush_lsn"`
}

func (s *slotInfo) lost() (bool, string) {
	if s.InvalidationReason != nil && *s.InvalidationReason != "" {
		return true, *s.InvalidationReason
	}
	if s.WALStatus != nil && *s.WALStatus == "lost" {
		return true, "required WAL was removed"
	}
	return false, ""
}

func (c *Connector) slotInfo(ctx context.Context) (*slotInfo, string, error) {
	var raw []byte
	var db string
	err := c.pool.QueryRow(ctx, `SELECT current_database(),
       (SELECT to_jsonb(s) FROM pg_catalog.pg_replication_slots s WHERE s.slot_name = $1)`, c.slot).Scan(&db, &raw)
	if err != nil {
		return nil, "", err
	}
	if raw == nil {
		return nil, db, nil
	}
	var si slotInfo
	if err := json.Unmarshal(raw, &si); err != nil {
		return nil, "", fmt.Errorf("decode slot %s: %w", c.slot, err)
	}
	return &si, db, nil
}

func (c *Connector) resync(format string, a ...any) error {
	return fmt.Errorf("postgres connection %s: replication slot %s: %s: %w", c.id, c.slot, fmt.Sprintf(format, a...), connector.ErrResyncRequired)
}

// checkPublication verifies that the publication exists, publishes row
// changes and covers every configured table and column with a replica
// identity that carries the primary key.
func (c *Connector) checkPublication(ctx context.Context) error {
	conn, err := c.pool.Acquire(ctx)
	if err != nil {
		return c.readErr("cdc", err)
	}
	defer conn.Release()
	var ins, upd, del, trunc bool
	err = conn.QueryRow(ctx, `SELECT pubinsert, pubupdate, pubdelete, pubtruncate FROM pg_catalog.pg_publication WHERE pubname = $1`,
		c.publication).Scan(&ins, &upd, &del, &trunc)
	if errors.Is(err, pgx.ErrNoRows) {
		return wrapUnavailable(c.id, "cdc", fmt.Sprintf("publication %q does not exist in the database", c.publication))
	}
	if err != nil {
		return c.readErr("cdc", err)
	}
	var problems []string
	if !ins || !upd || !del {
		problems = append(problems, fmt.Sprintf("publication %q must publish insert, update and delete", c.publication))
	}
	for _, ot := range c.objectTypes() {
		ps, err := c.tables[ot].checkReplication(ctx, conn.Conn(), c.publication)
		if err != nil {
			return c.readErr("cdc", err)
		}
		problems = append(problems, ps...)
	}
	if len(problems) > 0 {
		return wrapUnavailable(c.id, "cdc", "logical replication is not usable: "+strings.Join(problems, "; "))
	}
	if trunc {
		c.log.Warn("publication publishes TRUNCATE; a truncate of a synchronized table stops CDC and requires reconciliation",
			"publication", c.publication)
	}
	return nil
}

// RunCDC implements connector.CDCSource.
//
// Lifecycle: validate schema and publication; open a replication connection;
// IDENTIFY_SYSTEM; resolve the slot (create it only on a first start, never
// after progress was recorded); START_REPLICATION with pgoutput protocol 1;
// then stream. For each source transaction the records go to
// sink.Commit together with the transaction's end LSN, and only after Commit
// returns nil is that LSN confirmed to the server. Context cancellation is a
// clean shutdown and returns nil. The first call also starts the slot lag
// sampler (lag.go), which outlives the call until Close.
func (c *Connector) RunCDC(ctx context.Context, pos json.RawMessage, sink connector.CDCSink) error {
	if c.publication == "" {
		return wrapUnavailable(c.id, "cdc", "settings.publication is not configured")
	}
	c.startAckLagSampler()
	start, hasPos, err := decodePosition(pos)
	if err != nil {
		return err
	}
	if err := c.Validate(ctx); err != nil {
		return err
	}
	if err := c.checkPublication(ctx); err != nil {
		return err
	}

	conn, err := pgconn.ConnectConfig(ctx, c.replCfg)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("postgres connection %s: replication connect: %w", c.id, err)
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = conn.Close(cctx)
	}()

	sys, err := pglogrepl.IdentifySystem(ctx, conn)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("postgres connection %s: IDENTIFY_SYSTEM: %w", c.id, err)
	}

	si, db, err := c.slotInfo(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return c.readErr("cdc", err)
	}
	switch {
	case si == nil && !c.createSlot:
		return c.resync("does not exist and create_slot is false")
	case si == nil && hasPos:
		// Progress was recorded against a slot that no longer exists, so
		// the changes since then are gone. A new slot is created now, before
		// the resynchronization is reported: the reconciliation that follows
		// starts after it, and the stream resumes from the new slot (see
		// CursorAt) with no gap between the two.
		if _, err := c.createReplicationSlot(ctx, conn); err != nil {
			return err
		}
		return c.resync("did not exist although position %s was stored; a new slot was created", start)
	case si == nil:
		if start, err = c.createReplicationSlot(ctx, conn); err != nil {
			return err
		}
		c.log.Info("created replication slot", "slot", c.slot, "consistent_point", start.String(), "system", sys.SystemID)
	default:
		if si.SlotType != "logical" || si.Plugin != "pgoutput" {
			return wrapUnavailable(c.id, "cdc", fmt.Sprintf("replication slot %s is a %s slot with plugin %q; a logical pgoutput slot is required", c.slot, si.SlotType, si.Plugin))
		}
		if si.Database != db {
			return wrapUnavailable(c.id, "cdc", fmt.Sprintf("replication slot %s belongs to database %q, the connection uses %q", c.slot, si.Database, db))
		}
		if lost, why := si.lost(); lost {
			// An invalidated slot can never stream again. With create_slot it
			// is replaced now, for the same no-gap reason as above.
			if !c.createSlot {
				return c.resync("invalidated (%s); create_slot is false", why)
			}
			if err := pglogrepl.DropReplicationSlot(ctx, conn, c.slot, pglogrepl.DropReplicationSlotOptions{}); err != nil {
				return fmt.Errorf("postgres connection %s: drop invalidated slot %s: %w", c.id, c.slot, err)
			}
			if _, err := c.createReplicationSlot(ctx, conn); err != nil {
				return err
			}
			return c.resync("was invalidated (%s) and has been recreated", why)
		}
		var confirmed pglogrepl.LSN
		if si.ConfirmedFlushLSN != nil {
			if confirmed, err = pglogrepl.ParseLSN(*si.ConfirmedFlushLSN); err != nil {
				return fmt.Errorf("postgres connection %s: slot %s confirmed_flush_lsn: %w", c.id, c.slot, err)
			}
		}
		if !hasPos {
			start = confirmed
		} else if start < confirmed {
			// The server cannot serve changes before confirmed_flush_lsn; the
			// range [stored, confirmed) would be skipped. This happens when
			// the slot was recreated or another consumer advanced it.
			return c.resync("has confirmed %s, beyond the stored position %s", confirmed, start)
		}
	}

	pub := strings.ReplaceAll(pgx.Identifier{c.publication}.Sanitize(), "'", "''")
	err = pglogrepl.StartReplication(ctx, conn, c.slot, start, pglogrepl.StartReplicationOptions{
		Mode:       pglogrepl.LogicalReplication,
		PluginArgs: []string{"proto_version '1'", "publication_names '" + pub + "'"},
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return c.streamErr(ctx, "START_REPLICATION", err)
	}
	c.log.Info("replication started", "slot", c.slot, "position", start.String(), "timeline", sys.Timeline)

	s := &stream{c: c, conn: conn, sink: sink, acked: start, pending: start,
		dec: newDecoder(c.tables, func(oid uint32) (kind, error) { return c.types.kindOf(ctx, oid) }, start, c.maxBuffered)}
	err = s.run(ctx)
	if err != nil && ctx.Err() != nil {
		return nil
	}
	return err
}

func (c *Connector) createReplicationSlot(ctx context.Context, conn *pgconn.PgConn) (pglogrepl.LSN, error) {
	res, err := pglogrepl.CreateReplicationSlot(ctx, conn, c.slot, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{Mode: pglogrepl.LogicalReplication, SnapshotAction: "NOEXPORT_SNAPSHOT"})
	if err != nil {
		return 0, fmt.Errorf("postgres connection %s: create replication slot %s: %w", c.id, c.slot, err)
	}
	l, err := pglogrepl.ParseLSN(res.ConsistentPoint)
	if err != nil {
		return 0, fmt.Errorf("postgres connection %s: slot %s consistent point: %w", c.id, c.slot, err)
	}
	return l, nil
}

// CursorAt implements connector.CursorResetter for the "cdc" stream. A
// replication slot cannot be positioned by time; every resynchronization
// path leaves a slot whose confirmed position is at or before the start of
// the reconciliation (a slot recreated before the error was reported, or the
// existing slot acknowledged up to the last delivered transaction). The empty
// position resumes from that confirmed position, so nothing between the slot
// and the reconciliation is lost; overlap is discarded by intake.
func (c *Connector) CursorAt(stream string, _ time.Time) (json.RawMessage, error) {
	if stream != "cdc" {
		return nil, fmt.Errorf("postgres connection %s: unknown stream %q", c.id, stream)
	}
	return json.RawMessage("null"), nil
}

// streamErr decides whether a replication error means the slot is gone.
func (c *Connector) streamErr(ctx context.Context, what string, err error) error {
	si, _, qerr := c.slotInfo(ctx)
	if qerr == nil {
		if si == nil {
			return c.resync("disappeared (%s: %v)", what, err)
		}
		if lost, why := si.lost(); lost {
			return c.resync("invalidated (%s; %s: %v)", why, what, err)
		}
	}
	return fmt.Errorf("postgres connection %s: %s: %w", c.id, what, err)
}

// stream is one replication session.
type stream struct {
	c    *Connector
	conn *pgconn.PgConn
	sink connector.CDCSink
	dec  *decoder
	// acked is the position durably committed to the sink and therefore safe
	// to confirm to the server.
	acked pglogrepl.LSN
	// pending is the highest position known to be fully processed: the end
	// of a transaction that produced no records, or the server's WAL end
	// reported in a keepalive while no transaction was open. It is made
	// durable at the next status tick, so a quiet publication on a busy
	// server does not pin WAL on the slot.
	pending    pglogrepl.LSN
	nextStatus time.Time
}

func (s *stream) run(ctx context.Context) error {
	c := s.c
	for {
		// Status timing paces a network protocol (the server's
		// wal_sender_timeout runs on wall time), so it uses the real clock
		// rather than the injectable one.
		now := time.Now()
		if !now.Before(s.nextStatus) {
			if !s.dec.inTransaction() && s.pending > s.acked {
				if err := s.sink.Commit(ctx, nil, encodePosition(s.pending)); err != nil {
					return fmt.Errorf("postgres connection %s: sink commit of idle position %s: %w", c.id, s.pending, err)
				}
				s.acked = s.pending
			}
			if err := s.status(ctx); err != nil {
				return err
			}
			s.nextStatus = now.Add(c.statusInterval)
		}

		rctx, cancel := context.WithDeadline(ctx, s.nextStatus)
		msg, err := s.conn.ReceiveMessage(rctx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if pgconn.Timeout(err) {
				continue
			}
			return c.streamErr(ctx, "receive", err)
		}

		switch m := msg.(type) {
		case *pgproto3.CopyData:
			if len(m.Data) == 0 {
				continue
			}
			switch m.Data[0] {
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				ka, err := pglogrepl.ParsePrimaryKeepaliveMessage(m.Data[1:])
				if err != nil {
					return fmt.Errorf("postgres connection %s: keepalive: %w", c.id, err)
				}
				if !s.dec.inTransaction() && ka.ServerWALEnd > s.pending {
					s.pending = ka.ServerWALEnd
				}
				if ka.ReplyRequested {
					if err := s.status(ctx); err != nil {
						return err
					}
				}
			case pglogrepl.XLogDataByteID:
				xld, err := pglogrepl.ParseXLogData(m.Data[1:])
				if err != nil {
					return fmt.Errorf("postgres connection %s: XLogData: %w", c.id, err)
				}
				lm, err := pglogrepl.Parse(xld.WALData)
				if err != nil {
					return fmt.Errorf("postgres connection %s: pgoutput message at %s: %w", c.id, xld.WALStart, err)
				}
				b, err := s.dec.handle(lm)
				if err != nil {
					return fmt.Errorf("postgres connection %s: %w", c.id, err)
				}
				if err := s.deliver(ctx, b); err != nil {
					return err
				}
			}
		case *pgproto3.ErrorResponse:
			return c.streamErr(ctx, "replication stream", pgconn.ErrorResponseToPgError(m))
		case *pgproto3.CopyDone:
			return fmt.Errorf("postgres connection %s: server ended the replication stream", c.id)
		}
	}
}

func (s *stream) deliver(ctx context.Context, b batch) error {
	c := s.c
	switch b.kind {
	case batchChunk:
		// Part of a large committed transaction. The position stays where it
		// is, so a crash before the final chunk re-delivers the whole
		// transaction; intake discards the repeated records by version and
		// content.
		if err := s.sink.Commit(ctx, b.records, encodePosition(s.acked)); err != nil {
			return fmt.Errorf("postgres connection %s: sink commit of transaction %s (chunk): %w", c.id, b.commit, err)
		}
	case batchCommit:
		if len(b.records) == 0 && !b.chunked && b.resync == nil {
			if b.end > s.pending {
				s.pending = b.end
			}
			return nil
		}
		if err := s.sink.Commit(ctx, b.records, encodePosition(b.end)); err != nil {
			return fmt.Errorf("postgres connection %s: sink commit of transaction %s: %w", c.id, b.commit, err)
		}
		s.acked = b.end
		if b.end > s.pending {
			s.pending = b.end
		}
		if err := s.status(ctx); err != nil {
			return err
		}
		if b.resync != nil {
			return fmt.Errorf("postgres connection %s: %w", c.id, b.resync)
		}
	}
	return nil
}

// status confirms the durably committed position. write, flush and apply
// are all the acked position: nothing beyond it may be discarded by the
// server.
func (s *stream) status(ctx context.Context) error {
	err := pglogrepl.SendStandbyStatusUpdate(ctx, s.conn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: s.acked,
		WALFlushPosition: s.acked,
		WALApplyPosition: s.acked,
		ClientTime:       s.c.clk.Now(),
	})
	if err != nil {
		return fmt.Errorf("postgres connection %s: standby status update: %w", s.c.id, err)
	}
	return nil
}
