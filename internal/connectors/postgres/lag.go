package postgres

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// lagQueryTimeout bounds one slot lag sample; a sample that cannot complete
// in this time is skipped and the gauge keeps its previous value.
const lagQueryTimeout = 5 * time.Second

// lagSampler reports conduit_cdc_ack_lag_bytes: the WAL the server retains
// for the slot because Conduit has not confirmed it.
//
// The value is read from the server (pg_replication_slots) on a timer instead
// of being derived inside the replication stream. The conditions under which
// this lag grows without bound are exactly the ones in which the stream is
// not running: backpressure cancels RunCDC and closes the replication
// connection, and a failing sink commit ends the stream and backs off before
// the next attempt. A gauge written only by the stream would freeze at its
// last small value while the slot pins ever more WAL on the source database.
//
// The sampler starts with the first RunCDC on this node and runs until
// Close, so only nodes that have held the CDC cursor report the series; a
// node that lost the cursor to another node keeps reporting the same
// server-side figure, which is still true of the slot.
type lagSampler struct {
	mu      sync.Mutex
	started bool
	closed  bool
	cancel  context.CancelFunc
	done    chan struct{}
}

func (c *Connector) startAckLagSampler() {
	if c.metrics == nil {
		return
	}
	s := &c.lag
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.closed {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.started, s.cancel, s.done = true, cancel, make(chan struct{})
	go func() {
		defer close(s.done)
		// Sampling shares the stream's status cadence: the confirmed position
		// cannot move more often than standby status is sent.
		t := time.NewTicker(c.statusInterval)
		defer t.Stop()
		for {
			c.sampleAckLag(ctx)
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()
}

func (c *Connector) stopAckLagSampler() {
	s := &c.lag
	s.mu.Lock()
	s.closed = true
	cancel, done := s.cancel, s.done
	s.cancel = nil
	s.mu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	<-done
	// A closed connector no longer observes the slot; a frozen value would
	// read as a live measurement.
	c.metrics.CDCAckLagBytes.DeleteLabelValues(c.id)
}

// sampleAckLag measures the distance between the server's current WAL
// position and the slot's confirmed_flush_lsn, which is what the server must
// retain for the slot. On a standby (logical decoding from a standby) the
// current position is the replay position.
func (c *Connector) sampleAckLag(ctx context.Context) {
	qctx, cancel := context.WithTimeout(ctx, lagQueryTimeout)
	defer cancel()
	var lag *int64
	err := c.pool.QueryRow(qctx, `SELECT ((CASE WHEN pg_catalog.pg_is_in_recovery() THEN pg_catalog.pg_last_wal_replay_lsn()
             ELSE pg_catalog.pg_current_wal_lsn() END) - s.confirmed_flush_lsn)::bigint
  FROM pg_catalog.pg_replication_slots s WHERE s.slot_name = $1`, c.slot).Scan(&lag)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		// No slot, nothing retained. RunCDC reports the missing slot itself.
		c.metrics.CDCAckLagBytes.DeleteLabelValues(c.id)
	case err != nil:
		if ctx.Err() == nil {
			// The stream and the operations that share the pool report
			// connectivity failures; a skipped sample only leaves the
			// previous value in place.
			c.log.Debug("replication slot lag sample failed", "slot", c.slot, "error", err)
		}
	case lag == nil:
		// The slot is still being created (no confirmed position yet).
	default:
		v := *lag
		if v < 0 {
			v = 0
		}
		c.metrics.CDCAckLagBytes.WithLabelValues(c.id).Set(float64(v))
	}
}
