package pgstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/conduitsync/conduit/internal/store"
)

// snapshot loads an entity snapshot. It is shared by EntityTx (under the
// entity lock) and Ops.Entity (in a repeatable-read transaction); either way
// the five queries see one consistent state.
//
// Lane ordering uses COLLATE "C" so it is byte order, identical to the
// in-memory reference store, whatever the database collation is.
func snapshot(ctx context.Context, q querier, id store.EntityID) (*store.EntitySnapshot, error) {
	e, err := scanEntity(q.QueryRow(ctx, `SELECT `+entityCols+` FROM conduit.entities WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("pgstore: snapshot: entity %s: %w", id, store.ErrNotFound)
	}
	if err != nil {
		return nil, mapErr("snapshot entity", err)
	}
	snap := &store.EntitySnapshot{Entity: e, MaxLaneSeq: map[store.LaneKey]int64{}}

	rows, err := q.Query(ctx, `
SELECT `+linkCols+` FROM conduit.entity_links
 WHERE entity_id = $1
 ORDER BY connection_id COLLATE "C", object_type COLLATE "C", external_id COLLATE "C"`, id)
	if err != nil {
		return nil, mapErr("snapshot links", err)
	}
	if snap.Links, err = collect(rows, scanLink); err != nil {
		return nil, mapErr("snapshot links", err)
	}

	// Non-terminal intents, plus per lane the latest create in any state
	// and the latest FAILED intent (planner rules 6 and 8).
	rows, err = q.Query(ctx, `
SELECT `+intentCols+` FROM conduit.intents
 WHERE entity_id = $1
   AND (state IN ('planned', 'sending', 'unknown')
        OR id IN (SELECT DISTINCT ON (connection_id, object_type) id FROM conduit.intents
                   WHERE entity_id = $1 AND kind = 'create'
                   ORDER BY connection_id, object_type, lane_seq DESC)
        OR id IN (SELECT DISTINCT ON (connection_id, object_type) id FROM conduit.intents
                   WHERE entity_id = $1 AND state = 'failed'
                   ORDER BY connection_id, object_type, lane_seq DESC))
 ORDER BY connection_id COLLATE "C", object_type COLLATE "C", lane_seq`, id)
	if err != nil {
		return nil, mapErr("snapshot intents", err)
	}
	if snap.Intents, err = collect(rows, scanIntent); err != nil {
		return nil, mapErr("snapshot intents", err)
	}

	rows, err = q.Query(ctx, `
SELECT connection_id, object_type, max(lane_seq) FROM conduit.intents
 WHERE entity_id = $1
 GROUP BY connection_id, object_type`, id)
	if err != nil {
		return nil, mapErr("snapshot lanes", err)
	}
	type laneMax struct {
		k store.LaneKey
		n int64
	}
	lanes, err := collect(rows, func(r pgx.Row) (laneMax, error) {
		lm := laneMax{k: store.LaneKey{Entity: id}}
		return lm, r.Scan(&lm.k.Connection, &lm.k.ObjectType, &lm.n)
	})
	if err != nil {
		return nil, mapErr("snapshot lanes", err)
	}
	for _, lm := range lanes {
		snap.MaxLaneSeq[lm.k] = lm.n
	}

	rows, err = q.Query(ctx, `
SELECT `+conflictCols+` FROM conduit.conflicts
 WHERE entity_id = $1 AND state = 'open'
 ORDER BY field COLLATE "C"`, id)
	if err != nil {
		return nil, mapErr("snapshot conflicts", err)
	}
	if snap.Conflicts, err = collect(rows, scanConflict); err != nil {
		return nil, mapErr("snapshot conflicts", err)
	}
	return snap, nil
}

func events(ctx context.Context, q querier, id store.EntityID, afterSeq int64, limit int) ([]store.Event, error) {
	rows, err := q.Query(ctx, `
SELECT `+eventCols+` FROM conduit.events
 WHERE entity_id = $1 AND seq > $2
 ORDER BY seq
 LIMIT $3`, id, afterSeq, nullLimit(limit))
	if err != nil {
		return nil, mapErr("events", err)
	}
	out, err := collect(rows, scanEvent)
	return out, mapErr("events", err)
}
