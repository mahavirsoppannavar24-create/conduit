package core

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/store"
)

// DryRun previews what re-deriving an entity under pipeline p would change
// (conduitctl mapping diff). latest holds, per linked record, the record's
// most recent observed or deleted event; each becomes a replay observation
// (section 9.5). The snapshot is deep-copied first and the returned Output
// is never persisted, so nothing the caller holds is modified.
//
// The Output's Entity keeps the snapshot's AppliedSeq: replay observations
// are previews, not log entries. Payloads are decoded as stored; records
// whose connector has since changed its payload schema are previewed in
// their stored shape. Creates are planned as if every create member's
// connector had the Create capability, which ValidateCapabilities
// guarantees for any configuration conduitd accepts.
func DryRun(ctx context.Context, r Reducer, p *mapping.Pipeline, snap *store.EntitySnapshot,
	latest []store.Event, now time.Time) (Output, error) {
	if r == nil || p == nil || snap == nil || snap.Entity == nil {
		return Output{}, errors.New("core: DryRun needs a reducer, a pipeline and an entity snapshot")
	}
	s := cloneSnapshot(snap)
	evs := append([]store.Event(nil), latest...)
	sort.SliceStable(evs, func(i, j int) bool { return evs[i].Seq < evs[j].Seq })

	obs := make([]Observation, 0, len(evs))
	for _, ev := range evs {
		if ev.Kind != store.EventObserved && ev.Kind != store.EventDeleted {
			continue
		}
		if ev.Entity != uuid.Nil && ev.Entity != s.Entity.ID {
			return Output{}, fmt.Errorf("core: dry run of entity %s given event %d of entity %s", s.Entity.ID, ev.Seq, ev.Entity)
		}
		rec := connector.Record{
			ObjectType:    ev.Key.ObjectType,
			ID:            ev.Key.ExternalID,
			Version:       ev.Version,
			ModifiedAt:    ev.ModifiedAt,
			Deleted:       ev.Kind == store.EventDeleted,
			PayloadSchema: ev.PayloadSchema,
			Partial:       ev.Partial,
		}
		if !rec.Deleted {
			doc, err := mapping.DecodeDocument(ev.Payload)
			if err != nil {
				return Output{}, fmt.Errorf("core: dry run: event %d (%s): %w", ev.Seq, ev.Key, err)
			}
			rec.Data = doc
		}
		obs = append(obs, Observation{
			Seq:        s.Entity.AppliedSeq,
			Kind:       ev.Kind,
			Origin:     store.OriginReplay,
			Key:        ev.Key,
			Record:     rec,
			CapturedAt: ev.CapturedAt,
		})
	}
	in := Input{Pipeline: p, Snapshot: s, Observations: obs, Now: now}
	if rr, ok := r.(*reducer); ok {
		return rr.reduce(ctx, in, true)
	}
	return r.Reduce(ctx, in)
}
