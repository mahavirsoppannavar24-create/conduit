package memstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/testkit"
)

func seed(t *testing.T, s *Store, clk *testkit.FakeClock, ids *testkit.SeqIDs) store.EntityID {
	t.Helper()
	id := ids.New()
	err := s.WithIntake(context.Background(), func(tx store.IntakeTx) error {
		if err := tx.CreateEntity(&store.Entity{ID: id, Tenant: "t", Type: "client", Pipeline: "p", SchemaVersion: 1, MappingVersion: 1}); err != nil {
			return err
		}
		return tx.AppendEvent(&store.Event{Tenant: "t", Entity: id, Key: store.RecordKey{Connection: "crm", ObjectType: "company", ExternalID: "1"},
			Kind: store.EventObserved, Origin: store.OriginPoll, Version: 1, Payload: json.RawMessage(`{"name":"a"}`)})
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestLeaseFencingAndRelease(t *testing.T) {
	ctx := context.Background()
	clk := testkit.NewFakeClock(time.Time{})
	ids := testkit.NewSeqIDs(1)
	s := New(clk, ids)
	id := seed(t, s, clk, ids)

	ls, err := s.ClaimEntities(ctx, "w1", 10, time.Minute)
	if err != nil || len(ls) != 1 || ls[0].Entity != id {
		t.Fatalf("claim: %v %v", ls, err)
	}
	if again, _ := s.ClaimEntities(ctx, "w2", 10, time.Minute); len(again) != 0 {
		t.Fatal("leased entity claimed twice")
	}
	clk.Advance(2 * time.Minute)
	taken, _ := s.ClaimEntities(ctx, "w2", 10, time.Minute)
	if len(taken) != 1 || taken[0].Fence <= ls[0].Fence {
		t.Fatalf("expired lease not reclaimed with a higher fence: %v", taken)
	}
	if err := s.WithEntity(ctx, ls[0], func(store.EntityTx) error { return nil }); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("stale holder not fenced: %v", err)
	}
	// Work enqueued during the turn keeps the entity due.
	if err := s.WithIntake(ctx, func(tx store.IntakeTx) error {
		return tx.AppendEvent(&store.Event{Tenant: "t", Entity: id, Key: store.RecordKey{Connection: "crm", ObjectType: "company", ExternalID: "1"},
			Kind: store.EventObserved, Origin: store.OriginWebhook, Version: 2})
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.ReleaseEntity(ctx, taken[0], time.Time{}); err != nil {
		t.Fatal(err)
	}
	if again, _ := s.ClaimEntities(ctx, "w3", 10, time.Minute); len(again) != 1 {
		t.Fatal("entity with new work was dropped from the queue on release")
	}
}

func TestRollbackAndCreateInvariant(t *testing.T) {
	ctx := context.Background()
	clk := testkit.NewFakeClock(time.Time{})
	ids := testkit.NewSeqIDs(2)
	s := New(clk, ids)
	id := seed(t, s, clk, ids)
	ls, _ := s.ClaimEntities(ctx, "w", 1, time.Minute)

	create := func() *store.Intent {
		return &store.Intent{ID: ids.New(), Tenant: "t", Entity: id, Connection: "books", ObjectType: "customer",
			Kind: store.IntentCreate, State: store.IntentPlanned, Fence: ls[0].Fence, NextAttemptAt: clk.Now()}
	}
	boom := errors.New("boom")
	err := s.WithEntity(ctx, ls[0], func(tx store.EntityTx) error {
		in := create()
		in.LaneSeq = 1
		if err := tx.InsertIntent(in); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) || len(s.AllIntents()) != 0 {
		t.Fatalf("rollback failed: %v, intents %d", err, len(s.AllIntents()))
	}
	err = s.WithEntity(ctx, ls[0], func(tx store.EntityTx) error {
		a, b := create(), create()
		a.LaneSeq, b.LaneSeq = 1, 2
		if err := tx.InsertIntent(a); err != nil {
			return err
		}
		return tx.InsertIntent(b)
	})
	if !errors.Is(err, store.ErrDuplicate) || len(s.AllIntents()) != 0 {
		t.Fatalf("second create in lane accepted: %v", err)
	}
	err = s.WithEntity(ctx, ls[0], func(tx store.EntityTx) error {
		evs, err := tx.Events(0, 0)
		if err != nil || len(evs) != 1 || evs[0].Seq != 1 {
			t.Errorf("events = %v, %v", evs, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
