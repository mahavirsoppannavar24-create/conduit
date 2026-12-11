package fakesys

import (
	"context"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/testkit"
)

func TestLostResponseAndIdempotencyModes(t *testing.T) {
	ctx := context.Background()
	clk := testkit.NewFakeClock(time.Time{})
	req := connector.WriteRequest{Kind: connector.WriteCreate, ObjectType: "task", IntentID: "i1",
		Identity: connector.Identity{EntityID: "e1", MarkerPath: "conduit_id"},
		Patch:    []connector.PatchOp{{Path: "name", Value: "Acme"}}}
	lost := func(op Op, _ string, r *connector.WriteRequest) *Fault {
		if op == OpApply {
			return &Fault{Applied: true, Err: &connector.Error{Class: connector.ClassUncertain, Message: "timeout"}}
		}
		return nil
	}

	for _, mode := range []connector.CreateIdempotency{connector.CreateUpsert, connector.CreateRequestID, connector.CreateLookup} {
		s := New(Options{ID: "c", ObjectTypes: []string{"task"}, Create: mode, Clock: clk})
		s.SetFault(lost)
		if _, err := s.Apply(ctx, req); connector.ClassOf(err) != connector.ClassUncertain {
			t.Fatalf("%s: want uncertain, got %v", mode, err)
		}
		s.SetFault(nil)
		if _, err := s.Apply(ctx, req); err != nil {
			t.Fatal(err)
		}
		want := 1
		if mode == connector.CreateLookup {
			want = 2 // blind resend duplicates: the engine must look up first
		}
		if got := len(s.Live("task")); got != want {
			t.Fatalf("%s: %d records, want %d", mode, got, want)
		}
	}
}

func TestPollCursorAndLookupLag(t *testing.T) {
	ctx := context.Background()
	clk := testkit.NewFakeClock(time.Time{})
	s := New(Options{ID: "c", ObjectTypes: []string{"task"}, PageSize: 2, LookupLag: 10 * time.Second, Clock: clk})
	for _, id := range []string{"a", "b", "c"} {
		s.Put("task", id, map[string]any{"name": id})
	}
	p1, err := s.Poll(ctx, "task", nil)
	if err != nil || len(p1.Records) != 2 || !p1.More {
		t.Fatalf("page1 %+v %v", p1, err)
	}
	p2, _ := s.Poll(ctx, "task", p1.Cursor)
	if len(p2.Records) != 1 || p2.More || p2.Records[0].ID != "c" {
		t.Fatalf("page2 %+v", p2)
	}
	res, err := s.Apply(ctx, connector.WriteRequest{Kind: connector.WriteCreate, ObjectType: "task", IntentID: "x",
		Identity: connector.Identity{EntityID: "e9", MarkerPath: "conduit_id"}})
	if err != nil {
		t.Fatal(err)
	}
	id := connector.Identity{EntityID: "e9", MarkerPath: "conduit_id"}
	if r, _ := s.LookupByIdentity(ctx, "task", id); r != nil {
		t.Fatal("record visible to lookup before the lag elapsed")
	}
	clk.Advance(11 * time.Second)
	if r, _ := s.LookupByIdentity(ctx, "task", id); r == nil || r.ID != res.ExternalID {
		t.Fatalf("lookup after lag = %v", r)
	}
}
