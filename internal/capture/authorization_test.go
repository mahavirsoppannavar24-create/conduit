package capture_test

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/capture"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connstate"
)

// noCredential is what a connector returns when its token source has no
// credential: the request was never sent.
func noCredential() error {
	return &connector.Error{Class: connector.ClassAuth, Connection: "sys", Op: "oauth_token",
		Message: "no credential stored", AuthorizationRequired: true}
}

func (e *env) parkingFetcher(conns connector.Set, tr *connstate.Tracker) *capture.Fetcher {
	return capture.NewFetcher(capture.FetcherOptions{
		Store: e.st, Intake: e.in, Connectors: conns, Clock: e.clk, Owner: "node-a",
		LeaseTTL: fetchTTL, Metrics: e.m, IDs: e.ids, Rand: rand.New(rand.NewPCG(1, 2)),
		RequestTimeout: func(string) time.Duration { return 5 * time.Second }, Authorization: tr,
	})
}

// A fetch task of a connection without a credential is never dead-lettered
// and never spends attempts, however long the credential is missing; with a
// tracker the provider is asked once (the first detection) and then not at
// all until the connection is authorized, after which the task is fetched.
// Before parking existed, an Auth error dead-lettered the hint after
// FetchMaxAttempts and the change was lost.
func TestFetcherParksTasksOfConnectionsWithoutCredential(t *testing.T) {
	for _, withTracker := range []bool{false, true} {
		name := "without tracker"
		if withTracker {
			name = "with tracker"
		}
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.sys.Put("widget", "w1", map[string]any{"name": "n", "code": "c"})
			hf := &hookedFetcher{System: e.sys}
			missing := true
			hf.setFetch(func(ctx context.Context, objectType string, ids []string) ([]connector.Record, error) {
				if missing {
					return nil, noCredential()
				}
				return e.sys.Fetch(ctx, objectType, ids)
			})
			var tr *connstate.Tracker
			if withTracker {
				tr = connstate.New(connstate.Options{})
			}
			e.enqueue("sys", "widget", "w1", capture.ReasonWebhook, false)
			f := e.parkingFetcher(connector.Set{"sys": hf}, tr)
			for i := 0; i < 3*capture.FetchMaxAttempts; i++ {
				e.step(f)
				e.clk.Advance(connstate.DefaultRecheck)
			}
			if n := len(e.st.DeadLetters()); n != 0 {
				t.Fatalf("%d dead letters: a missing credential lost a hint", n)
			}
			if n := e.pendingFetches(); n != 1 {
				t.Fatalf("%d tasks, want the hint still queued", n)
			}
			calls := len(hf.callLog())
			if withTracker && calls != 1 {
				t.Fatalf("%d provider calls while parked, want only the first detection", calls)
			}
			if !withTracker && calls < 3*capture.FetchMaxAttempts-1 {
				t.Fatalf("%d calls: without a tracker each recheck tries once", calls)
			}
			if withTracker {
				if _, ok := tr.Parked("sys"); !ok {
					t.Fatal("connection not parked")
				}
				// Parked by Report only (not a durable connection here), so
				// release it the way a restart with the credential would.
				f = e.parkingFetcher(connector.Set{"sys": hf}, nil)
			}
			missing = false
			e.clk.Advance(connstate.DefaultRecheck)
			e.step(f)
			if n := e.pendingFetches(); n != 0 {
				t.Fatalf("%d tasks after authorization", n)
			}
			if evs := e.eventsFor("sys", "widget", "w1"); len(evs) != 1 {
				t.Fatalf("events after authorization: %+v", evs)
			}
		})
	}
}

// A poller of a connection without a credential reports
// authorization_required (not an error, so Run logs nothing), does not
// back off as for failures, keeps its cursor, and with a tracker does not
// call the provider again.
func TestPollerParksWithoutCredential(t *testing.T) {
	e := newEnv(t)
	sp := &scriptedPoller{System: e.sys}
	sp.poll = func(context.Context, string, json.RawMessage) (connector.PollPage, error) {
		return connector.PollPage{}, &connector.Error{Class: connector.ClassRetryable, Connection: "sys", Op: "poll", Err: noCredential()}
	}
	tr := connstate.New(connstate.Options{})
	p := capture.NewPoller(capture.PollerOptions{
		Store: e.st, Intake: e.in, Connector: sp, Connection: e.sysConnection(), Stream: "widget",
		Clock: e.clk, Owner: "node-a", LeaseTTL: pollTTL, Metrics: e.m,
		Rand: rand.New(rand.NewPCG(3, 4)), IDs: e.ids, Authorization: tr,
	})
	for i := 0; i < 5; i++ {
		res, err := p.Step(context.Background())
		if err != nil || res.State != "authorization_required" || res.Wait <= 0 || res.Wait > connstate.DefaultRecheck {
			t.Fatalf("step %d: %+v %v", i, res, err)
		}
	}
	if n := sp.callCount(); n != 1 {
		t.Fatalf("%d polls, want only the first detection", n)
	}
	if string(e.cursor().Position) != "null" {
		t.Fatal("cursor moved while parked")
	}
}
