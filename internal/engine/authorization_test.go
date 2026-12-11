package engine

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connstate"
	"github.com/conduitsync/conduit/internal/store"
)

// tokenMissing is the error a connector returns when its token source has
// no credential: the HTTP client reports the unsent request as retryable
// and wraps the token source's error.
func tokenMissing() error {
	return &connector.Error{Class: connector.ClassRetryable, Connection: "tgt", Op: "update",
		Err: &connector.Error{Class: connector.ClassAuth, Connection: "tgt", Op: "oauth_token",
			Message: "no credential stored", AuthorizationRequired: true}}
}

// A connection without a usable credential must not lose its writes: the
// token failure happens before anything is sent, so the intent goes back to
// PLANNED without spending an attempt, however long the credential is
// missing, and no dead letter is written. Before parking existed the
// unsent request counted as a retryable attempt and the intent was failed
// and dead-lettered after MaxAttempts.
func TestMissingCredentialNeverFailsIntent(t *testing.T) {
	e, id, w := baseline(t, envOpts{})
	planUpdate(e, id)
	var applies atomic.Int32
	e.tgtConn.setBeforeApply(func(context.Context, connector.WriteRequest) error {
		applies.Add(1)
		return tokenMissing()
	})
	for i := 0; i < 3*e.options("w1", nil).Intents.MaxAttempts; i++ {
		e.step(w)
		e.clk.Advance(time.Hour)
	}
	var upd *store.Intent
	for _, in := range e.laneIntents(id) {
		if in.Kind == store.IntentUpdate {
			upd = in
		}
	}
	if upd == nil || upd.State != store.IntentPlanned || upd.Attempts != 0 || upd.LastClass != LastClassAuthorizationRequired {
		t.Fatalf("intent %+v, want PLANNED with no attempts counted and last_class %s", upd, LastClassAuthorizationRequired)
	}
	if dls := e.mem.DeadLetters(); len(dls) != 0 {
		t.Fatalf("dead letters %+v: a missing credential lost the write", dls)
	}
	if applies.Load() == 0 {
		t.Fatal("the writer was never called")
	}
}

// With a tracker, the first token failure parks the connection and later
// turns do not call the writer at all; the intent stays PLANNED and is
// sent once the tracker releases the connection.
func TestParkedConnectionIsNotContacted(t *testing.T) {
	st := map[string]string{}
	tr := connstate.New(connstate.Options{Load: func(context.Context) (map[string]string, error) {
		out := map[string]string{}
		for k, v := range st {
			out[k] = v
		}
		return out, nil
	}, Durable: []string{"tgt"}})
	e := newEnv(t, envOpts{})
	id := e.seed("Acme", "acme.test")
	w := e.worker("w1", nil, func(o *Options) { o.Authorization = tr })
	e.drive(w)
	e.assertConverged(id)
	planUpdate(e, id)

	var applies atomic.Int32
	missing := true
	e.tgtConn.setBeforeApply(func(context.Context, connector.WriteRequest) error {
		applies.Add(1)
		if missing {
			return tokenMissing()
		}
		return nil
	})
	st["tgt"] = "no credential stored"
	e.step(w)
	if applies.Load() != 1 {
		t.Fatalf("%d applies on first detection, want 1", applies.Load())
	}
	if _, ok := tr.Parked("tgt"); !ok {
		t.Fatal("token failure did not park the connection")
	}
	for i := 0; i < 20; i++ {
		e.clk.Advance(connstate.DefaultRecheck)
		e.step(w)
	}
	if applies.Load() != 1 {
		t.Fatalf("%d applies while parked, want none after the first detection", applies.Load())
	}
	upd := e.lastIntent(id)
	if upd.State != store.IntentPlanned || upd.Attempts != 0 || upd.LastClass != LastClassAuthorizationRequired {
		t.Fatalf("parked intent %s attempts %d class %q", upd.State, upd.Attempts, upd.LastClass)
	}

	// The credential is stored: the tracker sees the active state and the
	// deferred intent is sent at its next recheck, without a restart.
	missing = false
	delete(st, "tgt")
	if err := tr.Refresh(e.ctx); err != nil {
		t.Fatal(err)
	}
	e.clk.Advance(connstate.DefaultRecheck)
	e.drive(w)
	if got := e.intent(upd.ID); got.State != store.IntentApplied || got.Attempts != 1 {
		t.Fatalf("after authorization: %s attempts %d", got.State, got.Attempts)
	}
	if rec, ok := e.tgt.Get(tgtObject, e.linkOf(id, "tgt", tgtObject).Key.ExternalID); !ok || rec.Data["name"] != "Acme 2" {
		t.Fatalf("target record after authorization: %+v", rec)
	}
}

// An UNKNOWN intent of a parked connection stays UNKNOWN with its protocol
// markers (LastClass) intact; no verification read is made while parked,
// and verification resumes afterwards.
func TestUnknownWhileParkedKeepsMarkers(t *testing.T) {
	tr := connstate.New(connstate.Options{})
	e := newEnv(t, envOpts{})
	id := e.seed("Acme", "acme.test")
	w := e.worker("w1", nil, func(o *Options) { o.Authorization = tr })
	e.drive(w)
	planUpdate(e, id)
	e.tgt.SetFault(failApply(connector.WriteUpdate, 1, true, classErr(connector.ClassUncertain, "connection reset")))
	e.step(w)
	unk := e.lastIntent(id)
	if unk.State != store.IntentUnknown {
		t.Fatalf("setup: %s", unk.State)
	}
	class := unk.LastClass
	tr.Report("tgt", tokenMissing())
	reads := len(e.tgt.Calls())
	for i := 0; i < 5; i++ {
		e.clk.Advance(connstate.DefaultRecheck)
		e.step(w)
	}
	got := e.intent(unk.ID)
	if got.State != store.IntentUnknown || got.LastClass != class || got.Attempts != unk.Attempts {
		t.Fatalf("parked UNKNOWN changed: %s class %q (was %q) attempts %d", got.State, got.LastClass, class, got.Attempts)
	}
	if now := len(e.tgt.Calls()); now != reads {
		t.Fatalf("%d verification reads while parked", now-reads)
	}
}
