package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/conduitsync/conduit/internal/store"
	"github.com/conduitsync/conduit/internal/store/storetest"
	"github.com/conduitsync/conduit/internal/testkit"
)

func openTest(t *testing.T) (*Store, *testkit.TestDB) {
	t.Helper()
	db := testkit.NewDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := Open(ctx, db.Pool, Options{IDs: testkit.NewSeqIDs(11)})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(s.Close)
	return s, db
}

func TestContract(t *testing.T) {
	testkit.RequirePostgres(t)
	storetest.Run(t, func(t *testing.T) storetest.Subject {
		s, _ := openTest(t)
		return storetest.Subject{Store: s, Advance: func(_ *testing.T, d time.Duration) { time.Sleep(d) }}
	})
}

func TestOpenRejectsMissingSchema(t *testing.T) {
	db := testkit.NewDB(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, `DROP SCHEMA conduit CASCADE`); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, db.Pool, Options{}); !errors.Is(err, ErrSchema) {
		t.Fatalf("open without schema: %v, want ErrSchema", err)
	}
	if _, err := Open(ctx, db.Pool, Options{NotifyChannel: string(make([]byte, 64))}); err == nil {
		t.Fatal("over-long notify channel accepted")
	}
}

// Canonical JSON (sorted keys, HTML-escaped, compact) survives jsonb's
// reformatting byte for byte, including non-ASCII text, number forms and
// nesting.
func TestCanonicalJSONRoundTrip(t *testing.T) {
	s, _ := openTest(t)
	ctx := context.Background()
	id := testkit.NewSeqIDs(3).New()
	payloads := []string{
		`{"ab":1,"b":2}`,
		`{"big":123456789012345678901234567890,"city":"Zürich","n":-0.5,"name":"\u003cAcme \u0026 Co\u003e"}`,
		`{"e":"line\nbreak\t\"q\"","z":[{"a":null,"b":true},[],{}]}`,
		`"plain string"`,
		`12.75`,
	}
	err := s.WithIntake(ctx, func(tx store.IntakeTx) error {
		if err := tx.CreateEntity(&store.Entity{ID: id, Tenant: "t", Type: "client", Pipeline: "p"}); err != nil {
			return err
		}
		for i, p := range payloads {
			ev := &store.Event{Tenant: "t", Entity: id, Key: store.RecordKey{Connection: "c", ObjectType: "o",
				ExternalID: fmt.Sprint(i)}, Kind: store.EventObserved, Origin: store.OriginPoll, Payload: json.RawMessage(p)}
			if err := tx.AppendEvent(ev); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	evs, err := s.Events(ctx, id, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i, ev := range evs {
		if string(ev.Payload) != payloads[i] {
			t.Errorf("payload %d:\n got %s\nwant %s", i, ev.Payload, payloads[i])
		}
	}
}

// The identity-gap race of ARCHITECTURE 8.2: writers insert events for one
// entity concurrently, each holding its transaction open for a random time
// after the insert (so seq values are assigned out of commit order if the
// work-row lock were missing), while a worker repeatedly claims the entity,
// reads events after AppliedSeq and advances AppliedSeq. Every event must be
// processed exactly once, in seq order.
func TestConcurrentIntakeNeverSkipsEvents(t *testing.T) {
	s, _ := openTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	id := testkit.NewSeqIDs(5).New()
	if err := s.WithIntake(ctx, func(tx store.IntakeTx) error {
		return tx.CreateEntity(&store.Entity{ID: id, Tenant: "t", Type: "client", Pipeline: "p"})
	}); err != nil {
		t.Fatal(err)
	}
	const writers, perWriter = 8, 30
	var (
		wg        sync.WaitGroup
		committed sync.Map // seq -> struct{}
		writeErr  atomic.Value
	)
	for w := range writers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), 99))
			for i := range perWriter {
				var ev store.Event
				err := s.WithIntake(ctx, func(tx store.IntakeTx) error {
					ev = store.Event{Tenant: "t", Entity: id, Key: store.RecordKey{Connection: "c", ObjectType: "o",
						ExternalID: fmt.Sprint(w)}, Kind: store.EventObserved, Origin: store.OriginPoll,
						Version: int64(i + 1), Payload: json.RawMessage(fmt.Sprintf(`{"w":%d,"i":%d}`, w, i))}
					if err := tx.AppendEvent(&ev); err != nil {
						return err
					}
					time.Sleep(time.Duration(rng.IntN(3000)) * time.Microsecond)
					return nil
				})
				if err != nil {
					writeErr.Store(err)
					return
				}
				committed.Store(ev.Seq, struct{}{})
			}
		}(w)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	processed := map[int64]int{}
	var order []int64
	writersDone := false
	for {
		select {
		case <-done:
			writersDone = true
		default:
		}
		ls, err := s.ClaimEntities(ctx, "worker", 1, 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if len(ls) == 0 {
			if writersDone {
				break
			}
			time.Sleep(time.Millisecond)
			continue
		}
		l := ls[0]
		err = s.WithEntity(ctx, l, func(tx store.EntityTx) error {
			snap, err := tx.Snapshot()
			if err != nil {
				return err
			}
			// Read everything past AppliedSeq: a partial page would need a
			// due-now release, which this test does not model.
			evs, err := tx.Events(snap.Entity.AppliedSeq, 0)
			if err != nil || len(evs) == 0 {
				return err
			}
			for _, ev := range evs {
				processed[ev.Seq]++
				order = append(order, ev.Seq)
			}
			snap.Entity.AppliedSeq = evs[len(evs)-1].Seq
			return tx.SaveEntity(snap.Entity)
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.ReleaseEntity(ctx, l, time.Time{}); err != nil {
			t.Fatal(err)
		}
	}
	if v := writeErr.Load(); v != nil {
		t.Fatalf("writer: %v", v)
	}
	n := 0
	committed.Range(func(k, _ any) bool {
		n++
		if processed[k.(int64)] != 1 {
			t.Errorf("event seq %d processed %d times", k, processed[k.(int64)])
		}
		return true
	})
	if n != writers*perWriter || len(processed) != n {
		t.Fatalf("committed %d events, processed %d distinct", n, len(processed))
	}
	for i := 1; i < len(order); i++ {
		if order[i] <= order[i-1] {
			t.Fatalf("events processed out of seq order at %d: %d after %d", i, order[i], order[i-1])
		}
	}
}

// Concurrent claimers never hold one entity at the same time, and every
// claim draws a distinct fence.
func TestConcurrentClaimersExclusive(t *testing.T) {
	s, _ := openTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	ids := testkit.NewSeqIDs(8)
	const entities, claimers, rounds = 12, 8, 40
	err := s.WithIntake(ctx, func(tx store.IntakeTx) error {
		for range entities {
			id := ids.New()
			if err := tx.CreateEntity(&store.Entity{ID: id, Tenant: "t", Type: "client", Pipeline: "p"}); err != nil {
				return err
			}
			if err := tx.EnqueueEntity(id, "t", time.Time{}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var (
		mu       sync.Mutex
		held     = map[store.EntityID]string{}
		fences   = map[int64]bool{}
		claims   atomic.Int64
		failures = make(chan error, claimers)
		wg       sync.WaitGroup
	)
	for c := range claimers {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			owner := fmt.Sprintf("w%d", c)
			for range rounds {
				ls, err := s.ClaimEntities(ctx, owner, 3, 30*time.Second)
				if err != nil {
					failures <- err
					return
				}
				mu.Lock()
				for _, l := range ls {
					if other, ok := held[l.Entity]; ok {
						mu.Unlock()
						failures <- fmt.Errorf("entity %s claimed by %s while held by %s", l.Entity, owner, other)
						return
					}
					if fences[l.Fence] {
						mu.Unlock()
						failures <- fmt.Errorf("fence %d issued twice", l.Fence)
						return
					}
					held[l.Entity], fences[l.Fence] = owner, true
				}
				mu.Unlock()
				claims.Add(int64(len(ls)))
				time.Sleep(time.Millisecond)
				for _, l := range ls {
					mu.Lock()
					delete(held, l.Entity)
					mu.Unlock()
					// Stay due so the entities keep circulating.
					if err := s.ReleaseEntity(ctx, l, time.Now().Add(-time.Second)); err != nil {
						failures <- err
						return
					}
				}
			}
		}(c)
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	if claims.Load() < entities {
		t.Fatalf("only %d claims made", claims.Load())
	}
}

// A notification from a committing transaction wakes WaitForWork long
// before its timeout, including after the LISTEN connection was killed.
func TestNotificationsWakeWaitForWork(t *testing.T) {
	s, db := openTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	id := testkit.NewSeqIDs(9).New()
	if err := s.WithIntake(ctx, func(tx store.IntakeTx) error {
		return tx.CreateEntity(&store.Entity{ID: id, Tenant: "t", Type: "client", Pipeline: "p"})
	}); err != nil {
		t.Fatal(err)
	}
	waitListening := func() uint32 {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if s.lst != nil {
				if ok, pid := s.lst.state(); ok {
					return pid
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("listener did not connect")
		return 0
	}
	// The first call starts the listener.
	_ = s.WaitForWork(ctx, 10*time.Millisecond)
	pid := waitListening()

	wakeOnce := func(trigger func()) time.Duration {
		t.Helper()
		res := make(chan time.Duration, 1)
		started := make(chan struct{})
		go func() {
			close(started)
			st := time.Now()
			if err := s.WaitForWork(ctx, 20*time.Second); err != nil {
				t.Error(err)
			}
			res <- time.Since(st)
		}()
		<-started
		time.Sleep(100 * time.Millisecond) // let the waiter block
		trigger()
		select {
		case d := <-res:
			return d
		case <-time.After(15 * time.Second):
			t.Fatal("waiter not woken")
			return 0
		}
	}
	appendEvent := func() {
		if err := s.WithIntake(ctx, func(tx store.IntakeTx) error {
			return tx.AppendEvent(&store.Event{Tenant: "t", Entity: id, Key: store.RecordKey{Connection: "c",
				ObjectType: "o", ExternalID: "1"}, Kind: store.EventObserved, Origin: store.OriginPoll,
				Payload: json.RawMessage(`{}`)})
		}); err != nil {
			t.Fatal(err)
		}
	}
	if d := wakeOnce(appendEvent); d > 5*time.Second {
		t.Fatalf("woken after %v", d)
	}
	// A rolled-back transaction does not notify: the waiter sleeps on.
	res := make(chan error, 1)
	go func() { res <- s.WaitForWork(ctx, 700*time.Millisecond) }()
	time.Sleep(100 * time.Millisecond)
	_ = s.WithIntake(ctx, func(tx store.IntakeTx) error {
		if err := tx.EnqueueFetch(store.RecordKey{Connection: "c", ObjectType: "o", ExternalID: "2"}, "t",
			time.Time{}, "", false); err != nil {
			return err
		}
		return errors.New("rollback")
	})
	st := time.Now()
	<-res
	if el := time.Since(st); el < 300*time.Millisecond {
		t.Fatalf("rolled-back transaction woke the waiter (after %v)", el)
	}

	// Kill the LISTEN backend: the listener reconnects and notifications
	// work again.
	conn, err := pgx.Connect(ctx, db.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, `SELECT pg_terminate_backend($1)`, int32(pid)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		if ok, p := s.lst.state(); ok && p != pid {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("listener did not reconnect")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if d := wakeOnce(appendEvent); d > 5*time.Second {
		t.Fatalf("woken after %v following reconnect", d)
	}
	s.Close()
	if err := s.WaitForWork(ctx, 20*time.Millisecond); err != nil {
		t.Fatalf("wait after close: %v", err)
	}
}
