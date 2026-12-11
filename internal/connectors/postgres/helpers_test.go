package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"go.yaml.in/yaml/v3"

	"github.com/conduitsync/conduit/internal/config"
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/testkit"
)

const testDSNEnv = "CONDUIT_POSTGRES_CONNECTOR_TEST_DSN"

func testLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func connectionFromYAML(t *testing.T, id, settingsYAML string) config.Connection {
	t.Helper()
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(settingsYAML), &doc); err != nil {
		t.Fatalf("settings yaml: %v", err)
	}
	return config.Connection{ID: id, Kind: Kind, Settings: *doc.Content[0], MaxInFlight: 4}
}

// newTestConnector builds a connector against db with the given settings
// (the dsn line is added).
func newTestConnector(t *testing.T, db *testkit.TestDB, settingsYAML string) *Connector {
	t.Helper()
	t.Setenv(testDSNEnv, db.URL)
	cfg := connectionFromYAML(t, "ops", "dsn: ${env:"+testDSNEnv+"}\n"+settingsYAML)
	c, err := New(cfg, connector.Deps{Logger: testLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = c.(*Connector).Close() })
	return c.(*Connector)
}

func mustExec(t *testing.T, db *testkit.TestDB, sql string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := db.Pool.Exec(ctx, sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

// uniqueSlot returns a cluster-unique slot name and registers cleanup that
// drops it once no walsender holds it. Slots are cluster-wide and
// max_replication_slots is shared, so every test drops what it created.
func uniqueSlot(t *testing.T, db *testkit.TestDB) string {
	t.Helper()
	var b [5]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	slot := "conduit_t_" + hex.EncodeToString(b[:])
	t.Cleanup(func() { dropSlot(t, db, slot) })
	return slot
}

func dropSlot(t *testing.T, db *testkit.TestDB, slot string) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for {
		var exists, active bool
		err := db.Pool.QueryRow(ctx, `SELECT count(*) > 0, coalesce(bool_or(active), false) FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&exists, &active)
		if err != nil {
			t.Errorf("slot cleanup %s: %v", slot, err)
			return
		}
		if !exists {
			return
		}
		if !active {
			if _, err := db.Pool.Exec(ctx, `SELECT pg_drop_replication_slot($1)`, slot); err != nil && !strings.Contains(err.Error(), "does not exist") {
				t.Errorf("drop slot %s: %v", slot, err)
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Errorf("slot %s still active at cleanup", slot)
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// sinkCommit is one recorded CDCSink.Commit call.
type sinkCommit struct {
	records []connector.Record
	pos     pglogrepl.LSN
}

var errSinkDown = errors.New("test sink: store unavailable")

// recordingSink is a test CDCSink. failRecordCommit, when > 0, makes the
// n-th call that carries records fail (idle position commits do not count).
type recordingSink struct {
	mu               sync.Mutex
	commits          []sinkCommit
	recordCalls      int
	failRecordCommit int
	attempted        [][]connector.Record
}

func (s *recordingSink) Commit(_ context.Context, recs []connector.Record, pos json.RawMessage) error {
	l, ok, err := decodePosition(pos)
	if err != nil || !ok {
		return errors.New("test sink: commit without a valid position")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(recs) > 0 {
		s.recordCalls++
		s.attempted = append(s.attempted, recs)
		if s.failRecordCommit > 0 && s.recordCalls == s.failRecordCommit {
			return errSinkDown
		}
	}
	s.commits = append(s.commits, sinkCommit{records: recs, pos: l})
	return nil
}

// withRecords returns the commits that carried records.
func (s *recordingSink) withRecords() []sinkCommit {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []sinkCommit
	for _, c := range s.commits {
		if len(c.records) > 0 {
			out = append(out, c)
		}
	}
	return out
}

func (s *recordingSink) last() (sinkCommit, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.commits) == 0 {
		return sinkCommit{}, false
	}
	return s.commits[len(s.commits)-1], true
}

type cdcRun struct {
	cancel context.CancelFunc
	done   chan error
}

func startCDC(t *testing.T, c *Connector, pos json.RawMessage, sink connector.CDCSink) *cdcRun {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &cdcRun{cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- c.RunCDC(ctx, pos, sink) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-r.done:
		case <-time.After(15 * time.Second):
			t.Errorf("RunCDC did not return after cancellation")
		}
	})
	return r
}

// stop cancels the run and returns RunCDC's result.
func (r *cdcRun) stop(t *testing.T) error {
	t.Helper()
	r.cancel()
	select {
	case err := <-r.done:
		r.done <- err // keep the cleanup from blocking
		return err
	case <-time.After(15 * time.Second):
		t.Fatal("RunCDC did not return after cancellation")
		return nil
	}
}

// wait returns RunCDC's result when it ends on its own.
func (r *cdcRun) wait(t *testing.T) error {
	t.Helper()
	select {
	case err := <-r.done:
		r.done <- err
		return err
	case <-time.After(20 * time.Second):
		t.Fatal("RunCDC did not end")
		return nil
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func slotActive(t *testing.T, db *testkit.TestDB, slot string) bool {
	var active bool
	err := db.Pool.QueryRow(context.Background(), `SELECT coalesce(bool_or(active), false) FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&active)
	if err != nil {
		t.Fatalf("slot state: %v", err)
	}
	return active
}

// waitInactive waits until no walsender holds the slot, which a restart
// needs (PostgreSQL rejects a second consumer with object_in_use).
func waitInactive(t *testing.T, db *testkit.TestDB, slot string) {
	t.Helper()
	waitFor(t, "slot "+slot+" to become inactive", func() bool { return !slotActive(t, db, slot) })
}

func slotConfirmed(t *testing.T, db *testkit.TestDB, slot string) pglogrepl.LSN {
	var s *string
	err := db.Pool.QueryRow(context.Background(), `SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&s)
	if err != nil {
		t.Fatalf("slot confirmed_flush_lsn: %v", err)
	}
	if s == nil {
		return 0
	}
	l, err := pglogrepl.ParseLSN(*s)
	if err != nil {
		t.Fatal(err)
	}
	return l
}
