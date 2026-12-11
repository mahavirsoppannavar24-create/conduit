package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/telemetry"
	"github.com/conduitsync/conduit/internal/testkit"
)

// These tests run real logical replication (pgoutput) against a throwaway
// conduit_test_* database. Each test uses its own slot and drops it.

const clientsDDL = `
CREATE TABLE public.clients (
  id         bigserial PRIMARY KEY,
  name       text NOT NULL,
  domain     text UNIQUE,
  amount     numeric(12,2),
  notes      text,
  conduit_id uuid UNIQUE,
  updated_at timestamptz
);
ALTER TABLE public.clients ALTER COLUMN notes SET STORAGE EXTERNAL;
CREATE TABLE public.unrelated (id bigserial PRIMARY KEY, payload text);
CREATE PUBLICATION conduit_ops FOR TABLE public.clients WITH (publish = 'insert, update, delete');
`

func clientsSettings(slot string) string {
	return `publication: conduit_ops
slot: ` + slot + `
status_interval: 200ms
tables:
  client:
    table: clients
    primary_key: id
    identity_column: conduit_id
    columns: [name, domain, amount, notes, updated_at]
`
}

func cdcFixture(t *testing.T) (*testkit.TestDB, *Connector, string) {
	t.Helper()
	db := testkit.NewDB(t)
	mustExec(t, db, clientsDDL)
	slot := uniqueSlot(t, db)
	return db, newTestConnector(t, db, clientsSettings(slot)), slot
}

func startAndWaitActive(t *testing.T, c *Connector, db *testkit.TestDB, slot string, pos json.RawMessage, sink connector.CDCSink) *cdcRun {
	t.Helper()
	r := startCDC(t, c, pos, sink)
	// A slot being created is active before it reaches its consistent
	// point; changes committed before that point are not decoded. The slot
	// is usable once confirmed_flush_lsn is set.
	waitFor(t, "replication slot to become active and consistent", func() bool {
		return slotActive(t, db, slot) && slotConfirmed(t, db, slot) != 0
	})
	return r
}

func recordCount(cs []sinkCommit) int {
	n := 0
	for _, c := range cs {
		n += len(c.records)
	}
	return n
}

func TestCDCDeliversEachCommittedTransactionOnce(t *testing.T) {
	db, c, slot := cdcFixture(t)
	sink := &recordingSink{}
	run := startAndWaitActive(t, c, db, slot, nil, sink)

	mustExec(t, db, `INSERT INTO clients (name, amount, conduit_id, updated_at)
VALUES ('Acme', 12.5, '0193e5a0-0000-7000-8000-000000000001', '2026-01-05 10:00:00.123456+01')`)
	mustExec(t, db, `BEGIN;
INSERT INTO clients (name) VALUES ('Beta');
UPDATE clients SET name = 'Acme Corp' WHERE id = 1;
INSERT INTO clients (name, domain) VALUES ('Gamma', 'gamma.example');
COMMIT;`)
	mustExec(t, db, `DELETE FROM clients WHERE id = 2`)
	mustExec(t, db, `BEGIN; UPDATE clients SET amount = 1 WHERE id = 3; UPDATE clients SET amount = 2 WHERE id = 3; COMMIT;`)

	waitFor(t, "four transactions", func() bool { return len(sink.withRecords()) >= 4 })
	if err := run.stop(t); err != nil {
		t.Fatalf("RunCDC after cancellation = %v, want nil", err)
	}
	cs := sink.withRecords()
	if len(cs) != 4 {
		t.Fatalf("commits with records = %d, want exactly 4 (one per source transaction)", len(cs))
	}

	// Transaction 1.
	a := cs[0].records
	if len(a) != 1 || a[0].ID != "1" {
		t.Fatalf("tx1 = %+v", a)
	}
	want := map[string]any{"id": json.Number("1"), "name": "Acme", "domain": nil, "amount": json.Number("12.50"),
		"notes": nil, "conduit_id": "0193e5a0-0000-7000-8000-000000000001", "updated_at": "2026-01-05T09:00:00.123456Z"}
	assertData(t, a[0].Data, want)

	// Transaction 2: three rows, row 1 in its committed state.
	b := cs[1].records
	if len(b) != 3 {
		t.Fatalf("tx2 records = %d, want 3", len(b))
	}
	ids := []string{b[0].ID, b[1].ID, b[2].ID}
	if strings.Join(ids, ",") != "2,1,3" {
		t.Fatalf("tx2 ids = %v", ids)
	}
	if b[1].Data["name"] != "Acme Corp" {
		t.Fatalf("tx2 row 1 = %v", b[1].Data)
	}

	// Transaction 3: a tombstone.
	d := cs[2].records
	if len(d) != 1 || !d[0].Deleted || d[0].ID != "2" || d[0].Data != nil {
		t.Fatalf("tx3 = %+v, want tombstone for id 2", d)
	}

	// Transaction 4: two updates of one row fold into the final state.
	e := cs[3].records
	if len(e) != 1 || e[0].Data["amount"] != json.Number("2.00") {
		t.Fatalf("tx4 = %+v", e)
	}

	var prevVersion int64
	var prevPos pglogrepl.LSN
	for i, cm := range cs {
		v := cm.records[0].Version
		for _, r := range cm.records {
			if r.Version != v {
				t.Fatalf("tx%d: versions differ within a transaction", i+1)
			}
			if r.ModifiedAt.IsZero() || r.ObjectType != "client" {
				t.Fatalf("tx%d: record metadata %+v", i+1, r)
			}
		}
		if v <= prevVersion || cm.pos <= prevPos {
			t.Fatalf("tx%d: version %x / position %s not increasing (prev %x / %s)", i+1, v, cm.pos, prevVersion, prevPos)
		}
		if pglogrepl.LSN(v) >= cm.pos {
			t.Fatalf("tx%d: commit LSN %x not below the end position %s", i+1, v, cm.pos)
		}
		prevVersion, prevPos = v, cm.pos
	}

	// The slot confirmed exactly what the sink committed, and not more
	// than the last durable position.
	waitInactive(t, db, slot)
	last, _ := sink.last()
	if got := slotConfirmed(t, db, slot); got != last.pos {
		t.Fatalf("slot confirmed_flush_lsn = %s, sink position = %s", got, last.pos)
	}
}

func assertData(t *testing.T, got, want map[string]any) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("data = %#v, want %#v", got, want)
	}
	for k, w := range want {
		if g, ok := got[k]; !ok || g != w {
			t.Fatalf("data[%s] = %#v (present %v), want %#v", k, g, ok, w)
		}
	}
}

func TestCDCRestartFromStoredPositionRedeliversNothingCommitted(t *testing.T) {
	db, c, slot := cdcFixture(t)
	first := &recordingSink{}
	run := startAndWaitActive(t, c, db, slot, nil, first)
	mustExec(t, db, `INSERT INTO clients (name) VALUES ('one')`)
	mustExec(t, db, `INSERT INTO clients (name) VALUES ('two')`)
	waitFor(t, "two transactions", func() bool { return len(first.withRecords()) == 2 })
	if err := run.stop(t); err != nil {
		t.Fatal(err)
	}
	waitInactive(t, db, slot)
	stored, _ := first.last()

	// Changes made while the source is down are delivered after restart.
	mustExec(t, db, `INSERT INTO clients (name) VALUES ('three')`)
	mustExec(t, db, `UPDATE clients SET name = 'one again' WHERE id = 1`)

	second := &recordingSink{}
	run = startCDC(t, c, encodePosition(stored.pos), second)
	waitFor(t, "two new transactions", func() bool { return len(second.withRecords()) >= 2 })
	// Give a redelivery the chance to show up before asserting its absence.
	time.Sleep(600 * time.Millisecond)
	if err := run.stop(t); err != nil {
		t.Fatal(err)
	}
	cs := second.withRecords()
	if len(cs) != 2 || recordCount(cs) != 2 {
		t.Fatalf("after restart: %d commits / %d records, want 2 / 2", len(cs), recordCount(cs))
	}
	if cs[0].records[0].ID != "3" || cs[1].records[0].Data["name"] != "one again" {
		t.Fatalf("after restart = %+v", cs)
	}
	for _, cm := range cs {
		if pglogrepl.LSN(cm.records[0].Version) < stored.pos {
			t.Fatalf("record with version %x at or before the stored position %s was redelivered", cm.records[0].Version, stored.pos)
		}
	}
}

func TestCDCSinkFailureBeforeAckRedeliversOnRestart(t *testing.T) {
	db, c, slot := cdcFixture(t)

	// Run 1: the first sink commit carrying records fails. The slot may have
	// confirmed idle WAL before that transaction (other sessions write WAL
	// too), but never the transaction itself: confirmed must stay at or
	// below its commit LSN, so the server sends it again.
	s1 := &recordingSink{failRecordCommit: 1}
	run := startAndWaitActive(t, c, db, slot, nil, s1)
	mustExec(t, db, `INSERT INTO clients (name) VALUES ('first')`)
	err := run.wait(t)
	if !errors.Is(err, errSinkDown) {
		t.Fatalf("RunCDC = %v, want the sink error", err)
	}
	waitInactive(t, db, slot)
	failedCommit := pglogrepl.LSN(s1.attempted[0][0].Version)
	if got := slotConfirmed(t, db, slot); got > failedCommit {
		t.Fatalf("slot confirmed %s, past the commit %s whose sink commit failed", got, failedCommit)
	}
	for _, cm := range s1.commits {
		if cm.pos > failedCommit {
			t.Fatalf("sink stored position %s past the failed commit %s", cm.pos, failedCommit)
		}
	}
	mustExec(t, db, `INSERT INTO clients (name) VALUES ('second')`)

	// Run 2 (no stored position: the failed commit stored none): the first
	// transaction is delivered again; the second commit fails.
	s2 := &recordingSink{failRecordCommit: 2}
	run = startCDC(t, c, nil, s2)
	if err := run.wait(t); !errors.Is(err, errSinkDown) {
		t.Fatalf("run 2 = %v, want the sink error", err)
	}
	cs := s2.withRecords()
	if len(cs) != 1 || cs[0].records[0].Data["name"] != "first" {
		t.Fatalf("run 2 committed %+v, want the redelivered first transaction", cs)
	}
	if s1.attempted[0][0].Version != cs[0].records[0].Version {
		t.Fatalf("redelivered version %x differs from the failed attempt %x", cs[0].records[0].Version, s1.attempted[0][0].Version)
	}
	waitInactive(t, db, slot)
	if got := slotConfirmed(t, db, slot); got != cs[0].pos {
		t.Fatalf("slot confirmed %s, want the committed position %s", got, cs[0].pos)
	}

	// Run 3 from the stored position: only the second transaction.
	s3 := &recordingSink{}
	run = startCDC(t, c, encodePosition(cs[0].pos), s3)
	waitFor(t, "the second transaction", func() bool { return len(s3.withRecords()) >= 1 })
	time.Sleep(600 * time.Millisecond)
	if err := run.stop(t); err != nil {
		t.Fatal(err)
	}
	got := s3.withRecords()
	if len(got) != 1 || len(got[0].records) != 1 || got[0].records[0].Data["name"] != "second" {
		t.Fatalf("run 3 = %+v, want only the second transaction", got)
	}
}

func TestCDCUnchangedToastColumnYieldsPartialRecord(t *testing.T) {
	db, c, slot := cdcFixture(t)
	sink := &recordingSink{}
	run := startAndWaitActive(t, c, db, slot, nil, sink)

	// STORAGE EXTERNAL keeps the 12 kB value uncompressed and out of line.
	mustExec(t, db, `INSERT INTO clients (name, notes) VALUES ('Acme', (SELECT string_agg(md5(i::text), '') FROM generate_series(1, 400) i))`)
	mustExec(t, db, `UPDATE clients SET name = 'Acme Corp' WHERE id = 1`)
	mustExec(t, db, `UPDATE clients SET notes = 'short' WHERE id = 1`)
	waitFor(t, "three transactions", func() bool { return len(sink.withRecords()) >= 3 })
	if err := run.stop(t); err != nil {
		t.Fatal(err)
	}
	cs := sink.withRecords()
	ins, upd, upd2 := cs[0].records[0], cs[1].records[0], cs[2].records[0]
	if notes, _ := ins.Data["notes"].(string); len(notes) != 400*32 || ins.Partial {
		t.Fatalf("insert: partial=%v notes length %d", ins.Partial, len(notes))
	}
	if !upd.Partial {
		t.Fatal("update leaving the TOASTed column unchanged is not Partial")
	}
	if _, ok := upd.Data["notes"]; ok {
		t.Fatal("unchanged TOAST column present in the partial record")
	}
	if upd.Data["name"] != "Acme Corp" || upd.Data["id"] != json.Number("1") {
		t.Fatalf("partial data = %v", upd.Data)
	}
	if upd2.Partial || upd2.Data["notes"] != "short" {
		t.Fatalf("update of the TOAST column = %+v", upd2)
	}
}

func TestCDCIdleStreamAdvancesPastUnrelatedWAL(t *testing.T) {
	db, c, slot := cdcFixture(t)
	sink := &recordingSink{}
	run := startAndWaitActive(t, c, db, slot, nil, sink)
	mustExec(t, db, `INSERT INTO clients (name) VALUES ('one')`)
	waitFor(t, "one transaction", func() bool { return len(sink.withRecords()) == 1 })
	afterData := sink.withRecords()[0].pos

	// WAL from a table outside the publication must not stay pinned by the
	// slot: the position advances durably (sink first) without records.
	mustExec(t, db, `INSERT INTO unrelated (payload) SELECT md5(i::text) FROM generate_series(1, 2000) i`)
	var walNow pglogrepl.LSN
	var s string
	if err := db.Pool.QueryRow(context.Background(), `SELECT pg_current_wal_insert_lsn()::text`).Scan(&s); err != nil {
		t.Fatal(err)
	}
	walNow, _ = pglogrepl.ParseLSN(s)
	waitFor(t, "idle position to pass the unrelated WAL", func() bool {
		l, ok := sink.last()
		return ok && l.pos >= walNow && slotConfirmed(t, db, slot) >= walNow
	})
	if err := run.stop(t); err != nil {
		t.Fatal(err)
	}
	if len(sink.withRecords()) != 1 {
		t.Fatalf("unrelated writes produced records: %+v", sink.withRecords())
	}
	l, _ := sink.last()
	if len(l.records) != 0 || l.pos <= afterData {
		t.Fatalf("last commit = %+v, want an empty position advance beyond %s", l, afterData)
	}
	if confirmed := slotConfirmed(t, db, slot); confirmed > l.pos {
		t.Fatalf("slot confirmed %s beyond the durable position %s", confirmed, l.pos)
	}
}

func TestCDCTruncateRequiresResyncAndResumesPastIt(t *testing.T) {
	db := testkit.NewDB(t)
	mustExec(t, db, strings.Replace(clientsDDL, "WITH (publish = 'insert, update, delete')", "", 1))
	slot := uniqueSlot(t, db)
	c := newTestConnector(t, db, clientsSettings(slot))
	sink := &recordingSink{}
	run := startAndWaitActive(t, c, db, slot, nil, sink)
	mustExec(t, db, `INSERT INTO clients (name) VALUES ('one')`)
	mustExec(t, db, `BEGIN; TRUNCATE clients; INSERT INTO clients (name) VALUES ('after'); COMMIT;`)
	err := run.wait(t)
	if !errors.Is(err, connector.ErrResyncRequired) || !strings.Contains(err.Error(), "TRUNCATE of public.clients") {
		t.Fatalf("RunCDC = %v, want ErrResyncRequired naming the truncated table", err)
	}
	cs := sink.withRecords()
	if len(cs) != 2 || cs[1].records[0].Data["name"] != "after" {
		t.Fatalf("commits = %+v, want the insert and the rest of the truncating transaction", cs)
	}
	waitInactive(t, db, slot)
	if got := slotConfirmed(t, db, slot); got != cs[1].pos {
		t.Fatalf("slot confirmed %s, want the end of the truncating transaction %s", got, cs[1].pos)
	}

	// After reconciliation the cursor is reset with CursorAt; the stream
	// resumes past the truncate instead of failing on it again.
	reset, err := c.CursorAt("cdc", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `INSERT INTO clients (name) VALUES ('later')`)
	next := &recordingSink{}
	run = startCDC(t, c, reset, next)
	waitFor(t, "the insert after the truncate", func() bool { return len(next.withRecords()) == 1 })
	if err := run.stop(t); err != nil {
		t.Fatalf("resumed stream = %v", err)
	}
	if got := next.withRecords()[0].records[0].Data["name"]; got != "later" {
		t.Fatalf("resumed with %v", got)
	}
}

func TestCDCSlotMissingOrBehindRequiresResync(t *testing.T) {
	db, c, slot := cdcFixture(t)
	ctx := context.Background()

	// A stored position without a slot: the gap is reported, and a new
	// slot exists before the error is returned so that the reconciliation
	// that follows cannot miss changes made after it started.
	err := c.RunCDC(ctx, encodePosition(0x1000000), &recordingSink{})
	if !errors.Is(err, connector.ErrResyncRequired) || !strings.Contains(err.Error(), "a new slot was created") {
		t.Fatalf("missing slot with stored position = %v, want ErrResyncRequired", err)
	}
	waitInactive(t, db, slot)
	if slotConfirmed(t, db, slot) == 0 {
		t.Fatal("no replacement slot was created")
	}
	mustExec(t, db, `INSERT INTO clients (name) VALUES ('after resync')`)
	reset, err := c.CursorAt("cdc", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	sink := &recordingSink{}
	run := startCDC(t, c, reset, sink)
	waitFor(t, "the change made after the resync", func() bool { return len(sink.withRecords()) == 1 })
	if err := run.stop(t); err != nil {
		t.Fatal(err)
	}
	waitInactive(t, db, slot)
	if _, err := c.CursorAt("poll", time.Now()); err == nil {
		t.Fatal("CursorAt accepted an unknown stream")
	}

	// A slot that confirmed beyond the stored position (recreated, or
	// advanced by another consumer) cannot serve the gap.
	stored := sink.withRecords()[0].pos
	mustExec(t, db, `INSERT INTO clients (name) VALUES ('gap')`)
	// synchronous_commit may be off: wait until the WAL is flushed, since a
	// slot cannot be advanced beyond the flush position.
	waitFor(t, "the slot to be advanced past the stored position", func() bool {
		mustExec(t, db, `SELECT pg_replication_slot_advance($1, pg_current_wal_flush_lsn())`, slot)
		return slotConfirmed(t, db, slot) > stored
	})
	err = c.RunCDC(ctx, encodePosition(stored), &recordingSink{})
	if !errors.Is(err, connector.ErrResyncRequired) || !strings.Contains(err.Error(), "beyond the stored position") {
		t.Fatalf("slot ahead of stored position = %v, want ErrResyncRequired", err)
	}

	// create_slot: false with no slot and no position.
	db2 := testkit.NewDB(t)
	mustExec(t, db2, clientsDDL)
	slot2 := uniqueSlot(t, db2)
	c2 := newTestConnector(t, db2, clientsSettings(slot2)+"create_slot: false\n")
	if err := c2.RunCDC(ctx, nil, &recordingSink{}); !errors.Is(err, connector.ErrResyncRequired) || !strings.Contains(err.Error(), "create_slot is false") {
		t.Fatalf("create_slot false = %v", err)
	}
}

func TestCDCRequiresUsablePublication(t *testing.T) {
	db := testkit.NewDB(t)
	mustExec(t, db, `CREATE TABLE public.clients (id bigserial PRIMARY KEY, name text, notes text, domain text, amount numeric, updated_at timestamptz, conduit_id uuid UNIQUE);
ALTER TABLE public.clients REPLICA IDENTITY NOTHING;
CREATE PUBLICATION conduit_ops FOR TABLE public.clients (id, name) WITH (publish = 'insert, update');`)
	slot := uniqueSlot(t, db)
	c := newTestConnector(t, db, clientsSettings(slot))
	err := c.RunCDC(context.Background(), nil, &recordingSink{})
	if connector.ClassOf(err) != connector.ClassUnavailable {
		t.Fatalf("class = %v (%v), want unavailable", connector.ClassOf(err), err)
	}
	for _, want := range []string{"must publish insert, update and delete", `column "notes" is excluded`, "REPLICA IDENTITY NOTHING"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}

	c2 := newTestConnector(t, db, strings.Replace(clientsSettings(slot), "conduit_ops", "missing_pub", 1))
	if err := c2.RunCDC(context.Background(), nil, &recordingSink{}); err == nil || !strings.Contains(err.Error(), `publication "missing_pub" does not exist`) {
		t.Fatalf("missing publication = %v", err)
	}
}

func TestCDCLargeTransactionChunksDoNotAdvancePosition(t *testing.T) {
	db := testkit.NewDB(t)
	mustExec(t, db, clientsDDL)
	slot := uniqueSlot(t, db)
	c := newTestConnector(t, db, clientsSettings(slot)+"max_buffered_records: 3\n")
	sink := &recordingSink{}
	run := startAndWaitActive(t, c, db, slot, nil, sink)
	mustExec(t, db, `INSERT INTO clients (name) VALUES ('before')`)
	waitFor(t, "the first transaction", func() bool { return len(sink.withRecords()) == 1 })
	before := sink.withRecords()[0].pos
	mustExec(t, db, `INSERT INTO clients (name) SELECT 'bulk ' || i FROM generate_series(1, 7) i`)
	waitFor(t, "the bulk transaction", func() bool { return recordCount(sink.withRecords()) == 8 })
	if err := run.stop(t); err != nil {
		t.Fatal(err)
	}
	cs := sink.withRecords()[1:]
	if len(cs) != 3 || len(cs[0].records) != 3 || len(cs[1].records) != 3 || len(cs[2].records) != 1 {
		t.Fatalf("bulk delivered as %d commits", len(cs))
	}
	// Chunks carry the position before the transaction (possibly advanced
	// by idle WAL, never into the transaction); only the final batch
	// carries the transaction's end.
	commit := pglogrepl.LSN(cs[2].records[0].Version)
	for i, cm := range cs[:2] {
		if cm.pos < before || cm.pos > commit {
			t.Fatalf("chunk %d stored position %s, want within [%s, %s]", i, cm.pos, before, commit)
		}
	}
	if cs[2].pos <= commit {
		t.Fatalf("final batch position %s not past the commit %s", cs[2].pos, commit)
	}
}

// ackLagBytes reads conduit_cdc_ack_lag_bytes for the connection from reg;
// ok is false when the series is not exported.
func ackLagBytes(t *testing.T, reg *prometheus.Registry, connection string) (float64, bool) {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "conduit_cdc_ack_lag_bytes" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "connection" && lp.GetValue() == connection {
					return m.GetGauge().GetValue(), true
				}
			}
		}
	}
	return 0, false
}

// insertWAL is the WAL insert position: with asynchronous commit the write
// position (which the gauge uses) reaches it shortly after.
func insertWAL(t *testing.T, db *testkit.TestDB) pglogrepl.LSN {
	t.Helper()
	var s string
	if err := db.Pool.QueryRow(context.Background(), `SELECT pg_current_wal_insert_lsn()::text`).Scan(&s); err != nil {
		t.Fatal(err)
	}
	l, err := pglogrepl.ParseLSN(s)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// The ack lag gauge must keep measuring while the stream is not running:
// backpressure and failing sink commits both stop the stream, and those are
// the conditions under which the slot pins WAL on the source database.
func TestCDCAckLagGaugeTracksUnconfirmedWAL(t *testing.T) {
	db := testkit.NewDB(t)
	mustExec(t, db, clientsDDL)
	slot := uniqueSlot(t, db)
	t.Setenv(testDSNEnv, db.URL)
	reg := prometheus.NewRegistry()
	cc, err := New(connectionFromYAML(t, "ops", "dsn: ${env:"+testDSNEnv+"}\n"+clientsSettings(slot)),
		connector.Deps{Logger: testLogger(), Metrics: telemetry.NewMetrics(reg)})
	if err != nil {
		t.Fatal(err)
	}
	c := cc.(*Connector)
	t.Cleanup(func() { _ = c.Close() })

	// The cluster is shared, so other sessions keep producing WAL; "caught
	// up" means well below the volume this test generates while stopped.
	const caughtUp = 1 << 20

	sink := &recordingSink{}
	run := startAndWaitActive(t, c, db, slot, nil, sink)
	mustExec(t, db, `INSERT INTO clients (name) VALUES ('one')`)
	waitFor(t, "the transaction to be committed", func() bool { return len(sink.withRecords()) == 1 })
	waitFor(t, "the gauge to report a caught-up slot", func() bool {
		v, ok := ackLagBytes(t, reg, "ops")
		return ok && v < caughtUp
	})

	// The stream stops, as it does under backpressure. WAL written now is
	// retained for the slot, and the gauge has to show it.
	if err := run.stop(t); err != nil {
		t.Fatal(err)
	}
	waitInactive(t, db, slot)
	before := insertWAL(t, db)
	mustExec(t, db, `INSERT INTO unrelated (payload) SELECT repeat(md5(i::text), 4) FROM generate_series(1, 30000) i`)
	generated := float64(insertWAL(t, db) - before)
	if generated < 2*caughtUp {
		t.Fatalf("generated only %.0f bytes of WAL", generated)
	}
	waitFor(t, "the gauge to cover the WAL written while stopped", func() bool {
		v, _ := ackLagBytes(t, reg, "ops")
		return v >= generated
	})
	if confirmed := slotConfirmed(t, db, slot); confirmed > before {
		t.Fatalf("slot confirmed %s while the stream was stopped (before %s)", confirmed, before)
	}

	// Resumed, the stream confirms past the unrelated WAL and the gauge falls.
	stored, _ := sink.last()
	run = startCDC(t, c, encodePosition(stored.pos), sink)
	waitFor(t, "the gauge to fall after the stream confirms", func() bool {
		v, ok := ackLagBytes(t, reg, "ops")
		return ok && v < caughtUp
	})
	if err := run.stop(t); err != nil {
		t.Fatal(err)
	}

	// A closed connector withdraws the series rather than leaving a frozen value.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if v, ok := ackLagBytes(t, reg, "ops"); ok {
		t.Fatalf("gauge still exported after Close: %v", v)
	}
}
