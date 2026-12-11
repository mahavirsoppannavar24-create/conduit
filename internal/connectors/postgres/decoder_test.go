package postgres

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/conduitsync/conduit/internal/connector"
)

// The decoder tests drive the transaction state machine with pgoutput
// messages built directly from pglogrepl's message types, covering paths
// that a live server produces only under specific timing (restart skips,
// chunked large transactions, key changes).

func testTables(t *testing.T) map[string]*table {
	t.Helper()
	tb, err := newTable("client", tableSettings{Table: "clients", PrimaryKey: "id", IdentityColumn: "conduit_id",
		Columns: []string{"name", "notes"}})
	if err != nil {
		t.Fatal(err)
	}
	return map[string]*table{"client": tb}
}

func relationMsg(id uint32, ns, name string, cols ...string) *pglogrepl.RelationMessage {
	m := &pglogrepl.RelationMessage{RelationID: id, Namespace: ns, RelationName: name, ColumnNum: uint16(len(cols))}
	for _, c := range cols {
		oid := uint32(pgtype.TextOID)
		if c == "id" {
			oid = pgtype.Int8OID
		}
		m.Columns = append(m.Columns, &pglogrepl.RelationMessageColumn{Name: c, DataType: oid})
	}
	return m
}

// tup builds a tuple: "<nil>" is NULL, "<toast>" an unchanged TOAST value.
func tup(vals ...string) *pglogrepl.TupleData {
	td := &pglogrepl.TupleData{ColumnNum: uint16(len(vals))}
	for _, v := range vals {
		switch v {
		case "<nil>":
			td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeNull})
		case "<toast>":
			td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeToast})
		default:
			td.Columns = append(td.Columns, &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeText, Length: uint32(len(v)), Data: []byte(v)})
		}
	}
	return td
}

var commitTime = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

func begin(commit pglogrepl.LSN) *pglogrepl.BeginMessage {
	return &pglogrepl.BeginMessage{FinalLSN: commit, CommitTime: commitTime, Xid: 7}
}

func commitMsg(commit, end pglogrepl.LSN) *pglogrepl.CommitMessage {
	return &pglogrepl.CommitMessage{CommitLSN: commit, TransactionEndLSN: end, CommitTime: commitTime}
}

func feed(t *testing.T, d *decoder, msgs ...pglogrepl.Message) []batch {
	t.Helper()
	var out []batch
	for _, m := range msgs {
		b, err := d.handle(m)
		if err != nil {
			t.Fatalf("handle %T: %v", m, err)
		}
		if b.kind != batchNone {
			out = append(out, b)
		}
	}
	return out
}

func builtinOnly(oid uint32) (kind, error) { k, _ := builtinKind(oid); return k, nil }

// Columns are deliberately in a different order than configured, and the
// table has an extra column that is not configured.
var clientsRel = relationMsg(16400, "public", "clients", "notes", "id", "extra", "name", "conduit_id")

func TestDecoderOneBatchPerCommitWithFinalRowState(t *testing.T) {
	d := newDecoder(testTables(t), builtinOnly, 0, 100)
	bs := feed(t, d,
		clientsRel,
		begin(0x100),
		&pglogrepl.InsertMessage{RelationID: 16400, Tuple: tup("n1", "1", "x", "Acme", "e1")},
		&pglogrepl.InsertMessage{RelationID: 16400, Tuple: tup("<nil>", "2", "x", "Beta", "e2")},
		&pglogrepl.UpdateMessage{RelationID: 16400, NewTuple: tup("n1", "1", "x", "Acme Corp", "e1")},
		&pglogrepl.DeleteMessage{RelationID: 16400, OldTupleType: 'K', OldTuple: tup("<nil>", "2", "<nil>", "<nil>", "<nil>")},
		commitMsg(0x100, 0x130),
	)
	if len(bs) != 1 || bs[0].kind != batchCommit {
		t.Fatalf("batches = %+v, want one commit", bs)
	}
	b := bs[0]
	if b.end != 0x130 || b.commit != 0x100 {
		t.Fatalf("end/commit = %s/%s", b.end, b.commit)
	}
	if len(b.records) != 2 {
		t.Fatalf("records = %+v, want 2 (row 1 final state, row 2 tombstone)", b.records)
	}
	r1, r2 := b.records[0], b.records[1]
	if r1.ID != "1" || r1.Data["name"] != "Acme Corp" || r1.Data["id"] != json.Number("1") || r1.Partial || r1.Deleted {
		t.Fatalf("row 1 = %+v", r1)
	}
	if _, ok := r1.Data["extra"]; ok {
		t.Fatal("unconfigured column leaked into Data")
	}
	if !r2.Deleted || r2.ID != "2" || r2.Data != nil {
		t.Fatalf("row 2 = %+v, want tombstone", r2)
	}
	for _, r := range b.records {
		if r.Version != 0x100 || !r.ModifiedAt.Equal(commitTime) || r.ObjectType != "client" || r.PayloadSchema != 1 {
			t.Fatalf("record metadata = %+v", r)
		}
	}
	if d.inTransaction() {
		t.Fatal("decoder still in a transaction after Commit")
	}
}

func TestDecoderSkipsTransactionsAtOrBeforeStart(t *testing.T) {
	// The stored position is the end of the transaction committed at 0x100.
	d := newDecoder(testTables(t), builtinOnly, 0x130, 100)
	bs := feed(t, d,
		clientsRel,
		begin(0x100),
		&pglogrepl.InsertMessage{RelationID: 16400, Tuple: tup("n", "1", "x", "Acme", "e1")},
		commitMsg(0x100, 0x130),
		// A transaction whose commit record starts exactly at the stored
		// position (it began before the previous one committed) is new.
		begin(0x130),
		&pglogrepl.InsertMessage{RelationID: 16400, Tuple: tup("n", "2", "x", "Beta", "e2")},
		commitMsg(0x130, 0x160),
	)
	if len(bs) != 1 || len(bs[0].records) != 1 || bs[0].records[0].ID != "2" {
		t.Fatalf("batches = %+v, want only the transaction committing at the start position", bs)
	}
	if bs[0].records[0].Version != 0x130 {
		t.Fatalf("version = %x", bs[0].records[0].Version)
	}
}

func TestDecoderPartialToastAndInTransactionCompletion(t *testing.T) {
	d := newDecoder(testTables(t), builtinOnly, 0, 100)
	bs := feed(t, d,
		clientsRel,
		begin(0x200),
		&pglogrepl.UpdateMessage{RelationID: 16400, NewTuple: tup("<toast>", "1", "x", "Renamed", "e1")},
		commitMsg(0x200, 0x230),
		begin(0x300),
		&pglogrepl.InsertMessage{RelationID: 16400, Tuple: tup("long", "2", "x", "Beta", "e2")},
		&pglogrepl.UpdateMessage{RelationID: 16400, NewTuple: tup("<toast>", "2", "x", "Beta 2", "e2")},
		commitMsg(0x300, 0x330),
	)
	if len(bs) != 2 {
		t.Fatalf("batches = %d", len(bs))
	}
	p := bs[0].records[0]
	if !p.Partial {
		t.Fatal("update with an unchanged TOAST column is not Partial")
	}
	if _, ok := p.Data["notes"]; ok {
		t.Fatal("unchanged TOAST column present in Data")
	}
	if p.Data["name"] != "Renamed" {
		t.Fatalf("partial data = %v", p.Data)
	}
	full := bs[1].records[0]
	if full.Partial || full.Data["notes"] != "long" || full.Data["name"] != "Beta 2" {
		t.Fatalf("insert+partial update in one transaction = %+v, want completed full image", full)
	}
}

func TestDecoderPrimaryKeyChangeEmitsTombstone(t *testing.T) {
	d := newDecoder(testTables(t), builtinOnly, 0, 100)
	bs := feed(t, d,
		clientsRel,
		begin(0x400),
		&pglogrepl.UpdateMessage{RelationID: 16400, OldTupleType: 'K', OldTuple: tup("<nil>", "5", "<nil>", "<nil>", "<nil>"),
			NewTuple: tup("n", "6", "x", "Moved", "e5")},
		commitMsg(0x400, 0x430),
	)
	recs := bs[0].records
	if len(recs) != 2 || !recs[0].Deleted || recs[0].ID != "5" || recs[1].ID != "6" || recs[1].Deleted {
		t.Fatalf("records = %+v, want tombstone 5 then row 6", recs)
	}
}

func TestDecoderChunksLargeTransactions(t *testing.T) {
	d := newDecoder(testTables(t), builtinOnly, 0, 3)
	msgs := []pglogrepl.Message{clientsRel, begin(0x500)}
	for i := 1; i <= 7; i++ {
		id := string(rune('0' + i))
		msgs = append(msgs, &pglogrepl.InsertMessage{RelationID: 16400, Tuple: tup("n", id, "x", "row", "e"+id)})
	}
	msgs = append(msgs, commitMsg(0x500, 0x600))
	bs := feed(t, d, msgs...)
	if len(bs) != 3 {
		t.Fatalf("batches = %d, want 2 chunks and a commit", len(bs))
	}
	if bs[0].kind != batchChunk || len(bs[0].records) != 3 || bs[1].kind != batchChunk || len(bs[1].records) != 3 {
		t.Fatalf("chunks = %+v", bs[:2])
	}
	if bs[2].kind != batchCommit || len(bs[2].records) != 1 || !bs[2].chunked || bs[2].end != 0x600 {
		t.Fatalf("final = %+v", bs[2])
	}
}

func TestDecoderTruncateCompletesTransactionThenRequiresResync(t *testing.T) {
	d := newDecoder(testTables(t), builtinOnly, 0, 100)
	other := relationMsg(16500, "public", "audit", "id")
	bs := feed(t, d, clientsRel, other, begin(0x700),
		&pglogrepl.TruncateMessage{RelationNum: 1, RelationIDs: []uint32{16500}})
	if len(bs) != 0 || d.truncated != nil {
		t.Fatal("truncate of an unconfigured table affected the stream")
	}
	bs = feed(t, d,
		&pglogrepl.TruncateMessage{RelationNum: 1, RelationIDs: []uint32{16400}},
		// Changes after the truncate in the same transaction are still kept.
		&pglogrepl.InsertMessage{RelationID: 16400, Tuple: tup("n", "9", "x", "After", "e9")},
		commitMsg(0x700, 0x730),
	)
	if len(bs) != 1 || bs[0].kind != batchCommit || bs[0].end != 0x730 || len(bs[0].records) != 1 || bs[0].records[0].ID != "9" {
		t.Fatalf("batches = %+v, want the transaction delivered with its end position", bs)
	}
	err := bs[0].resync
	if !errors.Is(err, connector.ErrResyncRequired) || !strings.Contains(err.Error(), "TRUNCATE of public.clients") {
		t.Fatalf("resync = %v, want ErrResyncRequired naming the table", err)
	}
	// The next transaction starts clean.
	bs = feed(t, d, begin(0x800), commitMsg(0x800, 0x830))
	if bs[0].resync != nil {
		t.Fatal("truncate state leaked into the next transaction")
	}
}

func TestDecoderIgnoresUnconfiguredTables(t *testing.T) {
	d := newDecoder(testTables(t), builtinOnly, 0, 100)
	bs := feed(t, d,
		relationMsg(16500, "public", "audit", "id"),
		begin(0x800),
		&pglogrepl.InsertMessage{RelationID: 16500, Tuple: tup("1")},
		commitMsg(0x800, 0x830),
	)
	if len(bs) != 1 || len(bs[0].records) != 0 || bs[0].end != 0x830 {
		t.Fatalf("batches = %+v, want an empty commit that still advances", bs)
	}
}

func TestDecoderRejectsSchemaDriftAndProtocolErrors(t *testing.T) {
	d := newDecoder(testTables(t), builtinOnly, 0, 100)
	if _, err := d.handle(relationMsg(16400, "public", "clients", "id", "name", "conduit_id")); err == nil || !strings.Contains(err.Error(), `no column "notes"`) {
		t.Fatalf("dropped configured column: err = %v", err)
	}

	d = newDecoder(testTables(t), builtinOnly, 0, 100)
	if _, err := d.handle(commitMsg(1, 2)); err == nil {
		t.Fatal("Commit outside a transaction accepted")
	}
	if _, err := d.handle(begin(0x10)); err != nil {
		t.Fatal(err)
	}
	if _, err := d.handle(&pglogrepl.InsertMessage{RelationID: 99, Tuple: tup("x")}); err == nil {
		t.Fatal("change for an unknown relation accepted")
	}
	if _, err := d.handle(begin(0x20)); err == nil {
		t.Fatal("nested Begin accepted")
	}
	if _, err := d.handle(commitMsg(0x11, 0x30)); err == nil {
		t.Fatal("Commit LSN differing from Begin accepted")
	}

	d = newDecoder(testTables(t), builtinOnly, 0, 100)
	feed(t, d, clientsRel, begin(0x10))
	if _, err := d.handle(&pglogrepl.DeleteMessage{RelationID: 16400, OldTupleType: 'K', OldTuple: tup("<nil>", "<nil>", "<nil>", "<nil>", "<nil>")}); err == nil {
		t.Fatal("delete without a primary key accepted")
	}
}

func TestPositionEncoding(t *testing.T) {
	l, ok, err := decodePosition(encodePosition(0x16B3748))
	if err != nil || !ok || l != 0x16B3748 {
		t.Fatalf("round trip = %s %v %v", l, ok, err)
	}
	for _, raw := range []string{"", "null"} {
		if _, ok, err := decodePosition(json.RawMessage(raw)); ok || err != nil {
			t.Fatalf("%q: ok=%v err=%v", raw, ok, err)
		}
	}
	for _, raw := range []string{`{"lsn":"zz"}`, `[1]`} {
		if _, _, err := decodePosition(json.RawMessage(raw)); err == nil {
			t.Fatalf("%q accepted", raw)
		}
	}
}
