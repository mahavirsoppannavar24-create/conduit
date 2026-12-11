package postgres

import (
	"fmt"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/conduitsync/conduit/internal/connector"
)

// decoder turns pgoutput (protocol version 1) messages into per-transaction
// record batches. It performs no I/O: kinds of column types are resolved by
// the kindOf callback when a Relation message arrives.
//
// Positions. A transaction is identified by two LSNs: its commit record
// (Begin.FinalLSN = Commit.CommitLSN) and the end of that record
// (Commit.TransactionEndLSN). The stored position is the end LSN of the last
// durably committed transaction (or a later WAL position reached while idle),
// and it is what the standby status update confirms. On restart PostgreSQL
// itself skips transactions whose commit LSN is below the confirmed position;
// the decoder repeats that rule against the position Conduit stored, because
// the stored position may be ahead of what the slot has confirmed (crash after
// the sink commit, before the status update). Every position is a record
// boundary, so "commit LSN < position" and "end LSN <= position" select the
// same transactions; the decoder checks the first at Begin, to avoid buffering
// a skipped transaction, and asserts the second at Commit.
//
// Record versions are commit LSNs: monotonic per row because commits of
// conflicting row changes are serialized, and comparable with the versions
// of every other transaction.
type decoder struct {
	tables map[relName]*table
	kindOf func(oid uint32) (kind, error)
	start  pglogrepl.LSN
	max    int

	rels map[uint32]*relation

	inTxn      bool
	skip       bool
	commitLSN  pglogrepl.LSN
	commitTime time.Time
	buf        []connector.Record
	idx        map[string]int
	chunked    bool  // records of the current transaction were already delivered
	truncated  error // set when the current transaction truncated a configured table
}

type relName struct{ schema, name string }

// relation is the current shape of a published table.
type relation struct {
	t     *table // nil when the table is not configured
	pos   map[string]int
	kinds map[string]kind
	pkPos int
	name  relName
	ncols int
}

// batchKind says what the caller must do with a decoder output.
type batchKind uint8

const (
	batchNone   batchKind = iota
	batchChunk            // deliver Records without advancing the position
	batchCommit           // deliver Records (possibly none) and advance to End
)

type batch struct {
	kind    batchKind
	records []connector.Record
	end     pglogrepl.LSN
	commit  pglogrepl.LSN
	// chunked reports, for batchCommit, that earlier chunks of the same
	// transaction were delivered; the position must then be committed even
	// when the final batch is empty.
	chunked bool
	// resync, for batchCommit, is the error to return after the batch and
	// its position have been committed and acknowledged (TRUNCATE).
	resync error
}

func newDecoder(tables map[string]*table, kindOf func(uint32) (kind, error), start pglogrepl.LSN, max int) *decoder {
	byName := make(map[relName]*table, len(tables))
	for _, t := range tables {
		byName[relName{t.schema, t.name}] = t
	}
	return &decoder{tables: byName, kindOf: kindOf, start: start, max: max, rels: map[uint32]*relation{}}
}

func (d *decoder) inTransaction() bool { return d.inTxn }

// handle consumes one logical replication message.
func (d *decoder) handle(m pglogrepl.Message) (batch, error) {
	switch m := m.(type) {
	case *pglogrepl.RelationMessage:
		return batch{}, d.relation(m)
	case *pglogrepl.BeginMessage:
		if d.inTxn {
			return batch{}, fmt.Errorf("protocol: Begin for commit %s inside transaction %s", m.FinalLSN, d.commitLSN)
		}
		d.inTxn = true
		d.commitLSN = m.FinalLSN
		d.commitTime = m.CommitTime.UTC()
		d.skip = m.FinalLSN < d.start
		d.buf = nil
		d.idx = map[string]int{}
		d.chunked = false
		d.truncated = nil
		return batch{}, nil
	case *pglogrepl.CommitMessage:
		if !d.inTxn {
			return batch{}, fmt.Errorf("protocol: Commit %s outside a transaction", m.CommitLSN)
		}
		if m.CommitLSN != d.commitLSN {
			return batch{}, fmt.Errorf("protocol: Commit %s does not match Begin %s", m.CommitLSN, d.commitLSN)
		}
		d.inTxn = false
		recs := d.buf
		d.buf, d.idx = nil, nil
		if d.skip || m.TransactionEndLSN <= d.start {
			return batch{}, nil
		}
		return batch{kind: batchCommit, records: recs, end: m.TransactionEndLSN, commit: m.CommitLSN, chunked: d.chunked, resync: d.truncated}, nil
	case *pglogrepl.InsertMessage:
		return d.change(m.RelationID, func(r *relation) error {
			rec, err := d.tuple(r, m.Tuple)
			if err != nil {
				return err
			}
			return d.add(rec)
		})
	case *pglogrepl.UpdateMessage:
		return d.change(m.RelationID, func(r *relation) error {
			rec, err := d.tuple(r, m.NewTuple)
			if err != nil {
				return err
			}
			if m.OldTuple != nil {
				// The old key is sent only when the replica identity changed
				// ('K') or for REPLICA IDENTITY FULL ('O'). A changed primary
				// key means the old record no longer exists.
				oldID, err := d.key(r, m.OldTuple)
				if err != nil {
					return err
				}
				if oldID != rec.ID {
					if err := d.add(d.tombstone(r, oldID)); err != nil {
						return err
					}
				}
			}
			return d.add(rec)
		})
	case *pglogrepl.DeleteMessage:
		return d.change(m.RelationID, func(r *relation) error {
			id, err := d.key(r, m.OldTuple)
			if err != nil {
				return err
			}
			return d.add(d.tombstone(r, id))
		})
	case *pglogrepl.TruncateMessage:
		if !d.inTxn || d.skip {
			return batch{}, nil
		}
		// TRUNCATE removes rows without row-level events, so the stream can
		// no longer describe the table. The rest of the transaction is still
		// decoded and committed together with a position past it, and only
		// then is the resynchronization reported: the reconciliation that
		// follows finds the removed rows, and the stream resumes after the
		// truncate instead of meeting it again on every restart.
		for _, id := range m.RelationIDs {
			r, ok := d.rels[id]
			if !ok || r.t == nil || d.truncated != nil {
				continue
			}
			d.truncated = fmt.Errorf("%w: TRUNCATE of %s.%s (object type %q) in the transaction committing at %s removed rows without row-level change events; "+
				"a full reconciliation of the object type is required (exclude truncate from the publication with publish = 'insert, update, delete' to make this impossible)",
				connector.ErrResyncRequired, r.name.schema, r.name.name, r.t.objectType, d.commitLSN)
		}
		return batch{}, nil
	}
	// Origin, Type and logical decoding messages carry nothing Conduit uses.
	return batch{}, nil
}

func (d *decoder) relation(m *pglogrepl.RelationMessage) error {
	name := relName{m.Namespace, m.RelationName}
	r := &relation{t: d.tables[name], name: name, ncols: len(m.Columns), pkPos: -1}
	d.rels[m.RelationID] = r
	if r.t == nil {
		return nil
	}
	r.pos = map[string]int{}
	r.kinds = map[string]kind{}
	for i, c := range m.Columns {
		r.pos[c.Name] = i
		if c.Name == r.t.pk {
			r.pkPos = i
		}
	}
	for _, cn := range r.t.columns {
		i, ok := r.pos[cn]
		if !ok {
			// A configured column vanished (dropped or renamed). Silently
			// omitting it would read as "unchanged" or "null" downstream;
			// stopping surfaces the schema change to the operator.
			return fmt.Errorf("replicated relation %s.%s has no column %q configured for object type %q (column dropped, renamed, or excluded by the publication column list)",
				name.schema, name.name, cn, r.t.objectType)
		}
		k, err := d.kindOf(m.Columns[i].DataType)
		if err != nil {
			return err
		}
		r.kinds[cn] = k
	}
	return nil
}

func (d *decoder) change(relID uint32, fn func(*relation) error) (batch, error) {
	if !d.inTxn {
		return batch{}, fmt.Errorf("protocol: row change outside a transaction")
	}
	if d.skip {
		return batch{}, nil
	}
	r, ok := d.rels[relID]
	if !ok {
		return batch{}, fmt.Errorf("protocol: change for relation %d before its Relation message", relID)
	}
	if r.t == nil {
		return batch{}, nil
	}
	if err := fn(r); err != nil {
		return batch{}, err
	}
	if len(d.buf) >= d.max {
		recs := d.buf
		d.buf, d.idx = nil, map[string]int{}
		d.chunked = true
		return batch{kind: batchChunk, records: recs, commit: d.commitLSN}, nil
	}
	return batch{}, nil
}

// tuple decodes a new-row tuple into a record. Unchanged TOASTed values
// ('u') are not sent by PostgreSQL; their columns are left out of Data and
// the record is marked Partial so the merge keeps their shadow.
func (d *decoder) tuple(r *relation, td *pglogrepl.TupleData) (connector.Record, error) {
	if td == nil {
		return connector.Record{}, fmt.Errorf("protocol: missing tuple for %s.%s", r.name.schema, r.name.name)
	}
	rec := connector.Record{
		ObjectType:    r.t.objectType,
		Version:       int64(d.commitLSN),
		ModifiedAt:    d.commitTime,
		Data:          make(map[string]any, len(r.t.columns)),
		PayloadSchema: 1,
	}
	for _, cn := range r.t.columns {
		i := r.pos[cn]
		if i >= len(td.Columns) {
			return connector.Record{}, fmt.Errorf("protocol: tuple of %s.%s has %d columns, relation has %d", r.name.schema, r.name.name, len(td.Columns), r.ncols)
		}
		tc := td.Columns[i]
		switch tc.DataType {
		case pglogrepl.TupleDataTypeNull:
			rec.Data[cn] = nil
		case pglogrepl.TupleDataTypeToast:
			rec.Partial = true
		case pglogrepl.TupleDataTypeText:
			v, err := decodeText(r.kinds[cn], string(tc.Data))
			if err != nil {
				return connector.Record{}, fmt.Errorf("%s.%s column %s: %w", r.name.schema, r.name.name, cn, err)
			}
			rec.Data[cn] = v
			if cn == r.t.pk {
				rec.ID = string(tc.Data)
			}
		default:
			return connector.Record{}, fmt.Errorf("protocol: unexpected tuple data type %q (binary mode is not requested)", tc.DataType)
		}
	}
	if rec.ID == "" {
		return connector.Record{}, fmt.Errorf("%s.%s: row without a primary key value", r.name.schema, r.name.name)
	}
	return rec, nil
}

// key extracts the primary key text from an old-key or old-row tuple.
func (d *decoder) key(r *relation, td *pglogrepl.TupleData) (string, error) {
	if td == nil || r.pkPos < 0 || r.pkPos >= len(td.Columns) {
		return "", fmt.Errorf("%s.%s: delete or key change without the primary key in the old tuple; the replica identity must cover %q",
			r.name.schema, r.name.name, r.t.pk)
	}
	tc := td.Columns[r.pkPos]
	if tc.DataType != pglogrepl.TupleDataTypeText {
		return "", fmt.Errorf("%s.%s: old tuple does not carry primary key %q; the replica identity must cover it",
			r.name.schema, r.name.name, r.t.pk)
	}
	return string(tc.Data), nil
}

func (d *decoder) tombstone(r *relation, id string) connector.Record {
	return connector.Record{
		ObjectType:    r.t.objectType,
		ID:            id,
		Version:       int64(d.commitLSN),
		ModifiedAt:    d.commitTime,
		Deleted:       true,
		PayloadSchema: 1,
	}
}

// add appends rec to the transaction buffer, folding repeated changes of one
// row into its final state. Rows changed several times in one transaction
// never existed in their intermediate states for any other transaction, and
// all changes share one version, so only the last state is meaningful. A
// Partial update is completed from an earlier full image of the same row in
// the same transaction when there is one.
func (d *decoder) add(rec connector.Record) error {
	key := rec.ObjectType + "\x00" + rec.ID
	i, ok := d.idx[key]
	if !ok {
		d.idx[key] = len(d.buf)
		d.buf = append(d.buf, rec)
		return nil
	}
	prev := d.buf[i]
	if rec.Partial && !prev.Deleted {
		merged := make(map[string]any, len(prev.Data)+len(rec.Data))
		for k, v := range prev.Data {
			merged[k] = v
		}
		for k, v := range rec.Data {
			merged[k] = v
		}
		rec.Data = merged
		rec.Partial = prev.Partial
	}
	d.buf[i] = rec
	return nil
}
