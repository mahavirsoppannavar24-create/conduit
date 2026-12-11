package migrations_test

import (
	"context"
	"testing"

	"github.com/conduitsync/conduit/internal/store/migrations"
	"github.com/conduitsync/conduit/internal/testkit"
)

func TestApplyIsIdempotentAndEnforcesInvariants(t *testing.T) {
	db := testkit.NewDB(t) // applies migrations once
	ctx := context.Background()
	again, err := migrations.Apply(ctx, db.Pool)
	if err != nil || len(again) != 0 {
		t.Fatalf("second apply: %v %v", again, err)
	}
	var n int
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM information_schema.tables WHERE table_schema = 'conduit'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n < 20 {
		t.Fatalf("only %d tables in schema conduit", n)
	}

	// The storage-level no-duplicate-create invariant.
	_, err = db.Pool.Exec(ctx, `
INSERT INTO conduit.entities (id, tenant_id, entity_type, pipeline, schema_version, mapping_version)
VALUES ('00000000-0000-4000-8000-000000000001', 't', 'client', 'p', 1, 1);
INSERT INTO conduit.intents (id, tenant_id, entity_id, connection_id, object_type, kind, lane_seq, state, patch, fields, next_attempt_at, fence)
VALUES ('00000000-0000-4000-8000-0000000000a1', 't', '00000000-0000-4000-8000-000000000001', 'books', 'customer', 'create', 1, 'unknown', '[]', '{}', now(), 1)`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Pool.Exec(ctx, `
INSERT INTO conduit.intents (id, tenant_id, entity_id, connection_id, object_type, kind, lane_seq, state, patch, fields, next_attempt_at, fence)
VALUES ('00000000-0000-4000-8000-0000000000a2', 't', '00000000-0000-4000-8000-000000000001', 'books', 'customer', 'create', 2, 'planned', '[]', '{}', now(), 2)`)
	if err == nil {
		t.Fatal("second non-superseded create in a lane was accepted")
	}
}
