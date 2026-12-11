package postgres

import (
	"strings"
	"testing"

	"github.com/conduitsync/conduit/internal/connector"
)

const minimalTables = `tables:
  client: {table: clients, primary_key: id, identity_column: conduit_id, columns: [name]}
`

func TestNewValidatesSettings(t *testing.T) {
	t.Setenv("CONDUIT_PG_SETTINGS_TEST_DSN", "postgres://u@127.0.0.1:1/db?sslmode=disable")
	dsn := "dsn: ${env:CONDUIT_PG_SETTINGS_TEST_DSN}\n"
	cases := []struct {
		name, yaml, want string
	}{
		{"missing dsn", minimalTables, "settings.dsn is required"},
		{"unset dsn variable", "dsn: ${env:CONDUIT_PG_SETTINGS_TEST_UNSET}\n" + minimalTables, "CONDUIT_PG_SETTINGS_TEST_UNSET is not set"},
		{"literal dsn", "dsn: postgres://u:p@h/db\n" + minimalTables, "environment references"},
		{"no tables", dsn, "at least one object type"},
		{"unknown key", dsn + "bogus: 1\n" + minimalTables, "bogus"},
		{"missing primary key", dsn + "tables:\n  client: {table: clients}\n", "primary_key is required"},
		{"bad column name", dsn + "tables:\n  client: {table: clients, primary_key: id, columns: [a.b]}\n", "cannot address"},
		{"duplicate table", dsn + "tables:\n  a: {table: t, primary_key: id}\n  b: {schema: public, table: t, primary_key: id}\n", "both map table public.t"},
		{"bad slot", dsn + "slot: Bad-Slot\n" + minimalTables, "not a valid replication slot name"},
		{"tiny status interval", dsn + "status_interval: 1ms\n" + minimalTables, "at least 100ms"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := New(connectionFromYAML(t, "ops", c.yaml), connector.Deps{Logger: testLogger()})
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want it to contain %q", err, c.want)
			}
			if strings.Contains(err.Error(), "postgres://u:p@") {
				t.Fatalf("error leaks the dsn: %v", err)
			}
		})
	}

	got, err := New(connectionFromYAML(t, "ops-db", dsn+minimalTables), connector.Deps{Logger: testLogger()})
	if err != nil {
		t.Fatal(err)
	}
	c := got.(*Connector)
	defer c.Close()
	if c.slot != "conduit_ops_db" || !c.createSlot || c.statusInterval != defaultStatusInterval {
		t.Fatalf("defaults: slot %q create %v interval %v", c.slot, c.createSlot, c.statusInterval)
	}
	caps := c.Capabilities()
	if caps.CDC {
		t.Fatal("CDC capability without a publication")
	}
	if !caps.Fetch || !caps.List || !caps.Write || !caps.Lookup || caps.Create != connector.CreateUpsert ||
		!caps.ConditionalUpdate || !caps.IdentityMarker || len(caps.DeleteActions) != 1 || caps.DeleteActions[0] != "delete" ||
		caps.SettleDelay != 0 || caps.Poll || caps.Webhooks {
		t.Fatalf("capabilities = %+v", caps)
	}
	if c.Kind() != "postgres" || c.ID() != "ops-db" {
		t.Fatalf("kind/id = %s/%s", c.Kind(), c.ID())
	}
	if !c.tables["client"].colSet["id"] || !c.tables["client"].colSet["conduit_id"] {
		t.Fatal("primary key and identity column are not part of the document")
	}

	withPub, err := New(connectionFromYAML(t, "ops", dsn+"publication: p\n"+minimalTables), connector.Deps{Logger: testLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer withPub.(*Connector).Close()
	if !withPub.Capabilities().CDC {
		t.Fatal("publication configured but no CDC capability")
	}
}
