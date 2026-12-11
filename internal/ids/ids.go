// Package ids generates identifiers for entities, intents, conflicts and
// operations. Generation is injectable so deterministic simulation can
// reproduce a schedule exactly from its seed.
package ids

import (
	"github.com/google/uuid"
)

// Source produces new unique identifiers.
type Source interface {
	New() uuid.UUID
}

// V7 returns a Source of time-ordered UUIDv7 values. Time ordering keeps
// B-tree inserts on primary keys local, which matters for the event, intent
// and entity tables.
func V7() Source { return v7{} }

type v7 struct{}

func (v7) New() uuid.UUID { return uuid.Must(uuid.NewV7()) }
