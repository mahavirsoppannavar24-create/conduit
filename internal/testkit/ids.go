package testkit

import (
	"encoding/binary"
	"math/rand/v2"
	"sync"

	"github.com/google/uuid"
)

// SeqIDs is a deterministic id source: version-4-shaped UUIDs drawn from a
// seeded generator, so a simulation seed reproduces the same ids.
type SeqIDs struct {
	mu  sync.Mutex
	rng *rand.Rand
}

// NewSeqIDs returns a deterministic id source for seed.
func NewSeqIDs(seed uint64) *SeqIDs {
	return &SeqIDs{rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
}

// New implements ids.Source.
func (s *SeqIDs) New() uuid.UUID {
	s.mu.Lock()
	defer s.mu.Unlock()
	var u uuid.UUID
	binary.BigEndian.PutUint64(u[0:8], s.rng.Uint64())
	binary.BigEndian.PutUint64(u[8:16], s.rng.Uint64())
	u[6] = (u[6] & 0x0f) | 0x40 // version 4
	u[8] = (u[8] & 0x3f) | 0x80 // RFC 4122 variant
	return u
}
