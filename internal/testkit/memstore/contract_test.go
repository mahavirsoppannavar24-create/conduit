package memstore

import (
	"testing"
	"time"

	"github.com/conduitsync/conduit/internal/store/storetest"
	"github.com/conduitsync/conduit/internal/testkit"
)

func TestContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) storetest.Subject {
		clk := testkit.NewFakeClock(time.Time{})
		return storetest.Subject{
			Store:   New(clk, testkit.NewSeqIDs(7)),
			Advance: func(_ *testing.T, d time.Duration) { clk.Advance(d) },
		}
	})
}
