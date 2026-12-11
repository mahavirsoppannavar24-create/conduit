// Package app composes the engine: it builds every component from a loaded
// configuration, wires them in dependency order, and runs them as one
// process with a defined shutdown sequence (conduitd). The same loading and
// validation code serves conduitctl, so an operator can check a change
// offline with exactly the rules the daemon enforces at start.
package app

import (
	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/connectors/clickup"
	"github.com/conduitsync/conduit/internal/connectors/hubspot"
	"github.com/conduitsync/conduit/internal/connectors/postgres"
	"github.com/conduitsync/conduit/internal/connectors/qbo"
	"github.com/conduitsync/conduit/internal/connectors/webhook"
)

// Registry returns the connector factories by connection kind. The keys are
// exactly config.KnownKinds; a test keeps the two in step so a kind cannot
// be accepted by configuration and then fail to construct.
func Registry() map[string]connector.Factory {
	return map[string]connector.Factory{
		hubspot.Kind:  hubspot.New,
		qbo.Kind:      qbo.New,
		clickup.Kind:  clickup.New,
		postgres.Kind: postgres.New,
		webhook.Kind:  webhook.New,
	}
}

// Connectors whose remote prerequisites are checked at start-up.
var (
	_ connector.Preflighter = (*hubspot.Connector)(nil)
	_ connector.Preflighter = (*postgres.Connector)(nil)
)
