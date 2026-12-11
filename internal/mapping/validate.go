package mapping

import (
	"fmt"
	"slices"
	"sort"

	"github.com/conduitsync/conduit/internal/connector"
)

// ValidateCapabilities checks the semantic rules that depend on what each
// member's connector can do (conduitd refuses to start, and conduitctl
// mapping validate fails, on any error). caps holds the capabilities of
// every configured connection by id; kinds holds each connection's
// connector kind and is used only to make messages actionable.
//
// Rules:
//
//   - every member's connection is configured;
//   - outbound bindings require Write;
//   - create requires Create (an idempotency mechanism) and Lookup (an
//     uncertain create is verified by lookup before any resend);
//   - create through an upsert requires an identity path, since the upsert is
//     keyed by the marker it writes;
//   - create requires an identity path or a match key, because lookup needs
//     something to look up;
//   - identity requires IdentityMarker;
//   - a member without identity marker that creates requires Fetch (intake
//     defers records of such members while a create is in flight and relies
//     on a fetch to re-read them);
//   - delete_action must be one of the connector's DeleteActions;
//   - origin members need a capture capability (Webhooks, Poll or CDC);
//   - an authoritative system must bind the field inbound (otherwise its
//     value can never win), for explicit policies and for the default
//     policy over every field some member binds inbound;
//   - match keys must be bound inbound.
//
// Errors are sorted and each names the pipeline, the member and the rule.
func ValidateCapabilities(set *Set, caps map[string]connector.Capabilities, kinds map[string]string) []error {
	if set == nil {
		return []error{fmt.Errorf("mapping: no pipelines to validate")}
	}
	var msgs []string
	for _, p := range set.Pipelines {
		pname := p.Tenant + "/" + p.Name
		add := func(member, rule, format string, args ...any) {
			msgs = append(msgs, fmt.Sprintf("pipeline %s member %s: %s: %s", pname, member, rule, fmt.Sprintf(format, args...)))
		}
		for _, m := range p.Members {
			key := m.Key()
			c, ok := caps[m.Connection]
			if !ok {
				add(key, "connection", "connection %q is not configured", m.Connection)
				continue
			}
			kind := kinds[m.Connection]
			if kind == "" {
				kind = "unknown kind"
			}
			for _, b := range m.Bindings {
				if b.Direction.Outbound() && !c.Write {
					add(key, "outbound-requires-write", "field %s is bound %s but the %s connector cannot write", b.Field, b.Direction, kind)
					break
				}
			}
			if m.Create != nil {
				if c.Create == "" {
					add(key, "create-requires-create", "create is configured but the %s connector has no create idempotency mechanism", kind)
				}
				if !c.Lookup {
					add(key, "create-requires-lookup", "create is configured but the %s connector cannot look up records by identity, so an uncertain create could not be verified", kind)
				}
				if c.Create == connector.CreateUpsert && m.Identity == nil {
					add(key, "upsert-requires-identity", "the %s connector creates by upsert on the identity marker; declare identity.path", kind)
				}
				if m.Identity == nil && len(m.Match) == 0 {
					add(key, "create-requires-lookup-key", "create needs an identity path or at least one match key to verify uncertain creates")
				}
				if m.Identity == nil && !c.Fetch {
					add(key, "create-without-marker-requires-fetch", "records of a member without identity marker are re-read after in-flight creates, but the %s connector cannot fetch", kind)
				}
			}
			if m.Identity != nil && !c.IdentityMarker {
				add(key, "identity-requires-marker", "identity path %s is configured but the %s connector cannot store an identity marker", m.Identity, kind)
			}
			if m.OnDelete != "" && m.OnDelete != DeleteNone && !slices.Contains(c.DeleteActions, string(m.OnDelete)) {
				add(key, "delete-action-supported", "delete_action %s is not supported by the %s connector (supported: %v)", m.OnDelete, kind, c.DeleteActions)
			}
			if m.Origin && !c.Webhooks && !c.Poll && !c.CDC {
				add(key, "origin-requires-capture", "origin member needs webhooks, poll or cdc, and the %s connector offers none as configured", kind)
			}
			for _, r := range m.Match {
				if b, ok := m.Binding(r.Field); !ok || !b.Direction.Inbound() {
					add(key, "match-key-inbound", "match key %s uses field %s, which is not bound inbound", r.Key, r.Field)
				}
			}
		}
		checkAuthoritative(p, func(member, field string) {
			add(member, "authoritative-requires-inbound", "field %s names connection %s as authoritative, but no member of that connection binds it inbound", field, member)
		})
	}
	sort.Strings(msgs)
	errs := make([]error, len(msgs))
	for i, s := range msgs {
		errs[i] = fmt.Errorf("mapping: %s", s)
	}
	return errs
}

// checkAuthoritative reports fields whose authoritative system does not
// bind them inbound.
func checkAuthoritative(p *Pipeline, report func(system, field string)) {
	inbound := func(conn, field string) bool {
		for _, m := range p.Members {
			if m.Connection != conn {
				continue
			}
			if b, ok := m.Binding(field); ok && b.Direction.Inbound() {
				return true
			}
		}
		return false
	}
	fields := map[string]Policy{}
	for f, pol := range p.Policies {
		fields[f] = pol
	}
	if p.DefaultPolicy.Kind == PolicyAuthoritative {
		for _, m := range p.Members {
			for _, b := range m.Bindings {
				if _, explicit := p.Policies[b.Field]; !explicit && b.Direction.Inbound() {
					fields[b.Field] = p.DefaultPolicy
				}
			}
		}
	}
	names := make([]string, 0, len(fields))
	for f := range fields {
		names = append(names, f)
	}
	sort.Strings(names)
	for _, f := range names {
		pol := fields[f]
		if pol.Kind == PolicyAuthoritative && !inbound(pol.System, f) {
			report(pol.System, f)
		}
	}
}
