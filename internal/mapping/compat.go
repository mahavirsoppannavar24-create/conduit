package mapping

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/conduitsync/conduit/internal/canon"
)

// Severity classifies a configuration change (section 17).
type Severity string

const (
	// SeverityBreaking: existing state cannot be carried forward safely
	// (links, stored match keys or stored values would be misread). The
	// change is rejected by conduitctl mapping validate.
	SeverityBreaking Severity = "breaking"
	// SeverityReplay: canonical values derived under the old mapping may
	// differ under the new one; replay the log (conduitctl replay) to
	// re-derive them.
	SeverityReplay Severity = "replay"
	// SeveritySafe: takes effect on the next fold of each entity without
	// re-deriving anything.
	SeveritySafe Severity = "safe"
)

// Finding is one classified difference between two versions.
type Finding struct {
	Severity Severity
	// Path locates the change, for example
	// "members[crm/companies].fields[domain]".
	Path    string
	Message string
}

func (f Finding) String() string { return fmt.Sprintf("%s %s: %s", f.Severity, f.Path, f.Message) }

// CheckCompatibility classifies the changes from old to new:
//
//   - breaking: pipeline renamed or re-tenanted, entity type changed, member
//     removed (its links become orphaned; breaking whenever links exist,
//     which the caller can check), identity path changed or removed, match
//     key renamed or re-pointed at another field, field kind mismatch, and a
//     changed document whose version did not increase;
//   - replay: inbound binding added, or its path or transforms changed; a
//     match key added (existing entities publish it when re-derived); a
//     member added with create (existing entities need a fold to create);
//   - safe: outbound-only changes, policy changes, filter, origin, create
//     policy, delete settings, scope, match key removal or reordering.
//
// Findings are sorted by path, most severe first within a path. A nil old
// pipeline means a first deployment and yields no findings.
func CheckCompatibility(old, new *Pipeline) []Finding {
	if old == nil {
		return nil
	}
	if new == nil {
		return []Finding{{SeverityBreaking, "pipeline", fmt.Sprintf("pipeline %s/%s removed", old.Tenant, old.Name)}}
	}
	var fs findings
	if old.Digest != "" && old.Digest == new.Digest {
		return nil
	}
	if old.Name != new.Name || old.Tenant != new.Tenant {
		fs.add(SeverityBreaking, "pipeline", "pipeline identity changed from %s/%s to %s/%s", old.Tenant, old.Name, new.Tenant, new.Name)
	}
	if old.EntityType != new.EntityType {
		fs.add(SeverityBreaking, "entity", "entity type changed from %s to %s; existing entities would be read as another type", old.EntityType, new.EntityType)
	}
	if new.Version <= old.Version {
		fs.add(SeverityBreaking, "version", "document changed but version %d does not increase over %d", new.Version, old.Version)
	}
	if old.DeletePolicy != new.DeletePolicy {
		fs.add(SeveritySafe, "delete_policy", "delete policy %s -> %s applies to deletions observed from now on", old.DeletePolicy, new.DeletePolicy)
	}
	if old.DefaultPolicy != new.DefaultPolicy {
		fs.add(SeveritySafe, "default_policy", "default conflict policy %s -> %s", policyText(old.DefaultPolicy), policyText(new.DefaultPolicy))
	}
	for _, f := range unionKeys(old.Policies, new.Policies) {
		o, oOK := old.Policies[f]
		n, nOK := new.Policies[f]
		if oOK != nOK || o != n {
			fs.add(SeveritySafe, "policies["+f+"]", "conflict policy %s -> %s", optPolicy(o, oOK), optPolicy(n, nOK))
		}
	}

	oldM := membersByKey(old)
	newM := membersByKey(new)
	for _, k := range unionKeys(oldM, newM) {
		om, nm := oldM[k], newM[k]
		path := "members[" + k + "]"
		switch {
		case nm == nil:
			fs.add(SeverityBreaking, path, "member removed; its links would be orphaned (breaking while links exist)")
		case om == nil:
			if nm.Create != nil {
				fs.add(SeverityReplay, path, "member added with create; existing entities create records when re-folded (replay to backfill)")
			} else {
				fs.add(SeveritySafe, path, "member added; records link through intake and reconciliation")
			}
		default:
			compareMember(&fs, path, om, nm)
		}
	}
	return fs.sorted()
}

func compareMember(fs *findings, path string, om, nm *Member) {
	switch {
	case om.Identity != nil && nm.Identity == nil:
		fs.add(SeverityBreaking, path+".identity", "identity path %s removed; records can no longer be resolved by marker", om.Identity)
	case om.Identity == nil && nm.Identity != nil:
		fs.add(SeveritySafe, path+".identity", "identity path %s added; new creates write the marker, existing records are not backfilled", nm.Identity)
	case om.Identity != nil && om.Identity.String() != nm.Identity.String():
		fs.add(SeverityBreaking, path+".identity", "identity path changed from %s to %s; existing markers would not be found", om.Identity, nm.Identity)
	}

	oldKeys, newKeys := map[string]string{}, map[string]string{}
	for _, r := range om.Match {
		oldKeys[r.Key] = r.Field
	}
	for _, r := range nm.Match {
		newKeys[r.Key] = r.Field
	}
	for _, k := range unionKeys(oldKeys, newKeys) {
		of, oOK := oldKeys[k]
		nf, nOK := newKeys[k]
		mp := path + ".match[" + k + "]"
		switch {
		case oOK && !nOK:
			renamed := ""
			for nk, f := range newKeys {
				if f == of {
					if _, existed := oldKeys[nk]; !existed {
						renamed = nk
					}
				}
			}
			if renamed != "" {
				fs.add(SeverityBreaking, mp, "match key renamed to %s; stored key values are recorded under %s and would no longer match", renamed, k)
			} else {
				fs.add(SeveritySafe, mp, "match key removed")
			}
		case !oOK && nOK:
			renamedFrom := false
			for ok, f := range oldKeys {
				if _, still := newKeys[ok]; f == nf && !still {
					renamedFrom = true
				}
			}
			if !renamedFrom {
				fs.add(SeverityReplay, mp, "match key added on field %s; existing entities publish it when re-derived", nf)
			}
		case of != nf:
			fs.add(SeverityBreaking, mp, "match key now uses field %s instead of %s; stored values were derived from %s", nf, of, of)
		}
	}
	if mapsEqual(oldKeys, newKeys) && !slices.Equal(om.Match, nm.Match) {
		fs.add(SeveritySafe, path+".match", "match key priority changed")
	}

	if om.Origin != nm.Origin {
		fs.add(SeveritySafe, path+".origin", "origin %v -> %v", om.Origin, nm.Origin)
	}
	if predicateText(om.Filter) != predicateText(nm.Filter) {
		fs.add(SeveritySafe, path+".filter", "filter changed; it gates only records not yet linked")
	}
	if (om.Create == nil) != (nm.Create == nil) || (om.Create != nil && predicateText(om.Create.When) != predicateText(nm.Create.When)) {
		fs.add(SeveritySafe, path+".create", "create policy changed")
	}
	if om.OnDelete != nm.OnDelete {
		fs.add(SeveritySafe, path+".delete_action", "delete action %s -> %s", om.OnDelete, nm.OnDelete)
	}
	if !mapsEqual(om.Scope, nm.Scope) {
		fs.add(SeveritySafe, path+".scope", "scope changed; applies to records created from now on")
	}

	oldB, newB := bindingsByField(om), bindingsByField(nm)
	for _, f := range unionKeys(oldB, newB) {
		ob, nb := oldB[f], newB[f]
		bp := path + ".fields[" + f + "]"
		switch {
		case nb == nil:
			fs.add(SeveritySafe, bp, "binding removed; values already derived from it are kept")
		case ob == nil:
			if nb.Direction.Inbound() {
				fs.add(SeverityReplay, bp, "inbound binding added at %s", nb.Path)
			} else {
				fs.add(SeveritySafe, bp, "outbound binding added at %s", nb.Path)
			}
		default:
			if ob.Kind != nb.Kind {
				fs.add(SeverityBreaking, bp, "field kind changed from %s to %s", ob.Kind, nb.Kind)
				continue
			}
			pathChanged := ob.Path.String() != nb.Path.String()
			codecChanged := codecFingerprint(ob.Codec) != codecFingerprint(nb.Codec)
			if nb.Direction.Inbound() {
				var why []string
				if !ob.Direction.Inbound() {
					why = append(why, "direction now inbound")
				}
				if pathChanged {
					why = append(why, fmt.Sprintf("path %s -> %s", ob.Path, nb.Path))
				}
				if codecChanged {
					why = append(why, "transforms changed")
				}
				if len(why) > 0 {
					fs.add(SeverityReplay, bp, "inbound binding changed (%s)", strings.Join(why, ", "))
					continue
				}
			}
			if ob.Direction != nb.Direction || pathChanged || codecChanged {
				fs.add(SeveritySafe, bp, "outbound-only change (direction %s -> %s)", ob.Direction, nb.Direction)
			}
		}
	}
}

// CheckSchemaCompatibility classifies canonical schema changes: kind changes
// (including through a rename), enum narrowing, removed entity types and a
// changed schema whose version did not increase are breaking; added fields,
// renames declared with renamed_from, removed fields (dropped on upcast),
// widened enums, and required/default changes are safe.
func CheckSchemaCompatibility(old, new *canon.Schema) []Finding {
	if old == nil {
		return nil
	}
	if new == nil {
		return []Finding{{SeverityBreaking, "schema", "schema removed"}}
	}
	var fs findings
	for _, tn := range unionKeys(old.Types, new.Types) {
		ot, nt := old.Types[tn], new.Types[tn]
		tp := "entities[" + tn + "]"
		switch {
		case nt == nil:
			fs.add(SeverityBreaking, tp, "entity type removed; stored entities of this type could not be read")
			continue
		case ot == nil:
			fs.add(SeveritySafe, tp, "entity type added")
			continue
		}
		renamedTo := map[string]*canon.FieldDef{}
		for i := range nt.Fields {
			for _, from := range nt.Fields[i].RenamedFrom {
				renamedTo[from] = &nt.Fields[i]
			}
		}
		oldNames := map[string]bool{}
		for i := range ot.Fields {
			of := &ot.Fields[i]
			oldNames[of.Name] = true
			fp := tp + ".fields[" + of.Name + "]"
			nf, ok := nt.Field(of.Name)
			if !ok {
				if target := renamedTo[of.Name]; target != nil {
					if compareFieldDefs(&fs, tp+".fields["+target.Name+"]", of, target) {
						fs.add(SeveritySafe, fp, "renamed to %s; stored values move on upcast", target.Name)
					}
				} else {
					fs.add(SeveritySafe, fp, "field removed; stored values are dropped on upcast")
				}
				continue
			}
			compareFieldDefs(&fs, fp, of, nf)
			if of.Required != nf.Required {
				fs.add(SeveritySafe, fp, "required %v -> %v (gates creates only)", of.Required, nf.Required)
			}
			if !of.Default.Equal(nf.Default) {
				fs.add(SeveritySafe, fp, "default %s -> %s (applies to entities stored before the field existed)", of.Default, nf.Default)
			}
		}
		for i := range nt.Fields {
			nf := &nt.Fields[i]
			if oldNames[nf.Name] {
				continue
			}
			renamed := false
			for _, from := range nf.RenamedFrom {
				if oldNames[from] {
					renamed = true
				}
			}
			if !renamed {
				msg := "field added"
				if !nf.Default.IsNull() {
					msg = fmt.Sprintf("field added with default %s for existing entities", nf.Default)
				}
				fs.add(SeveritySafe, tp+".fields["+nf.Name+"]", "%s", msg)
			}
		}
	}
	if len(fs) > 0 && new.Version <= old.Version {
		fs.add(SeverityBreaking, "version", "schema changed but version %d does not increase over %d", new.Version, old.Version)
	}
	return fs.sorted()
}

// compareFieldDefs reports kind and enum changes; it returns false when the
// change is breaking.
func compareFieldDefs(fs *findings, path string, of, nf *canon.FieldDef) bool {
	if of.Kind != nf.Kind {
		fs.add(SeverityBreaking, path, "kind changed from %s to %s; stored values would not decode", of.Kind, nf.Kind)
		return false
	}
	switch {
	case len(of.Enum) == 0 && len(nf.Enum) > 0:
		fs.add(SeverityBreaking, path, "enum introduced on an unrestricted field; stored values outside %v would be rejected", nf.Enum)
		return false
	case len(of.Enum) > 0 && len(nf.Enum) > 0:
		var lost []string
		for _, v := range of.Enum {
			if !slices.Contains(nf.Enum, v) {
				lost = append(lost, v)
			}
		}
		if len(lost) > 0 {
			fs.add(SeverityBreaking, path, "enum narrowed: %v removed", lost)
			return false
		}
		if len(nf.Enum) > len(of.Enum) {
			fs.add(SeveritySafe, path, "enum widened")
		}
	case len(of.Enum) > 0 && len(nf.Enum) == 0:
		fs.add(SeveritySafe, path, "enum restriction removed")
	}
	return true
}

type findings []Finding

func (fs *findings) add(sev Severity, path, format string, args ...any) {
	*fs = append(*fs, Finding{Severity: sev, Path: path, Message: fmt.Sprintf(format, args...)})
}

var severityRank = map[Severity]int{SeverityBreaking: 0, SeverityReplay: 1, SeveritySafe: 2}

func (fs findings) sorted() []Finding {
	out := []Finding(fs)
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Path != out[j].Path {
			return out[i].Path < out[j].Path
		}
		return severityRank[out[i].Severity] < severityRank[out[j].Severity]
	})
	return out
}

// MostSevere returns the most severe severity among findings, or "" when
// there are none.
func MostSevere(fs []Finding) Severity {
	var best Severity
	for _, f := range fs {
		if best == "" || severityRank[f.Severity] < severityRank[best] {
			best = f.Severity
		}
	}
	return best
}

func membersByKey(p *Pipeline) map[string]*Member {
	out := map[string]*Member{}
	for _, m := range p.Members {
		out[m.Key()] = m
	}
	return out
}

func bindingsByField(m *Member) map[string]*Binding {
	out := map[string]*Binding{}
	for i := range m.Bindings {
		out[m.Bindings[i].Field] = &m.Bindings[i]
	}
	return out
}

func unionKeys[V any](a, b map[string]V) []string {
	seen := map[string]bool{}
	for k := range a {
		seen[k] = true
	}
	for k := range b {
		seen[k] = true
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

func policyText(p Policy) string {
	if p.Kind == PolicyAuthoritative {
		return string(p.Kind) + "(" + p.System + ")"
	}
	return string(p.Kind)
}

func optPolicy(p Policy, ok bool) string {
	if !ok {
		return "default"
	}
	return policyText(p)
}

// predicateText renders a predicate deterministically for comparison.
func predicateText(p *Predicate) string {
	if p == nil {
		return ""
	}
	var b strings.Builder
	var walk func(q *Predicate)
	walk = func(q *Predicate) {
		switch {
		case len(q.All) > 0:
			b.WriteString("all(")
			for _, c := range q.All {
				walk(c)
				b.WriteByte(',')
			}
			b.WriteByte(')')
		case len(q.Any) > 0:
			b.WriteString("any(")
			for _, c := range q.Any {
				walk(c)
				b.WriteByte(',')
			}
			b.WriteByte(')')
		case q.Not != nil:
			b.WriteString("not(")
			walk(q.Not)
			b.WriteByte(')')
		default:
			fmt.Fprintf(&b, "%s %s %v", q.Field, q.Op, q.Values)
		}
	}
	walk(p)
	return b.String()
}

// codecFingerprint describes a codec's behaviour-defining configuration so
// two compiled bindings can be compared. Codecs not built by NewCodec are
// compared by identity, which treats any replacement as a change.
func codecFingerprint(c Codec) string {
	sc, ok := c.(*stepCodec)
	if !ok {
		return fmt.Sprintf("%T@%p", c, c)
	}
	parts := []string{sc.kind.String(), fmt.Sprint(sc.native)}
	for _, s := range sc.steps {
		parts = append(parts, stepFingerprint(s))
	}
	return strings.Join(parts, "|")
}

func stepFingerprint(s Step) string {
	switch x := s.(type) {
	case simpleStep:
		// Named simple steps are fully described by their name, except
		// default, whose value is observable as its output for null input.
		v, err := x.In(nil)
		if err != nil {
			return x.name + ":error"
		}
		return x.name + ":" + string(mustCanonical(v))
	case boolString:
		return "bool_string"
	case epoch:
		return x.name
	case layoutStep:
		return x.name + ":" + x.layout
	case scaleStep:
		return fmt.Sprintf("scale:%d", x.exp)
	case mapStep:
		return "map:" + string(mustCanonical(stringMap(x.in))) + ":" + string(mustCanonical(stringMap(x.out)))
	}
	return fmt.Sprintf("%T:%v", s, s)
}

func stringMap(m map[string]string) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func mustCanonical(v any) []byte {
	b, err := CanonicalJSON(v)
	if err != nil {
		return []byte(fmt.Sprintf("%v", v))
	}
	return b
}
