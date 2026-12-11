package sim

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"time"

	"github.com/conduitsync/conduit/internal/connector"
	"github.com/conduitsync/conduit/internal/mapping"
	"github.com/conduitsync/conduit/internal/testkit/fakesys"
)

// simSystem is a simulated external system as the engine sees it: the
// fakesys record store plus a simulated provider webhook emitter. Every
// change to a record, by a simulated user or by Conduit, produces a change
// notification on the simulated webhook channel, as SaaS providers do.
type simSystem struct {
	*fakesys.System
	w      *world
	object string
	member *mapping.Member
	secret []byte
	// createdFor maps the external id of every record produced by a Conduit
	// create to the entity it was created for. It is the ground truth for
	// the no-duplicate assertion in systems without an identity marker.
	createdFor map[string]string
	create     connector.CreateIdempotency
}

var (
	_ connector.Writer          = (*simSystem)(nil)
	_ connector.WebhookReceiver = (*simSystem)(nil)
)

const simSignatureHeader = "X-Sim-Signature"

func newSimSystem(w *world, s *fakesys.System, m *mapping.Member) *simSystem {
	sec := sha256.Sum256([]byte(fmt.Sprintf("simulated webhook secret %s %d", s.ID(), w.o.seed)))
	return &simSystem{System: s, w: w, object: m.ObjectType, member: m, secret: sec[:], createdFor: map[string]string{}}
}

// Capabilities adds webhook delivery to the simulated system's capabilities.
func (s *simSystem) Capabilities() connector.Capabilities {
	c := s.System.Capabilities()
	c.Webhooks = true
	return c
}

// Apply performs a write through the simulated provider and emits change
// notifications for every record the write touched, including writes whose
// response is lost (the provider applied them and notifies regardless).
func (s *simSystem) Apply(ctx context.Context, req connector.WriteRequest) (connector.WriteResult, error) {
	before := s.versions()
	res, err := s.System.Apply(ctx, req)
	after := s.versions()
	ids := make([]string, 0, len(after))
	for id := range after {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		v, had := before[id]
		if had && v == after[id] {
			continue
		}
		if !had && req.Kind == connector.WriteCreate {
			s.createdFor[id] = req.Identity.EntityID
		}
		s.w.ingress.emit(s, id, false)
	}
	gone := make([]string, 0)
	for id := range before {
		if _, ok := after[id]; !ok {
			gone = append(gone, id)
		}
	}
	sort.Strings(gone)
	for _, id := range gone {
		s.w.ingress.emit(s, id, true)
	}
	outcome := "ok"
	if err != nil {
		outcome = connector.ClassOf(err).String()
	}
	target := req.ExternalID
	if target == "" {
		target = res.ExternalID
	}
	s.w.tracef("APPLY %s %s %s intent=%s entity=%s -> %s %s", s.ID(), req.Kind, target, short(req.IntentID),
		short(req.Identity.EntityID), outcome, patchString(req.Patch))
	return res, err
}

// versions maps every live record to its version.
func (s *simSystem) versions() map[string]int64 {
	out := map[string]int64{}
	for _, r := range s.Live(s.object) {
		out[r.ID] = r.Version
	}
	return out
}

// VerifyWebhook checks the simulated provider's signature: hex HMAC-SHA256
// of the body. The scheme is the simulation's own; real providers are
// verified by their connectors.
func (s *simSystem) VerifyWebhook(r *http.Request, _ string, body []byte) error {
	got, err := hex.DecodeString(r.Header.Get(simSignatureHeader))
	if err != nil {
		return errors.New("sim: malformed signature")
	}
	if !hmac.Equal(got, s.sign(body)) {
		return errors.New("sim: signature mismatch")
	}
	return nil
}

func (s *simSystem) sign(body []byte) []byte {
	m := hmac.New(sha256.New, s.secret)
	m.Write(body)
	return m.Sum(nil)
}

type simNotification struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Record  string `json:"record"`
	Deleted bool   `json:"deleted,omitempty"`
}

type simPayload struct {
	Events []simNotification `json:"events"`
}

// ParseWebhook turns a simulated notification body into hints.
func (s *simSystem) ParseWebhook(_ *http.Request, body []byte) ([]connector.Hint, error) {
	var p simPayload
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, fmt.Errorf("sim: payload: %w", err)
	}
	hints := make([]connector.Hint, 0, len(p.Events))
	for _, e := range p.Events {
		hints = append(hints, connector.Hint{ObjectType: e.Object, ID: e.Record, DedupeKey: e.ID, Deleted: e.Deleted})
	}
	return hints, nil
}

func patchString(ops []connector.PatchOp) string {
	var b bytes.Buffer
	for i, op := range ops {
		if i > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(&b, "%s=%v", op.Path, op.Value)
	}
	return b.String()
}

// ---- simulated webhook channel ----

// pending is one notification in flight on the simulated channel.
type pending struct {
	sys       *simSystem
	note      simNotification
	deliverAt time.Time
}

// webhookChannel is the simulated network between the providers and the
// ingress endpoint. It delays, reorders, duplicates (a provider retry with
// the same event id) and drops notifications. Delivery goes through the
// real ingress handler: signature check, inbox de-duplication, fetch task.
type webhookChannel struct {
	w       *world
	handler http.Handler
	queue   []pending
	seq     int
}

func newWebhookChannel(w *world, h http.Handler) *webhookChannel {
	return &webhookChannel{w: w, handler: h}
}

// emit queues a notification about one record of s.
func (c *webhookChannel) emit(s *simSystem, id string, deleted bool) {
	c.seq++
	n := simNotification{ID: fmt.Sprintf("%s-evt-%d", s.ID(), c.seq), Object: s.object, Record: id, Deleted: deleted}
	if c.w.chaos && c.w.rng.Float64() < 0.12 {
		c.w.stats.notesDropped++
		c.w.tracef("NOTE drop %s %s", n.ID, id)
		return
	}
	delay := time.Duration(0)
	if c.w.chaos {
		delay = time.Duration(c.w.rng.Int64N(int64(20 * time.Second)))
	}
	c.queue = append(c.queue, pending{sys: s, note: n, deliverAt: c.w.clk.Now().Add(delay)})
}

// deliverable returns the indexes of notifications whose delay has passed.
func (c *webhookChannel) deliverable() []int {
	now := c.w.clk.Now()
	var out []int
	for i, p := range c.queue {
		if !p.deliverAt.After(now) {
			out = append(out, i)
		}
	}
	return out
}

// deliverRandom delivers one deliverable notification chosen at random
// (reordering), possibly keeping a copy for a later duplicate delivery.
// It reports whether anything was delivered.
func (c *webhookChannel) deliverRandom() bool {
	idx := c.deliverable()
	if len(idx) == 0 {
		return false
	}
	i := idx[c.w.rng.IntN(len(idx))]
	p := c.queue[i]
	c.queue = append(c.queue[:i], c.queue[i+1:]...)
	if c.w.chaos && c.w.rng.Float64() < 0.15 {
		c.w.stats.notesDuped++
		dup := p
		dup.deliverAt = c.w.clk.Now().Add(time.Duration(c.w.rng.Int64N(int64(30 * time.Second))))
		c.queue = append(c.queue, dup)
	}
	c.post(p)
	return true
}

// drain delivers every queued notification regardless of delay, in random
// order and without faults (quiescence).
func (c *webhookChannel) drain() int {
	n := 0
	for len(c.queue) > 0 {
		i := c.w.rng.IntN(len(c.queue))
		p := c.queue[i]
		c.queue = append(c.queue[:i], c.queue[i+1:]...)
		c.post(p)
		n++
	}
	return n
}

// post sends the notification to the ingress handler. A non-2xx answer is
// retried later, as providers do.
func (c *webhookChannel) post(p pending) {
	body, err := json.Marshal(simPayload{Events: []simNotification{p.note}})
	if err != nil {
		panic(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/webhooks/"+p.sys.ID(), bytes.NewReader(body))
	req.Header.Set(simSignatureHeader, hex.EncodeToString(p.sys.sign(body)))
	rec := httptest.NewRecorder()
	c.handler.ServeHTTP(rec, req)
	resp := rec.Result()
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	c.w.stats.notesDelivered++
	c.w.tracef("NOTE deliver %s %s/%s deleted=%v -> %d", p.note.ID, p.sys.ID(), p.note.Record, p.note.Deleted, resp.StatusCode)
	if resp.StatusCode != http.StatusOK {
		p.deliverAt = c.w.clk.Now().Add(30 * time.Second)
		c.queue = append(c.queue, p)
	}
}
