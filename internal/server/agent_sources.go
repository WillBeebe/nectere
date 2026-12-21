package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/agentremote"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/recordpolicy"
)

// Only the local operator's owner-only file names SSH targets. Pin it to
// exactly one private recording policy. Starting from a stale view fails.
type agentTarget struct {
	Label string `json:"label"`
	agentremote.Host
}
type agentPlan struct {
	Policy string        `json:"policy"`
	Hosts  []agentTarget `json:"hosts"`
	grant  string
}
type agentStatus struct {
	Label string `json:"label"`
	Ready bool   `json:"ready"`
}

var errAgentHosts = errors.New("check the private Ada host configuration")
var validAgentLabel = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_. -]{0,31}$`)

func recordingPlan(id string, p recordpolicy.Policy) (agentPlan, error) {
	plan := agentPlan{Policy: p.Digest(), grant: p.Digest()}
	if id != recordpolicy.AdaAgents || !p.Allows(true) {
		return plan, nil
	}
	b, err := recordpolicy.ReadAgentHosts()
	if err != nil {
		return agentPlan{}, errAgentHosts
	}
	if b == nil {
		return plan, nil
	}
	return parseAgentPlan(p.Digest(), b)
}

// The default struct decoder accepts case aliases and repeated fields.
// Consume each allowed key once, in any order, before dialing a host.
func agentFields(raw []byte, fields map[string]any) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return false
	}
	for d.More() {
		tok, err := d.Token()
		key, _ := tok.(string)
		field := fields[key]
		if err != nil || field == nil || d.Decode(field) != nil {
			return false
		}
		delete(fields, key)
	}
	end, err := d.Token()
	return err == nil && end == json.Delim('}') && d.Decode(new(any)) == io.EOF
}

func parseAgentPlan(digest string, b []byte) (agentPlan, error) {
	var plan agentPlan
	var hosts []json.RawMessage
	if !agentFields(b, map[string]any{"policy": &plan.Policy, "hosts": &hosts}) ||
		plan.Policy != digest || digest == "" || len(hosts) == 0 || len(hosts) > 8 {
		return agentPlan{}, errAgentHosts
	}
	names, targets := map[string]bool{}, map[string]bool{}
	for _, raw := range hosts {
		var h agentTarget
		if !agentFields(raw, map[string]any{"label": &h.Label, "destination": &h.Destination, "host_key_alias": &h.Alias}) {
			return agentPlan{}, errAgentHosts
		}
		if !validAgentLabel.MatchString(h.Label) || names[h.Label] || targets[h.Destination] || !h.Valid() {
			return agentPlan{}, errAgentHosts
		}
		names[h.Label], targets[h.Destination] = true, true
		plan.Hosts = append(plan.Hosts, h)
	}
	sum := sha256.Sum256(b)
	plan.grant = hex.EncodeToString(sum[:])
	return plan, nil
}

// A recording owns its relays. Disconnects leave a prefix in history.
// A new connection only admits calls that start after it is ready.
type agentSources struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
	mu     sync.Mutex
	ready  map[string]bool
}

func (p agentPlan) status(s *agentSources) []agentStatus {
	if s != nil {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	var out []agentStatus
	for _, h := range p.Hosts {
		out = append(out, agentStatus{Label: h.Label, Ready: s != nil && s.ready[h.Label]})
	}
	return out
}
func (p agentPlan) connect(receive func(farirecord.Frame) bool, run func(context.Context, agentremote.Host, string, func(bool), func(farirecord.Frame) bool) error) *agentSources {
	if len(p.Hosts) == 0 {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &agentSources{cancel: cancel, ready: map[string]bool{}}
	for _, h := range p.Hosts {
		s.wg.Go(func() {
			ready := func(ok bool) {
				s.mu.Lock()
				s.ready[h.Label] = ok
				s.mu.Unlock()
			}
			delay := time.Second
			for ctx.Err() == nil {
				_ = run(ctx, h.Host, p.Policy, func(up bool) {
					if up {
						delay = time.Second
					}
					ready(up)
				}, func(f farirecord.Frame) bool {
					if ctx.Err() != nil || f.Op != "ada_agent" {
						return false
					}
					f.Origin = h.Label
					return receive(f)
				})
				ready(false)
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
				delay = min(30*time.Second, 2*delay)
			}
		})
	}
	return s
}
func (s *agentSources) close() {
	if s != nil {
		s.cancel()
		s.wg.Wait()
	}
}
