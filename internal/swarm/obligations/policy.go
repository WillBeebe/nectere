// Package obligations projects a pinned Nexum history into local task eligibility.
// Only the independent signers of the ledger can change the underlying duties.
package obligations

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/decision"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/obligation"
)

type Binding struct {
	Swarm  string `json:"swarm_id"`
	Worker string `json:"worker_id"`
	Member string `json:"member_id"`
}

type Manifest struct {
	Spec     obligation.Spec    `json:"spec"`
	Entries  []obligation.Entry `json:"entries"`
	Head     string             `json:"head"`
	Bindings []Binding          `json:"bindings"`
}

var digest = regexp.MustCompile("^[0-9a-f]{64}$")

// Terms commits the normalized task declaration to its swarm. Changes to
// assignees, models, generation, timestamps and outcomes leave it stable.
// Witness selection and effective dissent policy change during claim and
// rework. They remain governed by the independent Nexum task protocol.
func Terms(swarm string, t *model.TaskRecord) string {
	return nex.Hash(struct {
		Domain, Swarm, Name, Purpose, Acceptance, Scope string
		Reproduction, Aggregation, Counterexample       string
		CostTier, RequiredAgent                         string
		ReadOnly, HeavyCompute                          bool
		Tags, Owned, Read, Outputs, FailureOutputs      []string                `json:",omitempty"`
		Dependencies                                    []model.PendingTaskDep  `json:",omitempty"`
		Gates                                           []model.TaskGateDepSpec `json:",omitempty"`
		Context                                         []model.ContextRef      `json:",omitempty"`
	}{
		"nectere/task-obligation/v1", swarm, t.Name, t.Purpose, t.AcceptanceCriteria, t.Scope,
		t.ReproductionSHA256, t.AggregationSHA256, t.CounterexampleSHA256,
		t.CostTier, t.RequiredAgent,
		t.ReadOnly, t.HeavyCompute,
		t.CapabilityTags, t.OwnedPaths, t.ReadPaths, t.Outputs, t.FailureOutputs,
		t.PendingDeps, t.GateDeps, t.ContextRefs,
	})
}

type Policy struct {
	workers  map[string]map[string]string
	reserved map[string]obligation.Duty
	priority map[string]int
	charges  map[string][]string
	head     string
}

func (m Manifest) validatePins() error {
	if m.Spec.Referee == "" || !digest.MatchString(m.Head) || len(m.Bindings) == 0 || len(m.Bindings) > decision.MaxAuthors {
		return errors.New("obligations require a pinned referee, head and worker bindings")
	}
	return nil
}

// Verify checks the entire signed prefix before indexing any claim rights.
func Verify(m Manifest) (*Policy, error) {
	if err := m.validatePins(); err != nil {
		return nil, err
	}
	state, err := obligation.Verify(m.Spec, m.Entries, m.Head)
	if err != nil {
		return nil, fmt.Errorf("verify obligations: %w", err)
	}
	return indexVerified(m, state)
}

// Only use the projection from the same Nexum verification as m.Entries.
// Manifest reads, including manager activation, always go through Verify.
func indexVerified(m Manifest, state obligation.State) (*Policy, error) {
	if state.Head != m.Head {
		return nil, obligation.ErrStale
	}
	p := &Policy{
		workers: make(map[string]map[string]string), reserved: make(map[string]obligation.Duty),
		priority: make(map[string]int), charges: make(map[string][]string), head: state.Head,
	}
	for ruling, c := range state.Charges {
		if c.Spent == "" {
			p.charges[c.Debtor] = append(p.charges[c.Debtor], ruling)
		}
	}
	members := make(map[string]bool)
	for _, pub := range m.Spec.Members {
		members[pub.ID()] = true
	}
	bound := make(map[[2]string]bool)
	principal := make(map[string]string)
	for _, b := range m.Bindings {
		if b.Swarm == "" || len(b.Swarm) > 256 || strings.TrimSpace(b.Swarm) != b.Swarm || !digest.MatchString(b.Worker) ||
			!members[b.Member] || b.Member == m.Spec.Referee || members[b.Worker] && b.Worker != b.Member {
			return nil, errors.New("invalid obligation worker or ledger member")
		}
		if p.workers[b.Swarm] == nil {
			p.workers[b.Swarm] = make(map[string]string)
		}
		key := [2]string{b.Swarm, b.Member}
		if p.workers[b.Swarm][b.Worker] != "" || bound[key] || principal[b.Worker] != "" && principal[b.Worker] != b.Member {
			return nil, errors.New("ambiguous obligation worker binding")
		}
		bound[key] = true
		principal[b.Worker] = b.Member
		p.workers[b.Swarm][b.Worker] = b.Member
	}
	for _, d := range state.Duties {
		if d.Closed() {
			continue
		}
		if _, duplicate := p.reserved[d.Terms]; duplicate {
			return nil, errors.New("ambiguous active obligations for the same task")
		}
		p.reserved[d.Terms] = d
		// The existing performer cannot dodge a priority by making a
		// proposal. Execution pauses but the priority remains until consent.
		if d.CanWork() || d.Proposal != "" {
			p.priority[d.Performer] = max(p.priority[d.Performer], d.Priority)
		}
	}
	return p, nil
}

func (p *Policy) Protects(swarm string) bool {
	return p != nil && p.workers[swarm] != nil
}

func (p *Policy) Head() string { return p.head }

// Check is side-effect free. A denied claim is neither a forfeited slot
// nor evidence of a failed delivery. Both require a separate signed action.
func (p *Policy) Check(swarm, worker string, task *model.TaskRecord) error {
	if !p.Protects(swarm) {
		return nil
	}
	member := p.workers[swarm][worker]
	if member == "" || task == nil {
		return errors.New("obligation policy requires a bound worker and task")
	}
	if len(p.charges[member]) != 0 {
		return fmt.Errorf("obligation policy: %w", obligation.ErrCapacity)
	}
	d, reserved := p.reserved[Terms(swarm, task)]
	if reserved && (!d.CanWork() || d.Performer != member) {
		return errors.New("obligation policy reserves this task for an authorized performer")
	}
	if d.Priority < p.priority[member] {
		return errors.New("obligation policy requires the highest priority duty first")
	}
	return nil
}

// Balance describes one bound member across this ledger. A receipt for a
// lost slot must cite its exact unpaid ruling, even after the duty closes.
type Balance struct {
	Head     string           `json:"head"`
	Priority int              `json:"priority"`
	Unpaid   []string         `json:"unpaid"`
	Active   []Responsibility `json:"active"`
}

type Responsibility struct {
	Duty     string   `json:"duty"`
	Terms    string   `json:"terms"`
	Status   string   `json:"status"`
	Proposal string   `json:"proposal,omitempty"`
	Priority int      `json:"priority"`
	Roles    []string `json:"roles"`
}

// Due returns commitments and roles, excluding other members' identities
// and evidence. It describes the admitted snapshot without granting a lease.
func (p *Policy) Due(swarm, worker string) (Balance, error) {
	if !p.Protects(swarm) || p.workers[swarm][worker] == "" {
		return Balance{}, errors.New("expected a bound worker in a protected swarm")
	}
	member := p.workers[swarm][worker]
	b := Balance{Head: p.head, Priority: p.priority[member], Unpaid: append([]string{}, p.charges[member]...), Active: []Responsibility{}}
	slices.Sort(b.Unpaid)
	for _, d := range p.reserved {
		var roles []string
		if d.Creditor == member {
			roles = append(roles, "creditor")
		}
		if d.Owner == member {
			roles = append(roles, "owner")
		}
		if d.Performer == member {
			roles = append(roles, "performer")
		}
		if d.Candidate == member {
			roles = append(roles, "candidate")
		}
		if len(roles) > 0 {
			b.Active = append(b.Active, Responsibility{Duty: d.ID, Terms: d.Terms, Status: d.Status, Proposal: d.Proposal, Priority: d.Priority, Roles: roles})
		}
	}
	slices.SortFunc(b.Active, func(a, b Responsibility) int {
		if a.Priority != b.Priority {
			return b.Priority - a.Priority
		}
		return strings.Compare(a.Duty, b.Duty)
	})
	return b, nil
}
