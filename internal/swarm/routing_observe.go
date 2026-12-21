package swarm

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
)

// Optional routing never mutates an assignment. Observations are local to one
// manager. The coordinator only sees suggestions in an opted-in cohort.
const (
	routingLimit   = 1024
	routingWindow  = 7 * 24 * time.Hour
	routingVersion = "profiles-v1"
)

type routingRecord struct {
	ID             string         `json:"id"`
	Run            string         `json:"run"`
	Task           string         `json:"task"` // hash, never a user-supplied task name
	Generation     uint64         `json:"generation"`
	Version        string         `json:"version"`
	Mode           string         `json:"mode"`
	Pilot          bool           `json:"pilot,omitempty"`
	Considered     int            `json:"considered"`
	Eligible       []string       `json:"eligible,omitempty"`
	Exclusions     map[string]int `json:"exclusions,omitempty"`
	Recommendation string         `json:"recommendation,omitempty"`
	Reason         string         `json:"reason"`
	ReviewStep     bool           `json:"review_step,omitempty"`
	Claimed        bool           `json:"claimed,omitempty"`
	Reported       bool           `json:"reported,omitempty"`
	Rework         int            `json:"rework,omitempty"`
	Dissent        bool           `json:"dissent,omitempty"`
	WorkMS         *int64         `json:"work_ms,omitempty"`
	Selected       string         `json:"selected,omitempty"`
	Model          string         `json:"model,omitempty"`
	Source         string         `json:"source,omitempty"`
	State          string         `json:"state"`
	Offered        bool           `json:"offered,omitempty"`
	Declined       bool           `json:"declined,omitempty"`
	Reviewed       bool           `json:"reviewed,omitempty"`
	FirstSeen      time.Time      `json:"first_seen"`
	Updated        time.Time      `json:"updated"`
}

type routingLedger struct {
	mode    string
	path    string
	mu      sync.Mutex
	rows    map[string]routingRecord
	changed bool
	dropped atomic.Uint64
	jobs    chan string
	done    chan struct{}
}

func routingKey(parts ...string) string {
	h := sha256.New()
	for _, v := range parts {
		fmt.Fprintf(h, "%d:%s", len(v), v)
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}

func newRoutingLedger(dir string) *routingLedger {
	mode := strings.ToLower(strings.TrimSpace(os.Getenv("NECTERE_SPECIALIST_ROUTING")))
	switch mode {
	case "off":
		return nil
	case "observe", "suggest", "pilot":
	default:
		mode = "suggest"
	}
	l := &routingLedger{mode: mode, rows: make(map[string]routingRecord), jobs: make(chan string, 128), done: make(chan struct{})}
	if dir != "" {
		l.path = filepath.Join(dir, "routing-observations-v1.json")
		if fi, err := os.Lstat(l.path); err == nil && fi.Mode().IsRegular() && fi.Size() <= 4<<20 {
			if data, err := os.ReadFile(l.path); err == nil {
				var records []routingRecord
				if json.Unmarshal(data, &records) == nil {
					cutoff := time.Now().Add(-routingWindow)
					for _, r := range records {
						if len(l.rows) < routingLimit && r.Updated.After(cutoff) && r.ID != "" {
							l.rows[r.ID] = r
						} else {
							l.changed = true
						}
					}
				}
			}
		}
	}
	return l
}
func (l *routingLedger) cohort(id string) string {
	if l == nil {
		return "off"
	}
	if l.mode != "pilot" {
		return l.mode
	}
	if sha256.Sum256([]byte(routingVersion + ":" + id))[0] < 128 {
		return "observe"
	}
	return "suggest"
}

// No swarm locks, callbacks or network I/O while the ledger is locked.
func (l *routingLedger) flush(now time.Time) {
	l.mu.Lock()
	for id, r := range l.rows {
		if now.Sub(r.Updated) >= routingWindow {
			delete(l.rows, id)
			l.changed = true
		}
	}
	if !l.changed || l.path == "" {
		l.mu.Unlock()
		return
	}
	rows := make([]routingRecord, 0, len(l.rows))
	for _, r := range l.rows {
		rows = append(rows, r)
	}
	l.changed = false
	l.mu.Unlock()
	sort.Slice(rows, func(i, j int) bool { return rows[i].ID < rows[j].ID })
	if err := writeRoutingFile(l.path, rows); err != nil {
		l.mu.Lock()
		l.changed = true
		l.mu.Unlock()
		l.dropped.Add(1)
	}
}
func writeRoutingFile(path string, rows []routingRecord) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".routing-*.part")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(rows)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), path)
}

func (m *Manager) runRoutingObserver() {
	l := m.routing
	defer close(l.done)
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	pending := map[string]bool{}
	drain := func() {
		if m.AgentRegistry() != nil {
			for id := range pending {
				if snap, ok := m.GetSwarmReadOnly(id); ok {
					m.observeRouting(snap, nil)
				}
			}
		}
		clear(pending)
		l.flush(time.Now())
	}
	for {
		select {
		case id := <-l.jobs:
			if len(pending) < 128 {
				pending[id] = true
			} else {
				l.dropped.Add(1)
			}
		case <-tick.C:
			drain()
		case <-m.flushStop:
			for len(l.jobs) > 0 {
				pending[<-l.jobs] = true
			}
			drain()
			return
		}
	}
}

type routingChoice struct {
	Task        string         `json:"task"`
	ID          string         `json:"id"`
	Considered  int            `json:"considered"`
	Eligible    []string       `json:"eligible,omitempty"`
	Exclusions  map[string]int `json:"exclusions,omitempty"`
	SuggestedID string         `json:"suggested_id,omitempty"`
	ReasonCode  string         `json:"reason_code"`
	Reason      string         `json:"reason"`
	Blocker     string         `json:"blocker,omitempty"`
	Declined    bool           `json:"declined,omitempty"`
}

func (m *Manager) routingChoice(s *SwarmSnapshot, t *TaskRecord) routingChoice {
	return m.routingChoiceWithExtra(s, t, nil)
}

func (m *Manager) routingChoiceWithExtra(s *SwarmSnapshot, t *TaskRecord, extraArchetypes []string) routingChoice {
	reg := m.AgentRegistry()
	facts := RecommendForSnapshot(s, t)
	m.EnrichAgentFacts(s, t, &facts)
	if len(extraArchetypes) > 0 && facts.SwarmTaskCount > 0 && facts.SwarmTaskCount <= smallSwarmTaskCap {
		for _, arch := range extraArchetypes {
			if norm := normalizeAgentArchetype(arch); norm != "" && !slices.Contains(facts.ActiveArchetypes, norm) {
				facts.ActiveArchetypes = append(facts.ActiveArchetypes, norm)
			}
		}
		slices.Sort(facts.ActiveArchetypes)
	}
	if reg != nil {
		if facts.ExactDigest && reg.ExtensionWitnessAutoAllowed("zero-token-gate-witness") {
			facts.GateWitnessAllowed = true
		}
		if facts.VerifyCommand && reg.BuiltinExecutableAvailable("brokered-verify-worker") {
			facts.VerifyWorkerAllowed = true
		}
	}
	decision := reg.RecommendAgent(facts)
	excluded := map[string]int{}
	for _, code := range decision.Excluded {
		excluded[code]++
	}
	// Include host eligibility and policy signals. Never include a polling cursor,
	// unrelated board message, or non-threshold swarm counts in the identity of a
	// recommendation; small-swarm archetype-cap effects are already reflected in
	// decision.Excluded.
	idFacts := facts
	idFacts.SwarmTaskCount = 0
	idFacts.ActiveArchetypes = nil
	if !idFacts.PrimePrefix || idFacts.SiblingWorkers < 4 {
		idFacts.SiblingWorkers = 0
	} else {
		idFacts.SiblingWorkers = 4
	}
	if idFacts.DownstreamWorkers < 4 {
		idFacts.DownstreamWorkers = 0
	} else {
		idFacts.DownstreamWorkers = 4
	}
	relevant, _ := json.Marshal(struct {
		F AgentFacts
		E map[string]string
	}{idFacts, decision.Excluded})
	mode := "suggest"
	if m != nil && m.routing != nil {
		mode = m.routing.mode
	}
	id := routingKey(routingVersion, decision.InventoryVersion, mode, s.SwarmID, t.Name, fmt.Sprint(max(t.Generation, 1)), s.PermissionPolicy, string(relevant))
	return routingChoice{Task: t.Name, ID: id, Considered: len(decision.CandidateIDs), Eligible: decision.EligibleIDs,
		Exclusions: excluded, SuggestedID: decision.SuggestedID, ReasonCode: decision.ReasonCode, Reason: decision.Reason, Blocker: decision.Blocker}
}

func (l *routingLedger) isDeclined(id string) bool {
	if l == nil || id == "" {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.rows[id].Declined
}

func (l *routingLedger) upsert(r routingRecord) {
	if old, ok := l.rows[r.ID]; ok {
		if old.Updated.After(r.Updated) {
			return
		}
		r.FirstSeen = old.FirstSeen
		r.Offered = old.Offered
		r.Declined = old.Declined
		if old.State == r.State && old.Selected == r.Selected && old.Reviewed == r.Reviewed && old.Model == r.Model &&
			old.Claimed == r.Claimed && old.Reported == r.Reported && old.Rework == r.Rework && old.Dissent == r.Dissent && old.Source == r.Source {
			return
		}
	} else if len(l.rows) >= routingLimit {
		oldest := ""
		for k, rec := range l.rows {
			if oldest == "" || rec.Updated.Before(l.rows[oldest].Updated) {
				oldest = k
			}
		}
		delete(l.rows, oldest)
		l.dropped.Add(1)
	}
	l.rows[r.ID] = r
	l.changed = true
}

func routingTaskNames(s *SwarmSnapshot) []string {
	names := make([]string, 0, len(s.Tasks))
	for name, t := range s.Tasks {
		if t != nil {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

func routingTaskNamesOrdered(s *SwarmSnapshot) []string {
	if s == nil || len(s.Tasks) == 0 {
		return nil
	}
	names := make([]string, 0, len(s.Tasks))
	seen := make(map[string]bool, len(s.Tasks))
	for _, name := range s.TaskOrder {
		if s.Tasks[name] != nil && !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	var rest []string
	for name, t := range s.Tasks {
		if t != nil && !seen[name] {
			rest = append(rest, name)
		}
	}
	sort.Strings(rest)
	return append(names, rest...)
}

func routingOpen(t *TaskRecord) bool {
	result, err := TaskStateRouting(TaskStateRoutingInput{Status: faritext.Exact(t.Status)})
	return err == nil && result.Open
}

// Link the original opportunity to observed task transitions, even when the
// review stage has different eligible profiles. A worker claim cannot count
// as uptake of a reviewer suggestion. Neither proves someone used an output.
func (m *Manager) recordRoutingProgress(r *routingRecord, s *SwarmSnapshot, t *TaskRecord) {
	r.State, r.Reviewed = t.Status, len(t.Reviews) > 0
	r.Claimed, r.Reported = t.ClaimedAt != nil, t.ReportedAt != nil
	r.Rework = t.CodeReworkCount
	if r.Claimed && r.Reported && !t.ReportedAt.Before(*t.ClaimedAt) {
		ms := t.ReportedAt.Sub(*t.ClaimedAt).Milliseconds()
		r.WorkMS = &ms
	}
	for _, review := range t.Reviews {
		r.Dissent = r.Dissent || review.Dissent
	}
	member := s.Members[t.Assignee]
	if r.ReviewStep {
		member = nil
		for _, review := range t.Reviews {
			if reviewer := s.Members[review.Witness]; reviewer != nil && reviewer.Role == RoleVerifier {
				member = reviewer
				if reviewer.Agent == r.Recommendation {
					break
				}
			}
		}
	} else if t.RequiredAgent != "" {
		r.Source = "required"
	}
	if member == nil {
		return
	}
	if r.Source == "" {
		r.Source = "assigned"
	}
	r.Selected = "other"
	if _, ok := m.AgentRegistry().Get(member.Agent); ok {
		r.Selected = member.Agent
	}
	// Never retain free-form model labels or local provider paths.
	if len(member.ModelEnum) <= 96 && strings.IndexFunc(member.ModelEnum, func(c rune) bool {
		return !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || strings.ContainsRune("-_.:", c))
	}) < 0 {
		r.Model = member.ModelEnum
	}
}

func (m *Manager) observeRouting(s *SwarmSnapshot, created []*TaskRecord) {
	if m == nil || m.routing == nil || m.AgentRegistry() == nil || s == nil {
		return
	}
	l := m.routing
	createdSet := make(map[string]bool, len(created))
	names := make([]string, 0, len(created))
	for _, t := range created {
		if t != nil && !createdSet[t.Name] {
			createdSet[t.Name] = true
			names = append(names, t.Name)
		}
	}
	if created == nil {
		names = routingTaskNamesOrdered(s)
	}
	now := time.Now().UTC()
	run := routingKey(s.SwarmID)
	// Snapshot prior opportunities once per coalesced board change. Do not
	// rescore completed work as if it were a new planning opportunity.
	prior := map[string][]routingRecord{}
	if created == nil {
		l.mu.Lock()
		for _, rec := range l.rows {
			if rec.Run == run {
				prior[rec.Task] = append(prior[rec.Task], rec)
			}
		}
		l.mu.Unlock()
	}
	if len(names) > routingLimit {
		l.dropped.Add(uint64(len(names) - routingLimit))
		names = names[:routingLimit]
	}

	var evalOrder []string
	if len(s.Tasks) <= smallSwarmTaskCap {
		evalOrder = routingTaskNamesOrdered(s)
	} else {
		evalOrder = names
	}
	var extraArchetypes []string
	for _, name := range evalOrder {
		t := s.Tasks[name]
		if t == nil {
			continue
		}
		taskID := routingKey(s.SwarmID, name)
		generation := max(t.Generation, 1)
		if created != nil && !createdSet[name] {
			if routingOpen(t) {
				c := m.routingChoiceWithExtra(s, t, extraArchetypes)
				if !l.isDeclined(c.ID) && c.SuggestedID != "" && !slices.Contains(extraArchetypes, c.SuggestedID) {
					extraArchetypes = append(extraArchetypes, c.SuggestedID)
				}
			}
			continue
		}
		if created == nil {
			for _, old := range prior[taskID] {
				if old.Generation != generation {
					continue
				}
				m.recordRoutingProgress(&old, s, t)
				old.Updated = now
				l.mu.Lock()
				l.upsert(old)
				l.mu.Unlock()
			}
			if !routingOpen(t) {
				continue
			}
		}
		c := m.routingChoiceWithExtra(s, t, extraArchetypes)
		if routingOpen(t) && !l.isDeclined(c.ID) && c.SuggestedID != "" && !slices.Contains(extraArchetypes, c.SuggestedID) {
			extraArchetypes = append(extraArchetypes, c.SuggestedID)
		}
		r := routingRecord{ID: c.ID, Run: run, Task: taskID, Generation: generation,
			Version: AgentInventoryVersion(), Mode: l.cohort(s.SwarmID), Pilot: l.mode == "pilot", Considered: c.Considered, Eligible: c.Eligible,
			Exclusions: c.Exclusions, Recommendation: c.SuggestedID, Reason: c.ReasonCode,
			ReviewStep: t.Status == TaskStatusReported, FirstSeen: now, Updated: now}
		m.recordRoutingProgress(&r, s, t)
		l.mu.Lock()
		l.upsert(r)
		l.mu.Unlock()
	}
}

type routingView struct {
	Mode         string          `json:"mode"`
	Version      string          `json:"version"`
	Decisions    []routingChoice `json:"decisions"`
	Observations []routingRecord `json:"observations,omitempty"`
	Dropped      uint64          `json:"dropped,omitempty"`
	Total        int             `json:"total"`
}

func routingViewFor(m *Manager, s *SwarmSnapshot, detail bool, onlyID string) *routingView {
	if m == nil || s == nil || m.routing == nil || m.AgentRegistry() == nil {
		return nil
	}
	l := m.routing
	mode := l.cohort(s.SwarmID)
	if !detail && mode != "suggest" {
		return nil
	}
	v := &routingView{Mode: mode, Version: AgentInventoryVersion(), Decisions: []routingChoice{}}
	var extraArchetypes []string
	for _, name := range routingTaskNamesOrdered(s) {
		t := s.Tasks[name]
		if !routingOpen(t) {
			continue
		}
		c := m.routingChoiceWithExtra(s, t, extraArchetypes)
		c.Declined = l.isDeclined(c.ID)
		if !c.Declined && c.SuggestedID != "" && !slices.Contains(extraArchetypes, c.SuggestedID) {
			extraArchetypes = append(extraArchetypes, c.SuggestedID)
		}
		if onlyID != "" && c.ID != onlyID {
			continue
		}
		// Sequencing a release is useful while its inputs are still pending.
		// Keep other blocked work in detail until it can make progress.
		if !detail && t.Status == TaskStatusWaitingDeps && c.SuggestedID != "cross-repo-conductor" {
			continue
		}
		if !detail && (c.ReasonCode == "required" || l.mode == "pilot" && c.SuggestedID != "cross-repo-conductor") {
			continue
		}
		if !detail && c.SuggestedID == "" && c.Blocker == "" {
			continue
		}
		if !detail && c.Declined {
			continue
		}
		v.Total++
		if len(v.Decisions) < 32 {
			v.Decisions = append(v.Decisions, c)
		}
		if !detail {
			break
		}
	}
	if detail {
		run := routingKey(s.SwarmID)
		l.mu.Lock()
		for _, r := range l.rows {
			if r.Run == run {
				v.Observations = append(v.Observations, r)
			}
		}
		l.mu.Unlock()
		sort.Slice(v.Observations, func(i, j int) bool { return v.Observations[i].Updated.After(v.Observations[j].Updated) })
		if len(v.Observations) > 64 {
			v.Observations = v.Observations[:64]
		}
		v.Dropped = l.dropped.Load()
	}
	return v
}

// RoutingSummary is for authorized status readers. Observation mode deliberately
// adds no prompt or recommendation payload.
func RoutingSummary(m *Manager, s *SwarmSnapshot) *routingView {
	return routingViewFor(m, s, false, "")
}
func RoutingDetail(m *Manager, s *SwarmSnapshot) *routingView { return routingViewFor(m, s, true, "") }

func RoutingAdvice(m *Manager, s *SwarmSnapshot) string {
	v := RoutingSummary(m, s)
	if v == nil || len(v.Decisions) == 0 {
		return ""
	}
	c := v.Decisions[0]
	if c.Blocker != "" {
		return fmt.Sprintf("Profile check for %q. %s", c.Task, c.Blocker)
	}
	if c.SuggestedID == "" {
		return ""
	}
	if t := s.Tasks[c.Task]; t != nil && t.RequiredAgent != "" {
		return ""
	} // already in the signed plan
	// Board observation can lag the first status request. Record the current
	// opportunity before claiming its single prompt, then recheck under lock
	// in case another request offered or declined it in the meantime.
	l := m.routing
	l.mu.Lock()
	_, seen := l.rows[c.ID]
	l.mu.Unlock()
	if !seen {
		m.observeRouting(s, []*TaskRecord{s.Tasks[c.Task]})
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	r, ok := l.rows[c.ID]
	if !ok || r.Offered || r.Declined {
		return ""
	}
	r.Offered = true
	l.rows[c.ID] = r
	l.changed = true
	return fmt.Sprintf("Consider agent %q for %q. %s Check role, permissions and independence before enrollment.", c.SuggestedID, c.Task, c.Reason)
}

// DeclineRouting only changes future advice for this exact set of facts.
func DeclineRouting(m *Manager, s *SwarmSnapshot, id string) bool {
	if id == "" {
		return false
	}
	v := routingViewFor(m, s, false, id)
	if v == nil || len(v.Decisions) != 1 {
		return false
	}
	c := v.Decisions[0]
	if c.ID != id || c.SuggestedID == "" || s.Tasks[c.Task].RequiredAgent != "" {
		return false
	}
	m.observeRouting(s, []*TaskRecord{s.Tasks[c.Task]})
	l := m.routing
	l.mu.Lock()
	defer l.mu.Unlock()
	r, ok := l.rows[id]
	if !ok || r.Declined {
		return false
	}
	r.Declined = true
	l.rows[id] = r
	l.changed = true
	return true
}
