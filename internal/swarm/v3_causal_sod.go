package swarm

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/WillBeebe/nexum/v3/nex"
)

// V3CausalSoDManager enforces Nexum v3 Blueprint §7.5 Hardened Causal
// Stage-Scoped Separation of Duties across Nectere swarm members, Ed25519 keys,
// ConvID/ForkRootConvID/ForkSourceConvID KV-prefix taint closure, transitive
// SubLease delegator lineage, graded blocking dissents, and
// Anti-Dissent-to-Seize-Remediation transitions.
//
// All exported methods are safe for concurrent use.
type V3CausalSoDManager struct {
	mu        sync.RWMutex
	graph     *nex.CausalSoDGraph
	validator *nex.CausalSoDValidator
	policy    nex.CausalSoDPolicy

	actors    map[string]nex.ActorIdentity
	pubs      map[string]nex.Public
	nameToID  map[string]string
	convToIDs map[string][]string
	stages    map[string]bool
	edgesSeen map[string]bool
}

// NewV3CausalSoDManager initializes a Blueprint §7.5 V3CausalSoDManager backed by
// nex.CausalSoDGraph and nex.NewCausalSoDValidator.
func NewV3CausalSoDManager(policies ...nex.CausalSoDPolicy) *V3CausalSoDManager {
	var pol nex.CausalSoDPolicy
	if len(policies) > 0 {
		pol = cloneV3CausalPolicy(policies[0])
	}
	g := nex.NewEmptyCausalSoDGraph(pol)
	return &V3CausalSoDManager{
		graph:     g,
		validator: nex.NewCausalSoDValidator(g),
		policy:    pol,
		actors:    make(map[string]nex.ActorIdentity),
		pubs:      make(map[string]nex.Public),
		nameToID:  make(map[string]string),
		convToIDs: make(map[string][]string),
		stages:    make(map[string]bool),
		edgesSeen: make(map[string]bool),
	}
}

// NewV3CausalSoDManagerFromSwarm constructs a V3CausalSoDManager from a single
// SwarmSnapshot and its KeyVault (plus optional ancestor verifier pool KeyVault),
// mapping Ed25519 keys, ConvID/ForkRootConvID/ForkSourceConvID taint metadata,
// and SubLease delegator edges from lineage.go.
func NewV3CausalSoDManagerFromSwarm(snap *SwarmSnapshot, vault *KeyVault, poolVault *KeyVault, policies ...nex.CausalSoDPolicy) (*V3CausalSoDManager, error) {
	mgr := NewV3CausalSoDManager(policies...)
	if snap != nil {
		if err := mgr.SyncFromSwarm(snap, vault, poolVault); err != nil {
			return nil, err
		}
	}
	return mgr, nil
}

// NewV3CausalSoDManager constructs a tree-aware V3CausalSoDManager for swarmID,
// collecting all ancestor and local member Ed25519 keys, KV-prefix fork taint
// metadata, and transitive SubLease delegator edges via CollectTreeLineageActorsAndEdges.
func (m *Manager) NewV3CausalSoDManager(swarmID string, policies ...nex.CausalSoDPolicy) (*V3CausalSoDManager, error) {
	if m == nil {
		return nil, errors.New("nil swarm manager")
	}
	actors, pubsByID, edges, err := m.CollectTreeLineageActorsAndEdges(swarmID, "")
	if err != nil {
		return nil, err
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	snap := cloneSwarmSnapshot(ls.state)
	ls.mu.RUnlock()

	mgr := NewV3CausalSoDManager(policies...)
	for _, a := range actors {
		if err := mgr.EnsureActor(a); err != nil {
			return nil, err
		}
		if pub, ok := pubsByID[a.ID]; ok {
			mgr.mu.Lock()
			mgr.pubs[a.ID] = cloneV3Public(pub)
			mgr.mu.Unlock()
		}
	}
	if snap != nil {
		mgr.mu.Lock()
		for name, mem := range snap.Members {
			if mem != nil && strings.TrimSpace(mem.PublicID) != "" {
				mgr.indexMemberNameLocked(name, strings.TrimSpace(mem.PublicID))
			}
		}
		mgr.mu.Unlock()
	}
	for _, edge := range edges {
		if err := mgr.AddSubLeaseEdge(edge.ChildActorID, edge.DelegatorActorID, edge.StageID); err != nil {
			return nil, err
		}
	}
	return mgr, nil
}

// Graph returns the underlying nex.CausalSoDGraph.
func (m *V3CausalSoDManager) Graph() *nex.CausalSoDGraph {
	if m == nil {
		return nil
	}
	return m.graph
}

// Validator returns the underlying *nex.CausalSoDValidator hook for ProtocolSpecV3.
func (m *V3CausalSoDManager) Validator() *nex.CausalSoDValidator {
	if m == nil {
		return nil
	}
	return m.validator
}

// SetPolicy replaces the active CausalSoDPolicy and forces graph recompilation.
func (m *V3CausalSoDManager) SetPolicy(policy nex.CausalSoDPolicy) {
	if m == nil || m.graph == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.policy = cloneV3CausalPolicy(policy)
	m.graph.SetPolicy(m.policy)
}

// Policy returns a defensive copy of the active CausalSoDPolicy.
func (m *V3CausalSoDManager) Policy() nex.CausalSoDPolicy {
	if m == nil {
		return nex.CausalSoDPolicy{}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return cloneV3CausalPolicy(m.policy)
}

// AddTrustedAuthorizer pins actorRef -> pub in Policy.TrustedAuthorizers.
func (m *V3CausalSoDManager) AddTrustedAuthorizer(actorRef string, pub ed25519.PublicKey) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	if len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: invalid Ed25519 authorizer public key length %d", nex.ErrCausalSoDViolation, len(pub))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	id := m.resolveActorIDLocked(actorRef)
	if id == "" {
		id = strings.TrimSpace(actorRef)
	}
	if id == "" {
		return fmt.Errorf("%w: authorizer ID is required", nex.ErrCausalSoDViolation)
	}
	if m.policy.TrustedAuthorizers == nil {
		m.policy.TrustedAuthorizers = make(map[string]ed25519.PublicKey)
	}
	m.policy.TrustedAuthorizers[id] = append(ed25519.PublicKey(nil), pub...)
	m.graph.SetPolicy(m.policy)
	return nil
}

// AddTrustedAccordVoter pins voterRef -> pub in Policy.TrustedAccordVoters.
func (m *V3CausalSoDManager) AddTrustedAccordVoter(voterRef string, pub ed25519.PublicKey) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	if len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: invalid Ed25519 voter public key length %d", nex.ErrCausalSoDViolation, len(pub))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	id := m.resolveActorIDLocked(voterRef)
	if id == "" {
		id = strings.TrimSpace(voterRef)
	}
	if id == "" {
		return fmt.Errorf("%w: voter ID is required", nex.ErrCausalSoDViolation)
	}
	if m.policy.TrustedAccordVoters == nil {
		m.policy.TrustedAccordVoters = make(map[string]ed25519.PublicKey)
	}
	m.policy.TrustedAccordVoters[id] = append(ed25519.PublicKey(nil), pub...)
	m.graph.SetPolicy(m.policy)
	return nil
}

// RegisterActor registers a new ActorIdentity into the underlying CausalSoDGraph.
func (m *V3CausalSoDManager) RegisterActor(actor nex.ActorIdentity) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.registerActorLocked(actor, nex.Public{}, "")
}

// EnsureActor idempotently registers actor, failing closed if an already
// registered actor ID attempts to change its Ed25519 PubKey or fork lineage.
func (m *V3CausalSoDManager) EnsureActor(actor nex.ActorIdentity) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if prev, exists := m.actors[actor.ID]; exists {
		return verifyActorImmutability(prev, actor)
	}
	return m.registerActorLocked(actor, nex.Public{}, "")
}

// RegisterActorWithPublic registers an actor bound to a full nex.Public record
// and optional Nectere member alias name.
func (m *V3CausalSoDManager) RegisterActorWithPublic(name string, pub nex.Public, modelFamily, convID, forkSourceConvID, forkRootConvID string, isCoordinator bool) (nex.ActorIdentity, error) {
	if m == nil || m.graph == nil {
		return nex.ActorIdentity{}, nex.ErrCausalSoDViolation
	}
	if err := pub.Validate(); err != nil {
		return nex.ActorIdentity{}, fmt.Errorf("%w: %v", nex.ErrCausalSoDViolation, err)
	}
	actor := nex.ActorIdentity{
		ID:               pub.ID(),
		PubKey:           append(ed25519.PublicKey(nil), pub.Signing...),
		ModelFamily:      strings.ToLower(strings.TrimSpace(modelFamily)),
		ConvID:           strings.TrimSpace(convID),
		ForkSourceConvID: strings.TrimSpace(forkSourceConvID),
		ForkRootConvID:   strings.TrimSpace(forkRootConvID),
		IsCoordinator:    isCoordinator,
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if prev, exists := m.actors[actor.ID]; exists {
		if err := verifyActorImmutability(prev, actor); err != nil {
			return nex.ActorIdentity{}, err
		}
		if name != "" {
			m.indexMemberNameLocked(name, actor.ID)
		}
		if _, ok := m.pubs[actor.ID]; !ok {
			m.pubs[actor.ID] = cloneV3Public(pub)
		}
		return cloneV3Actor(prev), nil
	}
	if err := m.registerActorLocked(actor, pub, name); err != nil {
		return nex.ActorIdentity{}, err
	}
	return cloneV3Actor(actor), nil
}

// RegisterMember maps a Nectere MemberRecord and its nex.Public Ed25519 key
// into CausalSoDGraph, enforcing PublicID parity and preserving ConvID,
// ForkSourceConvID, and ForkRootConvID lineage.
func (m *V3CausalSoDManager) RegisterMember(mem *MemberRecord, pub nex.Public, isCoordinator bool) (nex.ActorIdentity, error) {
	if mem == nil {
		return nex.ActorIdentity{}, fmt.Errorf("%w: nil member record", nex.ErrCausalSoDViolation)
	}
	if err := pub.Validate(); err != nil {
		return nex.ActorIdentity{}, fmt.Errorf("%w: member @%s invalid public key: %v", nex.ErrCausalSoDViolation, mem.Name, err)
	}
	if pid := strings.TrimSpace(mem.PublicID); pid != "" && pid != pub.ID() {
		return nex.ActorIdentity{}, fmt.Errorf("%w: member @%s public_id %q mismatches Ed25519 pubkey ID %q", nex.ErrCausalSoDViolation, mem.Name, pid, pub.ID())
	}
	fam := strings.ToLower(strings.TrimSpace(mem.ModelFamily))
	if fam == "" && (mem.ModelLabel != "" || mem.ModelEnum != "" || mem.ModelRequested != "") {
		fam = inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
	}
	return m.RegisterActorWithPublic(
		mem.Name,
		pub,
		fam,
		mem.ConversationID,
		mem.ForkSourceConvID,
		mem.ForkRootConvID,
		isCoordinator,
	)
}

// SyncFromSwarm registers all members from snap (resolving Ed25519 keys from
// vault / poolVault) and wires all SubLease delegator edges via CollectSubLeaseDelegatorEdges.
func (m *V3CausalSoDManager) SyncFromSwarm(snap *SwarmSnapshot, vault *KeyVault, poolVault *KeyVault) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	if snap == nil {
		return errors.New("nil swarm snapshot")
	}

	isRoot := snap.Lineage == nil || strings.TrimSpace(snap.Lineage.ParentSwarmID) == ""
	names := make([]string, 0, len(snap.Members))
	for name := range snap.Members {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		mem := snap.Members[name]
		if mem == nil {
			continue
		}
		mv := vault
		if mem.Inherited && poolVault != nil {
			mv = poolVault
		}
		if mv != nil {
			pub, ok, err := mv.PublicKey(mem.Name)
			if err != nil {
				return fmt.Errorf("load public key for @%s: %w", mem.Name, err)
			}
			if ok {
				if _, err := m.RegisterMember(mem, pub, isRoot && mem.Role == RoleCoordinator); err != nil {
					return err
				}
				continue
			}
		}
		pid := strings.TrimSpace(mem.PublicID)
		if pid == "" {
			continue
		}
		fam := strings.ToLower(strings.TrimSpace(mem.ModelFamily))
		if fam == "" && (mem.ModelLabel != "" || mem.ModelEnum != "" || mem.ModelRequested != "") {
			fam = inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
		}
		actor := nex.ActorIdentity{
			ID:               pid,
			ModelFamily:      fam,
			ConvID:           strings.TrimSpace(mem.ConversationID),
			ForkSourceConvID: strings.TrimSpace(mem.ForkSourceConvID),
			ForkRootConvID:   strings.TrimSpace(mem.ForkRootConvID),
			IsCoordinator:    isRoot && mem.Role == RoleCoordinator,
		}
		if err := m.EnsureActor(actor); err != nil {
			return err
		}
		m.mu.Lock()
		m.indexMemberNameLocked(mem.Name, pid)
		m.mu.Unlock()
	}

	for _, edge := range CollectSubLeaseDelegatorEdges(snap, "") {
		m.mu.RLock()
		_, hasChild := m.actors[edge.ChildActorID]
		_, hasDelegator := m.actors[edge.DelegatorActorID]
		m.mu.RUnlock()
		if !hasChild || !hasDelegator {
			continue
		}
		if err := m.AddSubLeaseEdge(edge.ChildActorID, edge.DelegatorActorID, edge.StageID); err != nil {
			return err
		}
	}
	return nil
}

// ResolveActorID resolves a member name ("w1", "@w1"), ConvID, or canonical
// actor ID to the registered CausalSoDGraph actor ID.
func (m *V3CausalSoDManager) ResolveActorID(actorRef string) string {
	if m == nil {
		return ""
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.resolveActorIDLocked(actorRef)
}

// PublicForActor returns the registered nex.Public key for actorRef if known.
func (m *V3CausalSoDManager) PublicForActor(actorRef string) (nex.Public, bool) {
	if m == nil {
		return nex.Public{}, false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	id := m.resolveActorIDLocked(actorRef)
	if id == "" {
		return nex.Public{}, false
	}
	pub, ok := m.pubs[id]
	if !ok {
		return nex.Public{}, false
	}
	return cloneV3Public(pub), true
}

// Participants returns all registered nex.Public identities sorted by ID().
func (m *V3CausalSoDManager) Participants() []nex.Public {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]nex.Public, 0, len(m.pubs))
	for _, pub := range m.pubs {
		out = append(out, cloneV3Public(pub))
	}
	slices.SortFunc(out, func(a, b nex.Public) int {
		return strings.Compare(a.ID(), b.ID())
	})
	return out
}

// ParticipantMap returns a map of pub.ID() -> nex.Public for offline verifiers.
func (m *V3CausalSoDManager) ParticipantMap() map[string]nex.Public {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]nex.Public, len(m.pubs))
	for id, pub := range m.pubs {
		out[id] = cloneV3Public(pub)
	}
	return out
}

// AddSubLeaseEdge records a SubLease delegator edge (delegator -> child) in
// CausalSoDGraph, deduplicating repeated calls.
func (m *V3CausalSoDManager) AddSubLeaseEdge(childRef, delegatorRef, stageID string) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	childID := m.resolveActorIDLocked(childRef)
	if childID == "" {
		childID = strings.TrimSpace(childRef)
	}
	delegatorID := m.resolveActorIDLocked(delegatorRef)
	if delegatorID == "" {
		delegatorID = strings.TrimSpace(delegatorRef)
	}
	sid := strings.TrimSpace(stageID)
	key := childID + "|" + delegatorID + "|" + sid
	if m.edgesSeen[key] {
		return nil
	}
	if err := m.graph.AddSubLeaseEdge(nex.SubLeaseEdge{
		ChildActorID:     childID,
		DelegatorActorID: delegatorID,
		StageID:          sid,
	}); err != nil {
		return err
	}
	m.edgesSeen[key] = true
	return nil
}

// AddSubLeaseChain links leafChildRef -> delegatorRefs[0] -> delegatorRefs[1] -> ...
// transitively into CausalSoDGraph.
func (m *V3CausalSoDManager) AddSubLeaseChain(leafChildRef string, delegatorRefs []string, stageID string) error {
	if len(delegatorRefs) == 0 {
		return nil
	}
	curChild := leafChildRef
	for _, del := range delegatorRefs {
		if strings.TrimSpace(del) == "" {
			continue
		}
		if err := m.AddSubLeaseEdge(curChild, del, stageID); err != nil {
			return err
		}
		curChild = del
	}
	return nil
}

// AddStage registers a StageArtifactEvent into the underlying CausalSoDGraph.
func (m *V3CausalSoDManager) AddStage(stage nex.StageArtifactEvent) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	resolved := m.resolveStageRefsLocked(stage)
	if err := m.graph.AddStage(resolved); err != nil {
		return err
	}
	m.stages[resolved.StageID] = true
	return nil
}

// EnsureStage idempotently registers stage if its StageID is not yet in the graph.
func (m *V3CausalSoDManager) EnsureStage(stage nex.StageArtifactEvent) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stages[stage.StageID] {
		return nil
	}
	resolved := m.resolveStageRefsLocked(stage)
	if err := m.graph.AddStage(resolved); err != nil {
		return err
	}
	m.stages[resolved.StageID] = true
	return nil
}

// EnsureSpecStages registers any stages from spec.Stages not yet present in the
// live CausalSoDGraph in topological order with parent edges and taint propagation.
func (m *V3CausalSoDManager) EnsureSpecStages(spec nex.ProtocolSpecV3) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	bundle, err := m.graph.ExportProofBundle()
	if err != nil {
		return err
	}
	existing := make(map[string]nex.StageArtifactEvent, len(bundle.Stages))
	for _, st := range bundle.Stages {
		existing[st.StageID] = st
	}

	specByID := make(map[string]nex.StageSpec, len(spec.Stages))
	parentsByID := make(map[string][]string, len(spec.Stages))
	adj := make(map[string][]string, len(spec.Stages))
	inDeg := make(map[string]int, len(spec.Stages))
	for _, st := range spec.Stages {
		specByID[st.ID] = st
		inDeg[st.ID] = 0
	}
	for _, tr := range spec.Transitions {
		if _, ok := specByID[tr.From]; !ok {
			continue
		}
		if _, ok := specByID[tr.To]; !ok {
			continue
		}
		if !slices.Contains(parentsByID[tr.To], tr.From) {
			parentsByID[tr.To] = append(parentsByID[tr.To], tr.From)
			adj[tr.From] = append(adj[tr.From], tr.To)
			inDeg[tr.To]++
		}
	}

	ready := make([]string, 0, len(spec.Stages))
	for _, st := range spec.Stages {
		if inDeg[st.ID] == 0 {
			ready = append(ready, st.ID)
		}
	}
	order := make([]string, 0, len(spec.Stages))
	for len(ready) > 0 {
		cur := ready[0]
		ready = ready[1:]
		order = append(order, cur)
		for _, nxt := range adj[cur] {
			inDeg[nxt]--
			if inDeg[nxt] == 0 {
				ready = append(ready, nxt)
			}
		}
	}
	if len(order) < len(spec.Stages) {
		for _, st := range spec.Stages {
			if !slices.Contains(order, st.ID) {
				order = append(order, st.ID)
			}
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	for _, sid := range order {
		if st, ok := existing[sid]; ok {
			m.stages[st.StageID] = true
			continue
		}
		if m.stages[sid] {
			continue
		}
		stSpec := specByID[sid]
		parents := slices.Clone(parentsByID[sid])
		slices.Sort(parents)
		gen := 1
		hasParentDissent := false
		for _, pid := range parents {
			if pst, ok := existing[pid]; ok {
				if pst.Generation > gen {
					gen = pst.Generation
				}
				if len(pst.BlockingDissenters) > 0 {
					hasParentDissent = true
				}
			}
		}
		if hasParentDissent {
			gen++
		}
		ev := nex.StageArtifactEvent{
			StageID:          stSpec.ID,
			Generation:       gen,
			ParentStageIDs:   parents,
			TaintPropagating: len(stSpec.AllowedWorkers) == 0 && len(parents) > 0,
		}
		if err := m.graph.AddStage(ev); err != nil {
			return err
		}
		m.stages[sid] = true
		existing[sid] = ev
	}
	return nil
}

// AdmitWorker atomically admits actorRef in StageRoleWorker on stageID.
func (m *V3CausalSoDManager) AdmitWorker(stageID, actorRef string) error {
	return m.admitRole(stageID, actorRef, nex.StageRoleWorker)
}

// AdmitDelegator atomically admits actorRef in StageRoleDelegator on stageID.
func (m *V3CausalSoDManager) AdmitDelegator(stageID, actorRef string) error {
	return m.admitRole(stageID, actorRef, nex.StageRoleDelegator)
}

// AdmitReviewer atomically admits actorRef in StageRoleReviewer on stageID.
func (m *V3CausalSoDManager) AdmitReviewer(stageID, actorRef string) error {
	return m.admitRole(stageID, actorRef, nex.StageRoleReviewer)
}

// AdmitDecider atomically admits actorRef in StageRoleDecider on stageID.
func (m *V3CausalSoDManager) AdmitDecider(stageID, actorRef string) error {
	return m.admitRole(stageID, actorRef, nex.StageRoleDecider)
}

// RecordBlockingDissent atomically records actorRef as a blocking dissenter on stageID.
func (m *V3CausalSoDManager) RecordBlockingDissent(stageID, actorRef string) error {
	return m.admitRole(stageID, actorRef, nex.StageRoleBlockingDissenter)
}

// RecordReviewOutcome records a witness review outcome into CausalSoDGraph
// fail-closed, recording a blocking dissent whenever !approve || severity.IsBlocking(policy).
func (m *V3CausalSoDManager) RecordReviewOutcome(stageID, reviewerRef string, approve bool, severity nex.ReviewSeverity, policy nex.GradedReviewPolicy) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	if !severity.Valid() {
		return fmt.Errorf("%w: invalid review severity %q", nex.ErrProtocolV3Review, severity)
	}
	if err := policy.Validate(); err != nil {
		return err
	}
	if severity == nex.SeverityBlocking && approve {
		return fmt.Errorf("%w: blocking severity cannot approve", nex.ErrProtocolV3Review)
	}
	if !approve || severity.IsBlocking(policy) {
		return m.RecordBlockingDissent(stageID, reviewerRef)
	}
	return m.AdmitReviewer(stageID, reviewerRef)
}

// AdmitStageReport verifies a signed StageReport against spec and commits the
// worker role into the live CausalSoDGraph via CausalSoDValidator.AdmitStageReport.
func (m *V3CausalSoDManager) AdmitStageReport(spec nex.ProtocolSpecV3, rep nex.StageReport) error {
	if m == nil || m.validator == nil {
		return nex.ErrCausalSoDViolation
	}
	return m.validator.AdmitStageReport(spec, rep)
}

// AdmitGradedReview verifies a signed GradedReview against spec and commits it
// into CausalSoDGraph (recording BlockingDissenters whenever !approve || severity.IsBlocking).
func (m *V3CausalSoDManager) AdmitGradedReview(spec nex.ProtocolSpecV3, rev nex.GradedReview) error {
	if m == nil || m.validator == nil {
		return nex.ErrCausalSoDViolation
	}
	return m.validator.AdmitGradedReview(spec, rev)
}

// AdmitStageTransition verifies a signed StageTransitionRecord against spec and
// commits the decider role into the live CausalSoDGraph.
func (m *V3CausalSoDManager) AdmitStageTransition(spec nex.ProtocolSpecV3, tr nex.StageTransitionRecord) error {
	if m == nil || m.validator == nil {
		return nex.ErrCausalSoDViolation
	}
	return m.validator.AdmitStageTransition(spec, tr)
}

// AuthorizeRemediation enforces Blueprint §7.5 Anti-Dissent-to-Seize-Remediation
// transitions via CausalSoDGraph.AuthorizeRemediationTransition.
func (m *V3CausalSoDManager) AuthorizeRemediation(fromStageID string, target *nex.StageArtifactEvent, auth nex.RemediationAuthorization) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	if target == nil {
		return fmt.Errorf("%w: nil remediation target stage", nex.ErrDissentSeizeViolation)
	}
	m.mu.Lock()
	resolvedTarget := m.resolveStageRefsLocked(*target)
	resolvedAuth := auth
	if wID := m.resolveActorIDLocked(resolvedAuth.AuthorizedWorkerID); wID != "" {
		resolvedAuth.AuthorizedWorkerID = wID
	}
	if aID := m.resolveActorIDLocked(resolvedAuth.AuthorizerID); aID != "" {
		resolvedAuth.AuthorizerID = aID
	}
	m.mu.Unlock()

	if err := m.graph.AuthorizeRemediationTransition(fromStageID, &resolvedTarget, resolvedAuth); err != nil {
		return err
	}
	m.mu.Lock()
	m.stages[resolvedTarget.StageID] = true
	m.mu.Unlock()
	*target = resolvedTarget
	return nil
}

// AuthorizeCoordinatorRemediation signs a Kind="coordinator" RemediationAuthorization
// and applies AuthorizeRemediationTransition atomically.
func (m *V3CausalSoDManager) AuthorizeCoordinatorRemediation(
	fromStageID string,
	target *nex.StageArtifactEvent,
	authorizerPriv ed25519.PrivateKey,
	authorizerRef, authorizedWorkerRef string,
) (nex.RemediationAuthorization, error) {
	if m == nil || m.graph == nil {
		return nex.RemediationAuthorization{}, nex.ErrCausalSoDViolation
	}
	if target == nil {
		return nex.RemediationAuthorization{}, fmt.Errorf("%w: nil target stage", nex.ErrDissentSeizeViolation)
	}
	authorizerID := m.ResolveActorID(authorizerRef)
	if authorizerID == "" {
		authorizerID = strings.TrimSpace(authorizerRef)
	}
	workerID := m.ResolveActorID(authorizedWorkerRef)
	if workerID == "" {
		workerID = strings.TrimSpace(authorizedWorkerRef)
	}
	auth := nex.RemediationAuthorization{
		TargetStageID:      target.StageID,
		FromStageID:        fromStageID,
		AuthorizedWorkerID: workerID,
		Kind:               "coordinator",
		AuthorizerID:       authorizerID,
	}
	if err := nex.SignRemediationAuthorization(authorizerPriv, &auth); err != nil {
		return nex.RemediationAuthorization{}, err
	}
	if err := m.AuthorizeRemediation(fromStageID, target, auth); err != nil {
		return nex.RemediationAuthorization{}, err
	}
	return auth, nil
}

// AuthorizeAccordRemediation verifies proof via nex.NewAccordRemediationAuthorization
// and applies AuthorizeRemediationTransition atomically.
func (m *V3CausalSoDManager) AuthorizeAccordRemediation(
	fromStageID string,
	target *nex.StageArtifactEvent,
	authorizerPriv ed25519.PrivateKey,
	authorizerRef, authorizedWorkerRef string,
	proof nex.AccordRemediationProof,
) (nex.RemediationAuthorization, error) {
	if m == nil || m.graph == nil {
		return nex.RemediationAuthorization{}, nex.ErrCausalSoDViolation
	}
	if target == nil {
		return nex.RemediationAuthorization{}, fmt.Errorf("%w: nil target stage", nex.ErrDissentSeizeViolation)
	}
	authorizerID := m.ResolveActorID(authorizerRef)
	if authorizerID == "" {
		authorizerID = strings.TrimSpace(authorizerRef)
	}
	workerID := m.ResolveActorID(authorizedWorkerRef)
	if workerID == "" {
		workerID = strings.TrimSpace(authorizedWorkerRef)
	}
	authPtr, err := nex.NewAccordRemediationAuthorization(target.StageID, fromStageID, workerID, authorizerID, authorizerPriv, proof)
	if err != nil {
		return nex.RemediationAuthorization{}, err
	}
	if err := m.AuthorizeRemediation(fromStageID, target, *authPtr); err != nil {
		return nex.RemediationAuthorization{}, err
	}
	return *authPtr, nil
}

// CausalWriters returns the sorted transitive CausalWriters closure for stageID
// (direct worker, SubLease delegators, propagating lineage, and fork-taint closure).
func (m *V3CausalSoDManager) CausalWriters(stageID string) ([]string, error) {
	if m == nil || m.graph == nil {
		return nil, nex.ErrCausalSoDViolation
	}
	return m.graph.CausalWriters(stageID)
}

// AreForkTainted reports whether actorARef and actorBRef belong to the same
// ConvID / ForkSourceConvID / ForkRootConvID KV-prefix taint equivalence class.
func (m *V3CausalSoDManager) AreForkTainted(actorARef, actorBRef string) bool {
	if m == nil || m.graph == nil {
		return false
	}
	idA := m.ResolveActorID(actorARef)
	if idA == "" {
		idA = strings.TrimSpace(actorARef)
	}
	idB := m.ResolveActorID(actorBRef)
	if idB == "" {
		idB = strings.TrimSpace(actorBRef)
	}
	return m.graph.AreForkTainted(idA, idB)
}

// ForkTaintClosure returns all registered actor IDs sharing the same
// ConvID / ForkSourceConvID / ForkRootConvID KV-prefix taint equivalence class
// as actorRef (sorted).
func (m *V3CausalSoDManager) ForkTaintClosure(actorRef string) ([]string, error) {
	if m == nil || m.graph == nil {
		return nil, nex.ErrCausalSoDViolation
	}
	id := m.ResolveActorID(actorRef)
	if id == "" {
		id = strings.TrimSpace(actorRef)
	}
	bundle, err := m.graph.ExportProofBundle()
	if err != nil {
		return nil, err
	}
	found := false
	for _, a := range bundle.Actors {
		if a.ID == id {
			found = true
			break
		}
	}
	if !found {
		return nil, fmt.Errorf("%w: unknown actor %q", nex.ErrCausalSoDViolation, actorRef)
	}
	var out []string
	for _, a := range bundle.Actors {
		if m.graph.AreForkTainted(id, a.ID) {
			out = append(out, a.ID)
		}
	}
	slices.Sort(out)
	return out, nil
}

// Validate validates the entire live CausalSoDGraph against Blueprint §7.5.
func (m *V3CausalSoDManager) Validate() error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	return m.graph.Validate()
}

// ExportProofBundle exports an immutable offline-verifiable CausalSoDProofBundle.
func (m *V3CausalSoDManager) ExportProofBundle() (nex.CausalSoDProofBundle, error) {
	if m == nil || m.graph == nil {
		return nex.CausalSoDProofBundle{}, nex.ErrCausalSoDViolation
	}
	return m.graph.ExportProofBundle()
}

// VerifyProofBundle exports the current CausalSoDProofBundle and verifies it
// offline using nex.VerifyCausalSoDProof.
func (m *V3CausalSoDManager) VerifyProofBundle() error {
	bundle, err := m.ExportProofBundle()
	if err != nil {
		return err
	}
	return nex.VerifyCausalSoDProof(bundle)
}

// ExportAndVerifyProofBundleJSON exports the proof bundle, verifies it via
// nex.VerifyCausalSoDProof, marshals to JSON, and re-verifies after round-trip.
func (m *V3CausalSoDManager) ExportAndVerifyProofBundleJSON() ([]byte, nex.CausalSoDProofBundle, error) {
	bundle, err := m.ExportProofBundle()
	if err != nil {
		return nil, nex.CausalSoDProofBundle{}, err
	}
	if err := nex.VerifyCausalSoDProof(bundle); err != nil {
		return nil, nex.CausalSoDProofBundle{}, err
	}
	raw, err := json.Marshal(bundle)
	if err != nil {
		return nil, nex.CausalSoDProofBundle{}, err
	}
	decoded, err := VerifyCausalSoDProofBundleJSON(raw)
	if err != nil {
		return nil, nex.CausalSoDProofBundle{}, err
	}
	return raw, decoded, nil
}

// VerifyCausalSoDProofBundleJSON decodes a serialized CausalSoDProofBundle and
// verifies it offline via nex.VerifyCausalSoDProof.
func VerifyCausalSoDProofBundleJSON(raw []byte) (nex.CausalSoDProofBundle, error) {
	var bundle nex.CausalSoDProofBundle
	if err := json.Unmarshal(raw, &bundle); err != nil {
		return nex.CausalSoDProofBundle{}, fmt.Errorf("%w: decode CausalSoDProofBundle: %v", nex.ErrCausalSoDViolation, err)
	}
	if err := nex.VerifyCausalSoDProof(bundle); err != nil {
		return nex.CausalSoDProofBundle{}, err
	}
	return bundle, nil
}

// VerifyTranscriptAndProof runs pure offline nex.CausalSoDValidator.VerifyTranscriptAndProof
// against spec and exec without mutating live graph state.
func (m *V3CausalSoDManager) VerifyTranscriptAndProof(spec nex.ProtocolSpecV3, exec nex.ProtocolV3Transcript) error {
	if m == nil || m.validator == nil {
		return nex.ErrCausalSoDViolation
	}
	specCopy := spec
	if specCopy.SoDValidator == nil {
		specCopy.SoDValidator = m.validator
	} else if cv, ok := specCopy.SoDValidator.(*nex.CausalSoDValidator); !ok || cv.Graph() != m.graph {
		return fmt.Errorf("%w: spec.SoDValidator does not match V3CausalSoDManager validator", nex.ErrProtocolV3SoD)
	}
	return m.validator.VerifyTranscriptAndProof(specCopy, exec)
}

func (m *V3CausalSoDManager) admitRole(stageID, actorRef, role string) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	actorID := m.ResolveActorID(actorRef)
	if actorID == "" {
		actorID = strings.TrimSpace(actorRef)
	}
	return m.graph.AdmitStageAction(stageID, actorID, role)
}

func (m *V3CausalSoDManager) registerActorLocked(actor nex.ActorIdentity, pub nex.Public, memberName string) error {
	if err := m.graph.RegisterActor(actor); err != nil {
		return err
	}
	cp := cloneV3Actor(actor)
	m.actors[cp.ID] = cp
	if len(pub.Signing) == ed25519.PublicKeySize {
		m.pubs[cp.ID] = cloneV3Public(pub)
	}
	if cp.ConvID != "" && !slices.Contains(m.convToIDs[cp.ConvID], cp.ID) {
		m.convToIDs[cp.ConvID] = append(m.convToIDs[cp.ConvID], cp.ID)
	}
	if memberName != "" {
		m.indexMemberNameLocked(memberName, cp.ID)
	}
	return nil
}

func (m *V3CausalSoDManager) indexMemberNameLocked(name, actorID string) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || actorID == "" {
		return
	}
	m.nameToID[trimmed] = actorID
	if norm := normalizeMemberName(trimmed); norm != "" {
		m.nameToID[norm] = actorID
	}
}

func (m *V3CausalSoDManager) resolveActorIDLocked(ref string) string {
	trimmed := strings.TrimSpace(ref)
	if trimmed == "" {
		return ""
	}
	if _, ok := m.actors[trimmed]; ok {
		return trimmed
	}
	if id, ok := m.nameToID[trimmed]; ok {
		return id
	}
	if norm := normalizeMemberName(trimmed); norm != "" {
		if id, ok := m.nameToID[norm]; ok {
			return id
		}
	}
	if ids := m.convToIDs[trimmed]; len(ids) == 1 {
		return ids[0]
	}
	return ""
}

func (m *V3CausalSoDManager) resolveStageRefsLocked(st nex.StageArtifactEvent) nex.StageArtifactEvent {
	out := st
	if out.WorkerID != "" {
		if id := m.resolveActorIDLocked(out.WorkerID); id != "" {
			out.WorkerID = id
		}
	}
	if len(out.DelegatorChain) > 0 {
		out.DelegatorChain = make([]string, len(st.DelegatorChain))
		for i, d := range st.DelegatorChain {
			if id := m.resolveActorIDLocked(d); id != "" {
				out.DelegatorChain[i] = id
			} else {
				out.DelegatorChain[i] = d
			}
		}
	}
	if len(out.Reviewers) > 0 {
		out.Reviewers = make([]string, len(st.Reviewers))
		for i, r := range st.Reviewers {
			if id := m.resolveActorIDLocked(r); id != "" {
				out.Reviewers[i] = id
			} else {
				out.Reviewers[i] = r
			}
		}
	}
	if len(out.Deciders) > 0 {
		out.Deciders = make([]string, len(st.Deciders))
		for i, d := range st.Deciders {
			if id := m.resolveActorIDLocked(d); id != "" {
				out.Deciders[i] = id
			} else {
				out.Deciders[i] = d
			}
		}
	}
	if len(out.BlockingDissenters) > 0 {
		out.BlockingDissenters = make([]string, len(st.BlockingDissenters))
		for i, b := range st.BlockingDissenters {
			if id := m.resolveActorIDLocked(b); id != "" {
				out.BlockingDissenters[i] = id
			} else {
				out.BlockingDissenters[i] = b
			}
		}
	}
	out.ParentStageIDs = slices.Clone(st.ParentStageIDs)
	return out
}

func verifyActorImmutability(prev, next nex.ActorIdentity) error {
	if len(prev.PubKey) > 0 && len(next.PubKey) > 0 && !bytes.Equal(prev.PubKey, next.PubKey) {
		return fmt.Errorf("%w: actor %q Ed25519 public key mismatch", nex.ErrCausalSoDViolation, prev.ID)
	}
	if prev.ConvID != "" && next.ConvID != "" && prev.ConvID != next.ConvID {
		return fmt.Errorf("%w: actor %q ConvID immutable (%q != %q)", nex.ErrCausalSoDViolation, prev.ID, prev.ConvID, next.ConvID)
	}
	if prev.ForkSourceConvID != "" && next.ForkSourceConvID != "" && prev.ForkSourceConvID != next.ForkSourceConvID {
		return fmt.Errorf("%w: actor %q ForkSourceConvID immutable (%q != %q)", nex.ErrForkTaintViolation, prev.ID, prev.ForkSourceConvID, next.ForkSourceConvID)
	}
	if prev.ForkRootConvID != "" && next.ForkRootConvID != "" && prev.ForkRootConvID != next.ForkRootConvID {
		return fmt.Errorf("%w: actor %q ForkRootConvID immutable (%q != %q)", nex.ErrForkTaintViolation, prev.ID, prev.ForkRootConvID, next.ForkRootConvID)
	}
	return nil
}

func cloneV3Actor(a nex.ActorIdentity) nex.ActorIdentity {
	out := a
	if len(a.PubKey) > 0 {
		out.PubKey = append(ed25519.PublicKey(nil), a.PubKey...)
	}
	return out
}

func cloneV3Public(p nex.Public) nex.Public {
	return nex.Public{
		Signing:    slices.Clone(p.Signing),
		Encryption: slices.Clone(p.Encryption),
	}
}

func cloneV3CausalPolicy(p nex.CausalSoDPolicy) nex.CausalSoDPolicy {
	out := p
	if len(p.TrustedAuthorizers) > 0 {
		out.TrustedAuthorizers = make(map[string]ed25519.PublicKey, len(p.TrustedAuthorizers))
		for k, v := range p.TrustedAuthorizers {
			out.TrustedAuthorizers[k] = append(ed25519.PublicKey(nil), v...)
		}
	}
	if len(p.TrustedAccordVoters) > 0 {
		out.TrustedAccordVoters = make(map[string]ed25519.PublicKey, len(p.TrustedAccordVoters))
		for k, v := range p.TrustedAccordVoters {
			out.TrustedAccordVoters[k] = append(ed25519.PublicKey(nil), v...)
		}
	}
	return out
}
