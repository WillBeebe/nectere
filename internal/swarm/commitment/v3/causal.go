package v3

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// SubleaseDeciderVaultKey is the KeyVault key holding the swarm's sublease decider Ed25519 identity.
const SubleaseDeciderVaultKey = "_sublease_decider"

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

func NewV3CausalSoDManager(policies ...nex.CausalSoDPolicy) *V3CausalSoDManager {
	var pol nex.CausalSoDPolicy
	if len(policies) > 0 {
		pol = CloneV3CausalPolicy(policies[0])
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

func NewV3CausalSoDManagerFromSwarm(snap *SwarmSnapshot, vault, poolVault *KeyVault, policies ...nex.CausalSoDPolicy) (*V3CausalSoDManager, error) {
	mgr := NewV3CausalSoDManager(policies...)
	if snap != nil {
		if err := mgr.SyncFromSwarm(snap, vault, poolVault); err != nil {
			return nil, err
		}
	}
	return mgr, nil
}

func (m *V3CausalSoDManager) Graph() *nex.CausalSoDGraph {
	if m == nil {
		return nil
	}
	return m.graph
}

func (m *V3CausalSoDManager) Validator() *nex.CausalSoDValidator {
	if m == nil {
		return nil
	}
	return m.validator
}

func (m *V3CausalSoDManager) SetPolicy(policy nex.CausalSoDPolicy) {
	if m == nil || m.graph == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.policy = CloneV3CausalPolicy(policy)
	m.graph.SetPolicy(m.policy)
}

func (m *V3CausalSoDManager) Policy() nex.CausalSoDPolicy {
	if m == nil {
		return nex.CausalSoDPolicy{}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return CloneV3CausalPolicy(m.policy)
}

func withGraphLocked[T any](m *V3CausalSoDManager, fn func() (T, error)) (T, error) {
	return withGraph(m, func() (T, error) {
		m.mu.Lock()
		defer m.mu.Unlock()
		return fn()
	})
}

func withGraphErrLocked(m *V3CausalSoDManager, fn func() error) error {
	return withGraphErr(m, func() error {
		m.mu.Lock()
		defer m.mu.Unlock()
		return fn()
	})
}

func (m *V3CausalSoDManager) addTrustedKey(isVoter bool, ref string, pub ed25519.PublicKey) error {
	label := "authorizer"
	mpSelect := func() *map[string]ed25519.PublicKey { return &m.policy.TrustedAuthorizers }
	if isVoter {
		label = "voter"
		mpSelect = func() *map[string]ed25519.PublicKey { return &m.policy.TrustedAccordVoters }
	}
	if len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: invalid Ed25519 %s public key length %d", nex.ErrCausalSoDViolation, label, len(pub))
	}
	return withGraphErrLocked(m, func() error {
		id := m.resolveOrTrimLocked(ref)
		if id == "" {
			return fmt.Errorf("%w: %s ID is required", nex.ErrCausalSoDViolation, label)
		}
		mp := mpSelect()
		if *mp == nil {
			*mp = make(map[string]ed25519.PublicKey)
		}
		(*mp)[id] = slices.Clone(pub)
		m.graph.SetPolicy(m.policy)
		return nil
	})
}

func (m *V3CausalSoDManager) AddTrustedAuthorizer(actorRef string, pub ed25519.PublicKey) error {
	return m.addTrustedKey(false, actorRef, pub)
}

func (m *V3CausalSoDManager) AddTrustedAccordVoter(voterRef string, pub ed25519.PublicKey) error {
	return m.addTrustedKey(true, voterRef, pub)
}

func (m *V3CausalSoDManager) RegisterActor(actor nex.ActorIdentity) error {
	return withGraphErrLocked(m, func() error { return m.registerActorLocked(actor, nex.Public{}, "") })
}

func (m *V3CausalSoDManager) EnsureActor(actor nex.ActorIdentity) error {
	return withGraphErrLocked(m, func() error {
		if prev, exists := m.actors[actor.ID]; exists {
			return verifyActorImmutability(prev, actor)
		}
		return m.registerActorLocked(actor, nex.Public{}, "")
	})
}

func (m *V3CausalSoDManager) RegisterActorWithPublic(name string, pub nex.Public, modelFamily, convID, forkSourceConvID, forkRootConvID string, isCoordinator bool) (nex.ActorIdentity, error) {
	if err := pub.Validate(); err != nil {
		return nex.ActorIdentity{}, fmt.Errorf("%w: %v", nex.ErrCausalSoDViolation, err)
	}
	actor := nex.ActorIdentity{
		ID: pub.ID(), PubKey: slices.Clone(pub.Signing), ModelFamily: strings.ToLower(strings.TrimSpace(modelFamily)),
		ConvID: strings.TrimSpace(convID), ForkSourceConvID: strings.TrimSpace(forkSourceConvID), ForkRootConvID: strings.TrimSpace(forkRootConvID),
		IsCoordinator: isCoordinator,
	}
	return withGraphLocked(m, func() (nex.ActorIdentity, error) {
		if prev, exists := m.actors[actor.ID]; exists {
			if err := verifyActorImmutability(prev, actor); err != nil {
				return nex.ActorIdentity{}, err
			}
			if name != "" {
				m.indexMemberNameLocked(name, actor.ID)
			}
			if _, ok := m.pubs[actor.ID]; !ok {
				m.pubs[actor.ID] = CloneV3Public(pub)
			}
			return CloneV3Actor(prev), nil
		}
		if err := m.registerActorLocked(actor, pub, name); err != nil {
			return nex.ActorIdentity{}, err
		}
		return CloneV3Actor(actor), nil
	})
}

func ResolveMemberModelFamily(mem *MemberRecord) string {
	fam := strings.ToLower(strings.TrimSpace(mem.ModelFamily))
	if fam == "" && (mem.ModelLabel != "" || mem.ModelEnum != "" || mem.ModelRequested != "") {
		fam = inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
	}
	return fam
}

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
	return m.RegisterActorWithPublic(mem.Name, pub, ResolveMemberModelFamily(mem), mem.ConversationID, mem.ForkSourceConvID, mem.ForkRootConvID, isCoordinator)
}

// HasMemberFamilyDrift reports whether any live member already registered in the
// manager has a different current ModelFamily in snap (for example after an
// automatic quota cascade or 3P restore). Callers should rebuild the cached
// V3CausalSoDManager so subsequent signed actions are validated against the
// member's true current ModelFamily instead of a stale registration.
func (m *V3CausalSoDManager) HasMemberFamilyDrift(snap *SwarmSnapshot) bool {
	if m == nil || snap == nil {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, mem := range snap.Members {
		if mem == nil || mem.State == model.MemberStateKilled {
			continue
		}
		curFam := ResolveMemberModelFamily(mem)
		if curFam == "" {
			continue
		}
		actorID := strings.TrimSpace(mem.PublicID)
		if actorID == "" {
			actorID = m.nameToID[mem.Name]
		}
		if actorID == "" {
			continue
		}
		prev, exists := m.actors[actorID]
		if !exists {
			continue
		}
		if prevFam := strings.ToLower(strings.TrimSpace(prev.ModelFamily)); prevFam != "" && prevFam != curFam {
			return true
		}
	}
	return false
}

func (m *V3CausalSoDManager) SyncFromSwarm(snap *SwarmSnapshot, vault, poolVault *KeyVault) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	if snap == nil {
		return errors.New("nil swarm snapshot")
	}
	isRoot := snap.Lineage == nil || strings.TrimSpace(snap.Lineage.ParentSwarmID) == ""
	for _, name := range slices.Sorted(maps.Keys(snap.Members)) {
		mem := snap.Members[name]
		if mem == nil {
			continue
		}
		mv := vault
		if mem.Inherited && poolVault != nil {
			mv = poolVault
		}
		isCoord := isRoot && mem.Role == RoleCoordinator
		if mv != nil {
			pub, ok, err := mv.PublicKey(mem.Name)
			if err != nil {
				return fmt.Errorf("load public key for @%s: %w", mem.Name, err)
			}
			if ok {
				if _, err := m.RegisterMember(mem, pub, isCoord); err != nil {
					return err
				}
				continue
			}
		}
		pid := strings.TrimSpace(mem.PublicID)
		if pid == "" {
			continue
		}
		if err := m.EnsureActor(nex.ActorIdentity{
			ID:               pid,
			ModelFamily:      ResolveMemberModelFamily(mem),
			ConvID:           strings.TrimSpace(mem.ConversationID),
			ForkSourceConvID: strings.TrimSpace(mem.ForkSourceConvID),
			ForkRootConvID:   strings.TrimSpace(mem.ForkRootConvID),
			IsCoordinator:    isCoord,
		}); err != nil {
			return err
		}
		m.mu.Lock()
		m.indexMemberNameLocked(mem.Name, pid)
		m.mu.Unlock()
	}
	if vault != nil {
		dPub, ok, err := vault.PublicKey(SubleaseDeciderVaultKey)
		if err != nil {
			return fmt.Errorf("load public key for @%s: %w", SubleaseDeciderVaultKey, err)
		}
		if ok && len(dPub.Signing) > 0 && dPub.Validate() == nil {
			dID := dPub.ID()
			m.mu.RLock()
			prev, exists := m.actors[dID]
			m.mu.RUnlock()
			isCoordCollision := exists && prev.IsCoordinator
			if !isCoordCollision && isRoot {
				if cMem := snap.Members[RoleCoordinator]; cMem != nil && strings.TrimSpace(cMem.PublicID) == dID {
					isCoordCollision = true
				}
			}
			if !isCoordCollision {
				if _, err := m.RegisterActorWithPublic(SubleaseDeciderVaultKey, dPub, "", "", "", "", false); err != nil {
					return err
				}
			}
		}
	}
	for _, edge := range CollectSubLeaseDelegatorEdges(snap, "") {
		m.mu.RLock()
		_, hasChild := m.actors[edge.ChildActorID]
		_, hasDelegator := m.actors[edge.DelegatorActorID]
		m.mu.RUnlock()
		if hasChild && hasDelegator {
			if err := m.AddSubLeaseEdge(edge.ChildActorID, edge.DelegatorActorID, edge.StageID); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *V3CausalSoDManager) ResolveActorID(actorRef string) string {
	if m == nil {
		return ""
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.resolveActorIDLocked(actorRef)
}

func (m *V3CausalSoDManager) resolveOrTrim(ref string) string {
	if id := m.ResolveActorID(ref); id != "" {
		return id
	}
	return strings.TrimSpace(ref)
}

func (m *V3CausalSoDManager) resolveOrTrimLocked(ref string) string {
	if id := m.resolveActorIDLocked(ref); id != "" {
		return id
	}
	return strings.TrimSpace(ref)
}

func (m *V3CausalSoDManager) PublicForActor(actorRef string) (nex.Public, bool) {
	if m == nil {
		return nex.Public{}, false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	pub, ok := m.pubs[m.resolveActorIDLocked(actorRef)]
	if !ok {
		return nex.Public{}, false
	}
	return CloneV3Public(pub), true
}

func (m *V3CausalSoDManager) Participants() []nex.Public {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]nex.Public, 0, len(m.pubs))
	for _, pub := range m.pubs {
		out = append(out, CloneV3Public(pub))
	}
	slices.SortFunc(out, func(a, b nex.Public) int { return strings.Compare(a.ID(), b.ID()) })
	return out
}

func (m *V3CausalSoDManager) ParticipantMap() map[string]nex.Public {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]nex.Public, len(m.pubs))
	for id, pub := range m.pubs {
		out[id] = CloneV3Public(pub)
	}
	return out
}

func (m *V3CausalSoDManager) AddSubLeaseEdge(childRef, delegatorRef, stageID string) error {
	return withGraphErrLocked(m, func() error {
		childID, delegatorID, sid := m.resolveOrTrimLocked(childRef), m.resolveOrTrimLocked(delegatorRef), strings.TrimSpace(stageID)
		key := childID + "|" + delegatorID + "|" + sid
		if m.edgesSeen[key] {
			return nil
		}
		if err := m.graph.AddSubLeaseEdge(nex.SubLeaseEdge{ChildActorID: childID, DelegatorActorID: delegatorID, StageID: sid}); err != nil {
			return err
		}
		m.edgesSeen[key] = true
		return nil
	})
}

func (m *V3CausalSoDManager) AddSubLeaseChain(leafChildRef string, delegatorRefs []string, stageID string) error {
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

func withGraph[T any](m *V3CausalSoDManager, fn func() (T, error)) (T, error) {
	var zero T
	if m == nil || m.graph == nil {
		return zero, nex.ErrCausalSoDViolation
	}
	return fn()
}

func withGraphErr(m *V3CausalSoDManager, fn func() error) error {
	_, err := withGraph(m, func() (struct{}, error) { return struct{}{}, fn() })
	return err
}

func (m *V3CausalSoDManager) AddStage(stage nex.StageArtifactEvent) error {
	return m.addStage(stage, false)
}

func (m *V3CausalSoDManager) EnsureStage(stage nex.StageArtifactEvent) error {
	return m.addStage(stage, true)
}

func (m *V3CausalSoDManager) addStage(stage nex.StageArtifactEvent, skipExisting bool) error {
	return withGraphErr(m, func() error {
		m.mu.Lock()
		defer m.mu.Unlock()
		if skipExisting && m.stages[stage.StageID] {
			return nil
		}
		resolved := m.resolveStageRefsLocked(stage)
		if err := m.graph.AddStage(resolved); err != nil {
			return err
		}
		m.stages[resolved.StageID] = true
		return nil
	})
}

func (m *V3CausalSoDManager) EnsureSpecStages(spec nex.ProtocolSpecV3) error {
	bundle, err := m.ExportProofBundle()
	if err != nil {
		return err
	}
	existing := make(map[string]nex.StageArtifactEvent, len(bundle.Stages))
	for _, st := range bundle.Stages {
		existing[st.StageID] = st
	}
	specByID := make(map[string]nex.StageSpec, len(spec.Stages))
	parentsByID, adj, inDeg := make(map[string][]string, len(spec.Stages)), make(map[string][]string, len(spec.Stages)), make(map[string]int, len(spec.Stages))
	for _, st := range spec.Stages {
		specByID[st.ID] = st
	}
	for _, tr := range spec.Transitions {
		if _, okFrom := specByID[tr.From]; okFrom {
			if _, okTo := specByID[tr.To]; okTo && !slices.Contains(parentsByID[tr.To], tr.From) {
				parentsByID[tr.To] = append(parentsByID[tr.To], tr.From)
				adj[tr.From] = append(adj[tr.From], tr.To)
				inDeg[tr.To]++
			}
		}
	}
	var ready, order []string
	for _, st := range spec.Stages {
		if inDeg[st.ID] == 0 {
			ready = append(ready, st.ID)
		}
	}
	for len(ready) > 0 {
		cur := ready[0]
		ready, order = ready[1:], append(order, cur)
		for _, nxt := range adj[cur] {
			if inDeg[nxt]--; inDeg[nxt] == 0 {
				ready = append(ready, nxt)
			}
		}
	}
	for _, st := range spec.Stages {
		if !slices.Contains(order, st.ID) {
			order = append(order, st.ID)
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, sid := range order {
		if st, ok := existing[sid]; ok || m.stages[sid] {
			if ok {
				m.stages[st.StageID] = true
			}
			continue
		}
		stSpec, parents, gen, hasParentDissent := specByID[sid], slices.Clone(parentsByID[sid]), 1, false
		slices.Sort(parents)
		for _, pid := range parents {
			if pst, ok := existing[pid]; ok {
				gen = max(gen, pst.Generation)
				hasParentDissent = hasParentDissent || len(pst.BlockingDissenters) > 0
			}
		}
		if hasParentDissent {
			gen++
		}
		ev := nex.StageArtifactEvent{StageID: stSpec.ID, Generation: gen, ParentStageIDs: parents, TaintPropagating: len(stSpec.AllowedWorkers) == 0 && len(parents) > 0}
		if err := m.graph.AddStage(ev); err != nil {
			return err
		}
		m.stages[sid], existing[sid] = true, ev
	}
	return nil
}

func (m *V3CausalSoDManager) AdmitWorker(stageID, actorRef string) error {
	return m.admitRole(stageID, actorRef, nex.StageRoleWorker)
}

func (m *V3CausalSoDManager) AdmitDelegator(stageID, actorRef string) error {
	return m.admitRole(stageID, actorRef, nex.StageRoleDelegator)
}

func (m *V3CausalSoDManager) AdmitReviewer(stageID, actorRef string) error {
	return m.admitRole(stageID, actorRef, nex.StageRoleReviewer)
}

func (m *V3CausalSoDManager) AdmitDecider(stageID, actorRef string) error {
	return m.admitRole(stageID, actorRef, nex.StageRoleDecider)
}

func (m *V3CausalSoDManager) RecordBlockingDissent(stageID, actorRef string) error {
	return m.admitRole(stageID, actorRef, nex.StageRoleBlockingDissenter)
}

func (m *V3CausalSoDManager) RecordReviewOutcome(stageID, reviewerRef string, approve bool, severity nex.ReviewSeverity, policy nex.GradedReviewPolicy) error {
	return withGraphErr(m, func() error {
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
	})
}

func (m *V3CausalSoDManager) withValidator(fn func(*nex.CausalSoDValidator) error) error {
	if m == nil || m.validator == nil {
		return nex.ErrCausalSoDViolation
	}
	return fn(m.validator)
}

func (m *V3CausalSoDManager) AdmitStageReport(spec nex.ProtocolSpecV3, rep nex.StageReport) error {
	return m.withValidator(func(v *nex.CausalSoDValidator) error { return v.AdmitStageReport(spec, rep) })
}

func (m *V3CausalSoDManager) AdmitGradedReview(spec nex.ProtocolSpecV3, rev nex.GradedReview) error {
	return m.withValidator(func(v *nex.CausalSoDValidator) error { return v.AdmitGradedReview(spec, rev) })
}

func (m *V3CausalSoDManager) AdmitStageTransition(spec nex.ProtocolSpecV3, tr nex.StageTransitionRecord) error {
	return m.withValidator(func(v *nex.CausalSoDValidator) error { return v.AdmitStageTransition(spec, tr) })
}

func (m *V3CausalSoDManager) AuthorizeRemediation(fromStageID string, target *nex.StageArtifactEvent, auth nex.RemediationAuthorization) error {
	return withGraphErr(m, func() error {
		if target == nil {
			return fmt.Errorf("%w: nil remediation target stage", nex.ErrDissentSeizeViolation)
		}
		m.mu.Lock()
		resolvedTarget := m.resolveStageRefsLocked(*target)
		resolvedAuth := auth
		resolvedAuth.AuthorizedWorkerID = m.resolveOrTrimLocked(resolvedAuth.AuthorizedWorkerID)
		resolvedAuth.AuthorizerID = m.resolveOrTrimLocked(resolvedAuth.AuthorizerID)
		m.mu.Unlock()
		if err := m.graph.AuthorizeRemediationTransition(fromStageID, &resolvedTarget, resolvedAuth); err != nil {
			return err
		}
		m.mu.Lock()
		m.stages[resolvedTarget.StageID] = true
		m.mu.Unlock()
		*target = resolvedTarget
		return nil
	})
}

func (m *V3CausalSoDManager) applyRemediationAuth(
	fromStageID string, target *nex.StageArtifactEvent, authorizerRef, workerRef string,
	build func(targetStageID, authorizerID, workerID string) (nex.RemediationAuthorization, error),
) (nex.RemediationAuthorization, error) {
	return withGraph(m, func() (nex.RemediationAuthorization, error) {
		if target == nil {
			return nex.RemediationAuthorization{}, fmt.Errorf("%w: nil target stage", nex.ErrDissentSeizeViolation)
		}
		auth, err := build(target.StageID, m.resolveOrTrim(authorizerRef), m.resolveOrTrim(workerRef))
		if err != nil {
			return nex.RemediationAuthorization{}, err
		}
		if err := m.AuthorizeRemediation(fromStageID, target, auth); err != nil {
			return nex.RemediationAuthorization{}, err
		}
		return auth, nil
	})
}

func (m *V3CausalSoDManager) AuthorizeCoordinatorRemediation(fromStageID string, target *nex.StageArtifactEvent, authorizerPriv ed25519.PrivateKey, authorizerRef, authorizedWorkerRef string) (nex.RemediationAuthorization, error) {
	return m.applyRemediationAuth(fromStageID, target, authorizerRef, authorizedWorkerRef, func(targetStageID, authorizerID, workerID string) (nex.RemediationAuthorization, error) {
		auth := nex.RemediationAuthorization{
			TargetStageID: targetStageID, FromStageID: fromStageID,
			AuthorizedWorkerID: workerID, Kind: "coordinator", AuthorizerID: authorizerID,
		}
		return auth, nex.SignRemediationAuthorization(authorizerPriv, &auth)
	})
}

func (m *V3CausalSoDManager) AuthorizeAccordRemediation(fromStageID string, target *nex.StageArtifactEvent, authorizerPriv ed25519.PrivateKey, authorizerRef, authorizedWorkerRef string, proof nex.AccordRemediationProof) (nex.RemediationAuthorization, error) {
	return m.applyRemediationAuth(fromStageID, target, authorizerRef, authorizedWorkerRef, func(targetStageID, authorizerID, workerID string) (nex.RemediationAuthorization, error) {
		authPtr, err := nex.NewAccordRemediationAuthorization(targetStageID, fromStageID, workerID, authorizerID, authorizerPriv, proof)
		if err != nil {
			return nex.RemediationAuthorization{}, err
		}
		return *authPtr, nil
	})
}

func (m *V3CausalSoDManager) CausalWriters(stageID string) ([]string, error) {
	return withGraph(m, func() ([]string, error) { return m.graph.CausalWriters(stageID) })
}

func (m *V3CausalSoDManager) AreForkTainted(actorARef, actorBRef string) bool {
	return m != nil && m.graph != nil && m.graph.AreForkTainted(m.resolveOrTrim(actorARef), m.resolveOrTrim(actorBRef))
}

func (m *V3CausalSoDManager) ForkTaintClosure(actorRef string) ([]string, error) {
	bundle, err := m.ExportProofBundle()
	if err != nil {
		return nil, err
	}
	id := m.resolveOrTrim(actorRef)
	if !slices.ContainsFunc(bundle.Actors, func(a nex.ActorIdentity) bool { return a.ID == id }) {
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

func (m *V3CausalSoDManager) Validate() error {
	return withGraphErr(m, func() error { return m.graph.Validate() })
}

func (m *V3CausalSoDManager) ExportProofBundle() (nex.CausalSoDProofBundle, error) {
	return withGraph(m, func() (nex.CausalSoDProofBundle, error) { return m.graph.ExportProofBundle() })
}

func (m *V3CausalSoDManager) VerifyProofBundle() error {
	bundle, err := m.ExportProofBundle()
	if err != nil {
		return err
	}
	return nex.VerifyCausalSoDProof(bundle)
}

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

func (m *V3CausalSoDManager) VerifyTranscriptAndProof(spec nex.ProtocolSpecV3, exec nex.ProtocolV3Transcript) error {
	return m.withValidator(func(v *nex.CausalSoDValidator) error {
		specCopy := spec
		if specCopy.SoDValidator == nil {
			specCopy.SoDValidator = v
		} else if cv, ok := specCopy.SoDValidator.(*nex.CausalSoDValidator); !ok || cv.Graph() != m.graph {
			return fmt.Errorf("%w: spec.SoDValidator does not match V3CausalSoDManager validator", nex.ErrProtocolV3SoD)
		}
		return v.VerifyTranscriptAndProof(specCopy, exec)
	})
}

func (m *V3CausalSoDManager) admitRole(stageID, actorRef, role string) error {
	if m == nil || m.graph == nil {
		return nex.ErrCausalSoDViolation
	}
	return m.graph.AdmitStageAction(stageID, m.resolveOrTrim(actorRef), role)
}

func (m *V3CausalSoDManager) registerActorLocked(actor nex.ActorIdentity, pub nex.Public, memberName string) error {
	if err := m.graph.RegisterActor(actor); err != nil {
		return err
	}
	cp := CloneV3Actor(actor)
	m.actors[cp.ID] = cp
	if len(pub.Signing) == ed25519.PublicKeySize {
		m.pubs[cp.ID] = CloneV3Public(pub)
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
	if id, ok := m.nameToID[normalizeMemberName(trimmed)]; ok {
		return id
	}
	if ids := m.convToIDs[trimmed]; len(ids) == 1 {
		return ids[0]
	}
	return ""
}

func (m *V3CausalSoDManager) resolveActorRefsLocked(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	for i, ref := range in {
		if id := m.resolveActorIDLocked(ref); id != "" {
			out[i] = id
		} else {
			out[i] = ref
		}
	}
	return out
}

func (m *V3CausalSoDManager) resolveStageRefsLocked(st nex.StageArtifactEvent) nex.StageArtifactEvent {
	out := st
	if id := m.resolveActorIDLocked(out.WorkerID); out.WorkerID != "" && id != "" {
		out.WorkerID = id
	}
	out.DelegatorChain = m.resolveActorRefsLocked(st.DelegatorChain)
	out.Reviewers = m.resolveActorRefsLocked(st.Reviewers)
	out.Deciders = m.resolveActorRefsLocked(st.Deciders)
	out.BlockingDissenters = m.resolveActorRefsLocked(st.BlockingDissenters)
	out.ParentStageIDs = slices.Clone(st.ParentStageIDs)
	return out
}

func verifyActorImmutability(prev, next nex.ActorIdentity) error {
	if len(prev.PubKey) > 0 && len(next.PubKey) > 0 && !bytes.Equal(prev.PubKey, next.PubKey) {
		return fmt.Errorf("%w: actor %q Ed25519 public key mismatch", nex.ErrCausalSoDViolation, prev.ID)
	}
	for _, chk := range []struct {
		field, a, b string
		sentinel    error
	}{
		{"ConvID", prev.ConvID, next.ConvID, nex.ErrCausalSoDViolation},
		{"ForkSourceConvID", prev.ForkSourceConvID, next.ForkSourceConvID, nex.ErrForkTaintViolation},
		{"ForkRootConvID", prev.ForkRootConvID, next.ForkRootConvID, nex.ErrForkTaintViolation},
	} {
		if chk.a != "" && chk.b != "" && chk.a != chk.b {
			return fmt.Errorf("%w: actor %q %s immutable (%q != %q)", chk.sentinel, prev.ID, chk.field, chk.a, chk.b)
		}
	}
	return nil
}

func CloneV3Actor(a nex.ActorIdentity) nex.ActorIdentity {
	a.PubKey = slices.Clone(a.PubKey)
	return a
}

func CloneV3Public(p nex.Public) nex.Public {
	return nex.Public{Signing: slices.Clone(p.Signing), Encryption: slices.Clone(p.Encryption)}
}

func CloneKeyMap(src map[string]ed25519.PublicKey) map[string]ed25519.PublicKey {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]ed25519.PublicKey, len(src))
	for k, v := range src {
		out[k] = slices.Clone(v)
	}
	return out
}

func CloneV3CausalPolicy(p nex.CausalSoDPolicy) nex.CausalSoDPolicy {
	p.TrustedAuthorizers = CloneKeyMap(p.TrustedAuthorizers)
	p.TrustedAccordVoters = CloneKeyMap(p.TrustedAccordVoters)
	return p
}

// HasStage reports a registered causal stage without exposing the graph index.
func (m *V3CausalSoDManager) HasStage(stageID string) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.stages[stageID]
}
