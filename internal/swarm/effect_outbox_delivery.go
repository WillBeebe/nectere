package swarm

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/accordaction"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
)

// --- Manager Registry & Lifecycle Methods ---

func (m *Manager) RegisterEffectDestination(dest adapter.EffectDestination) error {
	if m == nil || m.effects == nil {
		return errors.New("swarm manager unavailable")
	}
	if dest == nil {
		return errors.New("effect destination is nil")
	}
	ns := normalizeEffectNamespace(dest.Namespace())
	if ns == "" {
		return errors.New("effect destination namespace is required")
	}
	m.effects.mu.Lock()
	m.effects.dests[ns] = dest
	m.effects.mu.Unlock()
	return nil
}

func (m *Manager) UnregisterEffectDestination(namespace string) {
	if ns := normalizeEffectNamespace(namespace); ns != "" {
		m.withEffectsState(func(s *effectManagerState) { delete(s.dests, ns) })
	}
}

func (m *Manager) RegisteredEffectNamespaces() []string {
	var keys []string
	m.withEffectsState(func(s *effectManagerState) {
		seen := make(map[string]struct{}, len(s.dests)+len(s.custodianPeers))
		for k := range s.dests {
			seen[k] = struct{}{}
		}
		for k := range s.custodianPeers {
			seen[k] = struct{}{}
		}
		keys = slices.Sorted(maps.Keys(seen))
	})
	return keys
}

func (m *Manager) lookupEffectDestination(namespace string) (adapter.EffectDestination, bool) {
	ns := normalizeEffectNamespace(namespace)
	if m == nil || m.effects == nil || ns == "" {
		return nil, false
	}
	m.effects.mu.Lock()
	dest, ok := m.effects.dests[ns]
	m.effects.mu.Unlock()
	return dest, ok
}

func (m *Manager) withEffectsState(fn func(*effectManagerState)) {
	if m != nil && m.effects != nil {
		m.effects.mu.Lock()
		fn(m.effects)
		m.effects.mu.Unlock()
	}
}

func (m *Manager) SetEffectEpochSealer(sealer adapter.EpochSealer) {
	m.withEffectsState(func(s *effectManagerState) { s.extraSealer = sealer })
}
func (m *Manager) SetAccordActuationHandler(fn AccordActuationHandler) {
	m.withEffectsState(func(s *effectManagerState) { s.accordActHandler = fn })
}
func (m *Manager) SetComlinkEffectHandler(h ComlinkEffectHandler) {
	m.withEffectsState(func(s *effectManagerState) { s.comlinkHandler = h })
}

func (m *Manager) SetExternalCustodian(c ExternalCustodian) {
	m.withEffectsState(func(s *effectManagerState) { s.custodian = c })
}

func (m *Manager) externalCustodian() ExternalCustodian {
	if m == nil || m.effects == nil {
		return nil
	}
	m.effects.mu.Lock()
	c := m.effects.custodian
	m.effects.mu.Unlock()
	return c
}

func (m *Manager) SetExternalCustodianPeer(namespace string, peer ExternalCustodianPeer) error {
	if m == nil || m.effects == nil {
		return errors.New("swarm manager unavailable")
	}
	ns, stored, err := lifecycle.ValidateExternalCustodianPeer(namespace, lifecycle.ExternalCustodianPeer(peer))
	if err != nil {
		return err
	}
	m.effects.mu.Lock()
	if m.effects.custodianPeers == nil {
		m.effects.custodianPeers = make(map[string]ExternalCustodianPeer)
	}
	m.effects.custodianPeers[ns] = ExternalCustodianPeer(stored)
	m.effects.mu.Unlock()
	return nil
}

func (m *Manager) ClearExternalCustodianPeer(namespace string) {
	if ns := normalizeEffectNamespace(namespace); ns != "" {
		m.withEffectsState(func(s *effectManagerState) { delete(s.custodianPeers, ns) })
	}
}

func (m *Manager) GetExternalCustodianPeer(namespace string) (ExternalCustodianPeer, bool) {
	ns := normalizeEffectNamespace(namespace)
	if m == nil || m.effects == nil || ns == "" {
		return ExternalCustodianPeer{}, false
	}
	m.effects.mu.Lock()
	peer, ok := m.effects.custodianPeers[ns]
	m.effects.mu.Unlock()
	return peer, ok
}

func (m *Manager) SwarmEffectOutbox(swarmID string) (*SwarmEffectOutbox, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	if swarmID = strings.TrimSpace(swarmID); swarmID == "" {
		return nil, errors.New("swarm_id is required")
	}
	m.effects.mu.Lock()
	existing, ownerID := m.effects.outboxes[swarmID], m.effects.ownerID
	m.effects.mu.Unlock()
	if existing != nil {
		return existing, nil
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	eo, err := openSwarmEffectOutbox(context.Background(), m, ls.swarmID, ls.dir, ownerID)
	if err != nil {
		return nil, err
	}
	m.effects.mu.Lock()
	if existing = m.effects.outboxes[ls.swarmID]; existing != nil {
		m.effects.mu.Unlock()
		return existing, nil
	}
	m.effects.outboxes[ls.swarmID] = eo
	m.effects.mu.Unlock()
	return eo, nil
}

func (m *Manager) closeEffectOutbox(swarmID string) {
	if m == nil || m.effects == nil || strings.TrimSpace(swarmID) == "" {
		return
	}
	m.effects.mu.Lock()
	eo := m.effects.outboxes[swarmID]
	delete(m.effects.outboxes, swarmID)
	m.effects.mu.Unlock()
	if eo != nil {
		_ = eo.Close(context.Background())
	}
}

func (m *Manager) closeEffectOutboxes() {
	var list []*SwarmEffectOutbox
	m.withEffectsState(func(s *effectManagerState) {
		list = slices.Collect(maps.Values(s.outboxes))
		clear(s.outboxes)
	})
	for _, eo := range list {
		if eo != nil {
			_ = eo.Close(context.Background())
		}
	}
}

func (m *Manager) reconcilePendingEffectsOnStartup() {
	if m == nil || m.effects == nil {
		return
	}
	m.mu.RLock()
	var targets []*liveSwarm
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			targets = append(targets, ls)
		}
	}
	m.mu.RUnlock()
	for _, ls := range targets {
		hasVault := slices.ContainsFunc([]string{"effects_manifest.enc", "effects", "coordinator", "outbox"}, func(rel string) bool {
			_, err := os.Stat(filepath.Join(ls.dir, rel))
			return err == nil
		})
		if hasVault {
			_, _ = m.reconcilePendingEffectsInternal(context.Background(), ls.swarmID, nil, "", true)
		}
	}
}

// --- Caller Capability Authorization & Core Effect Lifecycle ---

func (m *Manager) AuthorizeExternalEffectCaller(swarmID, callerConvID, action, namespace string) (string, error) {
	if m == nil {
		return "", errors.New("swarm manager unavailable")
	}
	if callerConvID = strings.TrimSpace(callerConvID); callerConvID == "" {
		return "", fmt.Errorf("%w: caller_conv_id is required", ErrExternalEffectUnauthorized)
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return "", err
	}
	ns := normalizeEffectNamespace(namespace)
	ls.mu.RLock()
	var member *MemberRecord
	coord := ls.aggregate.Hydrated() && (ls.aggregate.CoordinatorConvID() == callerConvID || (ls.aggregate.Lineage() != nil && slices.Contains(ls.aggregate.Lineage().LineageConvIDs, callerConvID)))
	if !coord && ls.aggregate.Hydrated() {
		for _, mem := range ls.aggregate.Members() {
			if mem != nil && mem.ConversationID == callerConvID {
				member = cloneMember(mem)
				break
			}
		}
	}
	ls.mu.RUnlock()
	if coord {
		return RoleCoordinator, nil
	}
	if member == nil {
		return "", fmt.Errorf("%w: caller %q is not enrolled in swarm %q", ErrExternalEffectUnauthorized, callerConvID, swarmID)
	}
	if member.State == MemberStateKilled {
		return "", fmt.Errorf("%w: member @%s is killed", ErrExternalEffectUnauthorized, member.Name)
	}
	if member.Role == RoleVerifier {
		return "", fmt.Errorf("%w: read-only verifier @%s is forbidden from calling nex_external_effect", ErrExternalEffectUnauthorized, member.Name)
	}
	if MemberCanInvokeExternalEffect(member, ns) {
		return member.Name, nil
	}
	if ns != "" {
		return "", fmt.Errorf("%w: member @%s (role=%s) lacks external_effect capability for namespace %q", ErrExternalEffectUnauthorized, member.Name, member.Role, ns)
	}
	return "", fmt.Errorf("%w: member @%s (role=%s) lacks external_effect capability", ErrExternalEffectUnauthorized, member.Name, member.Role)
}

func validateEnqueueAccordRef(ls *liveSwarm, req EnqueueExternalEffectRequest) (gateID, accordID, head, winOpt, winCommit string, err error) {
	gateID, accordID, head = sanitizeName(req.AccordGateID), strings.TrimSpace(req.AccordID), strings.TrimSpace(req.AccordHead)
	winOpt, winCommit = strings.TrimSpace(req.WinningOptionID), strings.TrimSpace(req.WinningCommitment)
	ns := normalizeEffectNamespace(cmp.Or(req.Namespace, req.EffectType))
	if gateID == "" && accordID == "" {
		if ns == EffectNamespaceAccordActuation || head != "" || winOpt != "" || winCommit != "" {
			err = errors.New("missing Accord identity")
		}
		return
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.aggregate.Hydrated() {
		err = errors.New("Accord state unavailable")
		return
	}
	arec := ls.aggregate.Accords().Record(gateID)
	if gateID == "" && accordID != "" {
		for _, cand := range ls.aggregate.Accords().Snapshot() {
			if cand != nil && cand.AccordID == accordID {
				arec, gateID = cand, cand.GateID
				break
			}
		}
	}
	if arec == nil || arec.Phase != nex.AccordPhaseDecided || arec.Outcome == nil || arec.Outcome.WinningBinding == nil {
		err = errors.New("verified decided Accord with a winning binding required")
		return
	}
	bind := func(got, want, field string, mismatch bool) (string, error) {
		if got == "" {
			return want, nil
		}
		if mismatch && want != "" && got != want {
			return "", fmt.Errorf("%s mismatch for gate %q: got %s want %s", field, gateID, got, want)
		}
		return got, nil
	}
	if accordID == "" {
		accordID = arec.AccordID
	} else if arec.AccordID != "" && accordID != arec.AccordID {
		return "", "", "", "", "", fmt.Errorf("accord_id %q does not match gate %q (%s)", accordID, gateID, arec.AccordID)
	}
	if head, err = bind(head, arec.Head, "accord_head", arec.Phase != nex.AccordPhaseOpen); err != nil {
		return "", "", "", "", "", err
	}
	if arec.Outcome != nil {
		if winOpt, err = bind(winOpt, arec.Outcome.WinningOptionID, "winning_option_id", true); err != nil {
			return "", "", "", "", "", err
		}
		if arec.Outcome.WinningBinding != nil {
			if winCommit, err = bind(winCommit, cmp.Or(arec.Outcome.WinningCommitment, arec.Outcome.WinningBinding.Commitment()), "winning_commitment", true); err != nil {
				return "", "", "", "", "", err
			}
		}
	}
	wb := arec.Outcome.WinningBinding
	if ns == EffectNamespaceAccordActuation {
		var data struct {
			GateID     string             `json:"gate_id"`
			AccordID   string             `json:"accord_id"`
			Head       string             `json:"head"`
			Option     string             `json:"winning_option_id"`
			Commitment string             `json:"winning_commitment"`
			Binding    *nex.OptionBinding `json:"binding"`
			Extra      json.RawMessage    `json:"extra"`
		}
		expectedID := AccordActuationEffectID(arec.AccordID, arec.Head, wb.Commitment())
		if json.Unmarshal(req.Payload, &data) != nil || data.Binding == nil ||
			nex.Hash(*data.Binding) != nex.Hash(*wb) || data.AccordID != arec.AccordID ||
			data.Head != arec.Head || data.Commitment != wb.Commitment() || data.Option != arec.Outcome.WinningOptionID ||
			(data.GateID != "" && data.GateID != gateID) || len(data.Extra) > 0 ||
			req.Target != "" || req.Action != "actuate_accord_binding" || req.EffectID != expectedID {
			err = errors.New("actuation payload differs from the signed winning binding")
			return
		}
	} else if err = accordaction.Verify(wb, ls.swarmID, ns, req.Action, req.Target, req.Payload); err != nil {
		return
	}

	return
}

// Historical intents are checked again immediately before any dispatch or replay.
func (m *Manager) verifyDurableAccordEffect(swarmID string, rec ExternalEffectRecord) error {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return err
	}
	_, _, _, _, _, err = validateEnqueueAccordRef(ls, EnqueueExternalEffectRequest{
		Namespace: rec.Namespace, Action: rec.Action, Target: rec.Target, Payload: rec.Payload,
		EffectID: rec.EffectID, AccordGateID: rec.AccordGateID, AccordID: rec.AccordID,
		AccordHead: rec.AccordHead, WinningCommitment: rec.WinningCommitment, WinningOptionID: rec.WinningOptionID,
	})
	return err
}

func (m *Manager) loadEffectForAction(swarmID, callerConvID, action, rawEffectID, nsOverride string, rejectQuarantined bool) (*SwarmEffectOutbox, ExternalEffectRecord, string, error) {
	if m == nil || m.effects == nil {
		return nil, ExternalEffectRecord{}, "", errors.New("swarm manager unavailable")
	}
	effectID := strings.TrimSpace(rawEffectID)
	if err := validateEffectID(effectID); err != nil {
		return nil, ExternalEffectRecord{}, "", fmt.Errorf("invalid effect_id %q: %w", rawEffectID, err)
	}
	reqNS := normalizeEffectNamespace(nsOverride)
	hasCaller := strings.TrimSpace(callerConvID) != ""
	if hasCaller {
		// Authorize caller BEFORE reading the manifest to prevent effectID existence oracles.
		if _, err := m.AuthorizeExternalEffectCaller(swarmID, callerConvID, action, reqNS); err != nil {
			return nil, ExternalEffectRecord{}, "", err
		}
	}
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return nil, ExternalEffectRecord{}, "", err
	}
	rec := eo.manifestRecord(effectID)
	ns, err := lifecycle.ValidateLoadedEffectForAction(rec, swarmID, effectID, reqNS, false)
	if err != nil {
		return nil, ExternalEffectRecord{}, "", err
	}
	if hasCaller && rec.Namespace != "" && rec.Namespace != reqNS {
		if _, err := m.AuthorizeExternalEffectCaller(swarmID, callerConvID, action, rec.Namespace); err != nil {
			return nil, ExternalEffectRecord{}, "", err
		}
	}
	if rejectQuarantined {
		if _, err := lifecycle.ValidateLoadedEffectForAction(rec, swarmID, effectID, reqNS, true); err != nil {
			return nil, ExternalEffectRecord{}, "", err
		}
	}
	return eo, rec, ns, nil
}

func (m *Manager) EnqueueExternalEffect(ctx context.Context, req EnqueueExternalEffectRequest) (*ExternalEffectRecord, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	ns := normalizeEffectNamespace(cmp.Or(req.Namespace, req.EffectType))
	if ns == "" {
		return nil, fmt.Errorf("%w: namespace is required", ErrUnregisteredEffectNamespace)
	}
	requestedBy := RoleCoordinator
	if strings.TrimSpace(req.CallerConvID) != "" {
		caller, err := m.AuthorizeExternalEffectCaller(req.SwarmID, req.CallerConvID, EffectActionIntend, ns)
		if err != nil {
			return nil, err
		}
		requestedBy = caller
	}
	_, hasDest := m.lookupEffectDestination(ns)
	_, hasCustodian := m.GetExternalCustodianPeer(ns)
	if !hasDest && !hasCustodian {
		return nil, fmt.Errorf("%w: %q (registered: %v)", ErrUnregisteredEffectNamespace, ns, m.RegisteredEffectNamespaces())
	}
	ls, err := m.getLiveShallow(req.SwarmID)
	if err != nil {
		return nil, err
	}
	accordGateID, accordID, accordHead, winningOpt, winningCommit, err := validateEnqueueAccordRef(ls, req)
	if err != nil {
		return nil, err
	}
	agreementID := cmp.Or(strings.TrimSpace(req.AgreementID), accordID, accordGateID, ls.swarmID)
	if err := validateEffectID(agreementID); err != nil {
		return nil, fmt.Errorf("invalid agreement_id %q: %w", agreementID, err)
	}
	canonicalPayload, payloadSHA, err := normalizeEffectPayload(req.Payload)
	if err != nil {
		return nil, fmt.Errorf("invalid effect payload: %w", err)
	}
	effectID := cmp.Or(strings.TrimSpace(req.EffectID), DeriveExternalEffectID(ns, agreementID, req.IdempotencyKey, req.Action, req.Target, payloadSHA))
	if err := validateEffectID(effectID); err != nil {
		return nil, fmt.Errorf("invalid effect_id %q: %w", effectID, err)
	}
	evidence := lifecycle.ComputeEffectEvidenceDigest(ns, req.Action, req.Target, accordHead, winningCommit, payloadSHA, req.Evidence)
	eo, err := m.SwarmEffectOutbox(ls.swarmID)
	if err != nil {
		return nil, err
	}
	if err := lifecycle.ValidateExistingEffectForEnqueue(eo.manifestRecord(effectID), effectID, ns); err != nil {
		return nil, err
	}
	if err := eo.effects.Intend(adapter.EffectIntent{Tenant: ls.swarmID, EffectID: effectID, AgreementID: agreementID, Evidence: evidence}); err != nil {
		return nil, err
	}
	aRec, err := eo.effects.Get(ls.swarmID, effectID)
	if err != nil {
		return nil, err
	}
	var outboxOpID string
	if req.OutboxItem != nil {
		item := lifecycle.NormalizeOutboundItem(*req.OutboxItem, ls.swarmID, agreementID, effectID, ns, time.Now().UTC())
		if err := eo.outbox.Enqueue(item); err != nil {
			return nil, fmt.Errorf("adapter.Outbox.Enqueue: %w", err)
		}
		outboxOpID = item.OperationID
	}
	now := time.Now().UTC()
	out, err := eo.mutateRecord(effectID, true, func(rec *ExternalEffectRecord) {
		if lifecycle.ApplyEffectIntendTransition(rec, lifecycle.IntendEffectInput{
			EffectID: effectID, SwarmID: ls.swarmID, Namespace: ns, Action: req.Action,
			AgreementID: agreementID, AccordGateID: accordGateID, AccordID: accordID, AccordHead: accordHead,
			WinningOptionID: winningOpt, WinningCommitment: winningCommit, TaskName: req.TaskName,
			SourceTasks:    slices.Clone(req.SourceTasks),
			IdempotencyKey: req.IdempotencyKey, EffectType: req.EffectType, Target: req.Target,
			CanonicalPayload: canonicalPayload, PayloadSHA256: payloadSHA, Evidence: evidence,
			OutboxOperationID: outboxOpID, RequestedBy: requestedBy, DryRun: req.DryRun,
			AdapterRecord: aRec, Now: now,
		}) {
			eo.manifest.Order = append(eo.manifest.Order, effectID)
		}
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func resolveFenceOrCurrent(eo *SwarmEffectOutbox, override *adapter.Fence) (adapter.Fence, error) {
	if override != nil {
		return *override, nil
	}
	return eo.coord.Current()
}

type custodianEffectDestination struct {
	namespace string
	execFn    func(adapter.EffectIntent, adapter.EffectRef, adapter.Fence) (adapter.DestinationOutcome, error)
}

func (d *custodianEffectDestination) Namespace() string       { return d.namespace }
func (d *custodianEffectDestination) DurableIdempotent() bool { return true }
func (d *custodianEffectDestination) Execute(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	return d.execFn(intent, ref, fence)
}
func (d *custodianEffectDestination) Query(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
	return adapter.OutcomeUnknown, nil
}

func (m *Manager) ApplyExternalEffect(ctx context.Context, req ApplyExternalEffectRequest) (*ExternalEffectRecord, error) {
	ctx = cmp.Or(ctx, context.Background())
	eo, record, ns, err := m.loadEffectForAction(req.SwarmID, req.CallerConvID, EffectActionApply, req.EffectID, req.Namespace, true)
	if err != nil {
		return nil, err
	}
	effectID := strings.TrimSpace(req.EffectID)
	peer, hasCustodianPeer := m.GetExternalCustodianPeer(ns)
	var dest adapter.EffectDestination
	if !hasCustodianPeer {
		var ok bool
		dest, ok = m.lookupEffectDestination(ns)
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrUnregisteredEffectNamespace, ns)
		}
	}
	fence, err := resolveFenceOrCurrent(eo, req.Fence)
	if err != nil {
		return nil, err
	}
	unlock := eo.lockEffect(effectID)
	defer unlock()

	if aRec, gErr := eo.effects.Get(eo.swarmID, effectID); gErr == nil {
		if aRec.Phase == adapter.EffectPhaseQuarantined {
			return nil, fmt.Errorf("%w: effect %q quarantined by adapter", ErrEffectQuarantined, effectID)
		}
		if aRec.Phase == adapter.EffectPhaseConfirmed {
			out, _ := eo.mutateRecord(effectID, true, func(rec *ExternalEffectRecord) {
				lifecycle.SyncEffectRecordWithReceipt(rec, aRec, time.Now().UTC(), false)
			})
			return &out, nil
		}
	}

	if err := m.verifyDurableAccordEffect(eo.swarmID, record); err != nil {
		return nil, err
	}
	if err := m.verifyReleaseQuorumGate(eo.swarmID, record); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	eo.mu.Lock()
	curRec := eo.manifest.Effects[effectID]
	alreadyConfirmed, preErr := lifecycle.CheckEffectApplyPrecondition(curRec, effectID)
	if preErr != nil {
		eo.mu.Unlock()
		return nil, preErr
	}
	if alreadyConfirmed {
		out := cloneExternalEffectRecord(curRec)
		eo.mu.Unlock()
		return &out, nil
	}

	var (
		custodian    ExternalCustodian
		custodianReq ExternalCustodianApplyRequest
	)
	if hasCustodianPeer {
		custodian = m.externalCustodian()
		if custodian == nil {
			eo.mu.Unlock()
			return nil, ErrExternalCustodianUnavailable
		}
		var reqErr error
		custodianReq, reqErr = lifecycle.BuildExternalCustodianApplyRequest(eo.swarmID, effectID, ns, lifecycle.ExternalCustodianPeer(peer), curRec, record, fence)
		if reqErr != nil {
			eo.mu.Unlock()
			return nil, reqErr
		}
	}

	custPeerID := ""
	if hasCustodianPeer {
		custPeerID = peer.PeerID
	}
	lifecycle.TransitionEffectDispatching(&curRec, fence, custPeerID, now)
	eo.manifest.Effects[effectID] = curRec
	eo.mu.Unlock()

	var (
		applyDest  = dest
		custRes    ExternalCustodianApplyResult
		custCalled bool
	)
	if hasCustodianPeer {
		applyDest = &custodianEffectDestination{
			namespace: ns,
			execFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, f adapter.Fence) (adapter.DestinationOutcome, error) {
				custCalled = true
				reqCopy := custodianReq
				reqCopy.FenceGeneration = f.Generation
				reqCopy.FenceOwner = f.Owner
				res, cErr := custodian.ApplyEffect(ctx, reqCopy)
				custRes = res
				if cErr != nil {
					return adapter.OutcomeUnknown, cErr
				}
				if vErr := lifecycle.ValidateExternalCustodianResult(custodianReq.RequireActionCard, peer.ExpectedPolicyHash, res); vErr != nil {
					return adapter.OutcomeUnknown, vErr
				}
				return adapter.OutcomeConfirmed, nil
			},
		}
	}

	applyErr := eo.effects.Apply(eo.swarmID, effectID, &fencedEffectDestination{inner: applyDest, coord: eo.coord, sealer: eo.sealer}, fence)
	aRec, getErr := eo.effects.Get(eo.swarmID, effectID)
	afterNow := time.Now().UTC()
	out, _ := eo.mutateRecord(effectID, applyErr != nil, func(updated *ExternalEffectRecord) {
		lifecycle.ApplyEffectDispatchOutcome(updated, lifecycle.EffectApplyOutcomeInput{
			AdapterRecord:    aRec,
			HasAdapterRecord: getErr == nil,
			ApplyErr:         applyErr,
			Fence:            fence,
			HasCustodianPeer: hasCustodianPeer,
			CustodianCalled:  custCalled,
			CustodianPeer:    lifecycle.ExternalCustodianPeer(peer),
			CustodianResult:  custRes,
			Now:              afterNow,
		})
	})
	if applyErr != nil {
		return &out, applyErr
	}
	cpHead := lifecycle.EffectCheckpointHead(effectID, out.Digest)
	cpErr := eo.coord.RecordCheckpoint(cpHead)
	eo.mu.Lock()
	if cpErr == nil {
		eo.manifest.CheckpointHead = cpHead
		if cur, ok := eo.manifest.Effects[effectID]; ok {
			cur.CheckpointHead = cpHead
			eo.manifest.Effects[effectID] = cur
			out = cloneExternalEffectRecord(cur)
		}
	}
	_ = eo.persistManifestLocked()
	eo.mu.Unlock()
	return &out, nil
}

func (m *Manager) RecordExternalEffectReceipt(ctx context.Context, req ExternalEffectReceiptRequest) (*ExternalEffectRecord, error) {
	eo, rec, _, err := m.loadEffectForAction(req.SwarmID, req.CallerConvID, EffectActionApply, req.EffectID, "", true)
	if err != nil {
		return nil, err
	}
	effectID := strings.TrimSpace(req.EffectID)
	if req.OutboxResponse != nil {
		opID := cmp.Or(strings.TrimSpace(req.OutboxOperationID), rec.OutboxOperationID, effectID)
		if err := eo.outbox.RecordVerified(eo.swarmID, opID, *req.OutboxResponse, req.OutboxAuthority, req.OutboxSignature); err != nil {
			return nil, fmt.Errorf("adapter.Outbox.RecordVerified: %w", err)
		}
	}
	out, err := eo.mutateRecord(effectID, true, func(cur *ExternalEffectRecord) {
		lifecycle.ApplyExternalEffectReceipt(cur, req.ConfirmEvidence, req.ReceiptHash, time.Now().UTC())
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func (m *Manager) GetExternalEffect(swarmID, callerConvID, effectID string) (*ExternalEffectRecord, error) {
	eo, rec, _, err := m.loadEffectForAction(swarmID, callerConvID, EffectActionStatus, effectID, "", false)
	if err != nil {
		return nil, err
	}
	effectID = strings.TrimSpace(effectID)
	if aRec, gErr := eo.effects.Get(eo.swarmID, effectID); gErr == nil {
		out, _ := eo.mutateRecord(effectID, false, func(cur *ExternalEffectRecord) {
			lifecycle.SyncEffectRecordWithReceipt(cur, aRec, cur.UpdatedAt, false)
		})
		return &out, nil
	}
	cp := cloneExternalEffectRecord(rec)
	return &cp, nil
}

func (m *Manager) ListExternalEffects(swarmID, callerConvID, namespace, phase string) ([]ExternalEffectRecord, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	nsFilter, phaseFilter := normalizeEffectNamespace(namespace), strings.ToLower(strings.TrimSpace(phase))
	if strings.TrimSpace(callerConvID) != "" {
		if _, err := m.AuthorizeExternalEffectCaller(swarmID, callerConvID, EffectActionList, nsFilter); err != nil {
			return nil, err
		}
	}
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return nil, err
	}
	var out []ExternalEffectRecord
	for _, id := range eo.orderedEffectIDs() {
		aRec, gErr := eo.effects.Get(eo.swarmID, id)
		eo.mu.Lock()
		rec, ok := eo.manifest.Effects[id]
		if ok && gErr == nil {
			rec = eo.syncFromAdapterLocked(id, aRec, rec.UpdatedAt, false)
		}
		cp := cloneExternalEffectRecord(rec)
		eo.mu.Unlock()
		if !ok || !lifecycle.MatchesEffectFilter(cp, nsFilter, phaseFilter) {
			continue
		}
		if strings.TrimSpace(callerConvID) != "" && cp.Namespace != "" {
			if _, aErr := m.AuthorizeExternalEffectCaller(swarmID, callerConvID, EffectActionList, cp.Namespace); aErr != nil {
				continue
			}
		}
		out = append(out, cp)
	}
	return out, nil
}

// --- Crash / Restart Reconciliation & Quarantine ---

func (m *Manager) ReconcilePendingEffects(ctx context.Context, swarmID string) (*ReconcileEffectsReport, error) {
	return m.reconcilePendingEffectsInternal(ctx, swarmID, nil, "", false)
}
func (m *Manager) ReconcilePendingEffectsForNamespace(ctx context.Context, swarmID, namespace string) (*ReconcileEffectsReport, error) {
	return m.reconcilePendingEffectsInternal(ctx, swarmID, nil, namespace, false)
}
func (m *Manager) ReconcilePendingEffectsWithFence(ctx context.Context, swarmID string, fence *adapter.Fence) (*ReconcileEffectsReport, error) {
	return m.reconcilePendingEffectsInternal(ctx, swarmID, fence, "", false)
}

func reconcileFailureReason(ns, effectID string, recDest *fencedEffectDestination, applyErr error) string {
	qOutcome, qErr, wasQueried := recDest.observedQuery()
	return lifecycle.ClassifyReconcileFailureReason(ns, effectID, wasQueried, qOutcome, qErr, recDest.executed.Load(), applyErr)
}

func (m *Manager) reconcilePendingEffectsInternal(ctx context.Context, swarmID string, fenceOverride *adapter.Fence, namespaceFilter string, deferUnregistered bool) (*ReconcileEffectsReport, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	ctx, nsFilter := cmp.Or(ctx, context.Background()), normalizeEffectNamespace(namespaceFilter)
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return nil, err
	}
	fence, err := resolveFenceOrCurrent(eo, fenceOverride)
	if err != nil {
		return nil, err
	}
	report := &ReconcileEffectsReport{SwarmID: eo.swarmID, FenceGeneration: fence.Generation, FenceOwner: fence.Owner}
	for _, effectID := range eo.orderedEffectIDs() {
		unlock := eo.lockEffect(effectID)
		aRec, gErr := eo.effects.Get(eo.swarmID, effectID)
		now := time.Now().UTC()

		eo.mu.Lock()
		rec, exists := eo.manifest.Effects[effectID]
		if !exists {
			eo.mu.Unlock()
			unlock()
			continue
		}
		syncDec := lifecycle.EvaluateEffectSyncPhase(rec, aRec, gErr == nil, nsFilter, now)
		if syncDec.RecordChanged {
			eo.manifest.Effects[effectID] = syncDec.UpdatedRecord
		}
		switch syncDec.Action {
		case lifecycle.EffectReconcileConfirmFromSync:
			_ = eo.persistManifestLocked()
			cp := cloneExternalEffectRecord(syncDec.UpdatedRecord)
			eo.mu.Unlock()
			unlock()
			report.Checked++
			report.Confirmed++
			report.Records = append(report.Records, cp)
			continue
		case lifecycle.EffectReconcilePersistIntended:
			_ = eo.persistManifestLocked()
			eo.mu.Unlock()
			unlock()
			continue
		case lifecycle.EffectReconcileSkip:
			eo.mu.Unlock()
			unlock()
			continue
		}
		rec = syncDec.UpdatedRecord
		eo.mu.Unlock()

		if syncDec.Action == lifecycle.EffectReconcileQuarantine {
			report.Checked++
			report.Quarantined++
			report.Records = append(report.Records, m.quarantineEffectAndAlert(eo, effectID, syncDec.QuarantineReason))
			unlock()
			continue
		}
		report.Checked++

		ns := rec.Namespace
		peer, hasPeer := m.GetExternalCustodianPeer(ns)
		var dest adapter.EffectDestination
		hasDest := false
		if !hasPeer {
			dest, hasDest = m.lookupEffectDestination(ns)
		}
		routeDec := lifecycle.EvaluateEffectReconcileRoute(rec, hasPeer, peer.PeerID, hasDest, deferUnregistered, now)
		switch routeDec.Action {
		case lifecycle.EffectReconcileDefer:
			cp, _ := eo.mutateRecord(effectID, true, func(cur *ExternalEffectRecord) {
				lifecycle.ApplyEffectDeferToUnknown(cur, now)
			})
			report.Deferred++
			report.Records = append(report.Records, cp)
			unlock()
			continue
		case lifecycle.EffectReconcileQuarantine:
			report.Quarantined++
			report.Records = append(report.Records, m.quarantineEffectAndAlert(eo, effectID, routeDec.QuarantineReason))
			unlock()
			continue
		}

		if err := m.verifyDurableAccordEffect(eo.swarmID, rec); err != nil {
			report.Quarantined++
			report.Records = append(report.Records, m.quarantineEffectAndAlert(eo, effectID, err.Error()))
			unlock()
			continue
		}
		if err := m.verifyReleaseQuorumGate(eo.swarmID, rec); err != nil {
			report.Quarantined++
			report.Records = append(report.Records, m.quarantineEffectAndAlert(eo, effectID, err.Error()))
			unlock()
			continue
		}
		recDest := &fencedEffectDestination{inner: dest, coord: eo.coord, sealer: eo.sealer, observe: true}
		if applyErr := eo.effects.Apply(eo.swarmID, effectID, recDest, fence); applyErr != nil {
			report.Quarantined++
			report.Records = append(report.Records, m.quarantineEffectAndAlert(eo, effectID, reconcileFailureReason(ns, effectID, recDest, applyErr)))
			unlock()
			continue
		}
		synced, _ := eo.effects.Get(eo.swarmID, effectID)
		reconciledAt := time.Now().UTC()
		cp, _ := eo.mutateRecord(effectID, true, func(cur *ExternalEffectRecord) {
			lifecycle.ApplyEffectReconciledConfirmation(cur, synced, fence, reconciledAt)
		})
		if recDest.executed.Load() {
			report.Replayed++
		}
		report.Confirmed++
		report.Records = append(report.Records, cp)
		unlock()
	}
	return report, nil
}

func (m *Manager) quarantineEffectAndAlert(eo *SwarmEffectOutbox, effectID, reason string) ExternalEffectRecord {
	now, alreadyNotified := time.Now().UTC(), false
	cp, _ := eo.mutateRecord(effectID, true, func(rec *ExternalEffectRecord) {
		alreadyNotified = lifecycle.ApplyEffectQuarantine(rec, reason, now)
	})
	if !alreadyNotified {
		detail := fmt.Sprintf("effect_id=%s namespace=%s agreement_id=%s digest=%s attempts=%d reason=%s",
			cp.EffectID, cp.Namespace, cp.AgreementID, cp.Digest, cp.Attempts, cp.QuarantineReason)
		m.recordAttention(eo.swarmID, AttentionEvent{
			ID: fmt.Sprintf("effect-quarantined-%s-%d", sanitizeName(effectID), now.UnixNano()), Timestamp: now,
			GateID: cp.AccordGateID, TaskName: cp.TaskName, Kind: "effect_quarantined",
			Summary: fmt.Sprintf("External effect %q (%s) quarantined: %s", cp.EffectID, cp.Namespace, truncateText(cp.QuarantineReason, 160)),
			Detail:  detail, Pending: true,
		})
		if ls, err := m.getLiveShallow(eo.swarmID); err == nil && ls != nil {
			if bb, bErr := ls.getOrInitBlackboard(); bErr == nil && bb != nil {
				_, _ = bb.Put(BlackboardEntry{
					SwarmID: eo.swarmID, ID: "hazard-effect-quarantine-" + shortDigest(cmp.Or(cp.Digest, cp.EffectID), 24),
					Kind: BlackboardKindHazard, Domain: "effect_outbox",
					Title: fmt.Sprintf("Effect quarantined: %s (%s)", cp.EffectID, cp.Namespace), Body: detail,
					Status: BlackboardStatusOpen, EvidenceRef: cp.Digest, Author: RoleCoordinator, CreatedAt: now,
				})
			}
		}
	}
	return cp
}

// --- Accord Binding Actuation & Coordinator Outbox Forwarding ---

func AccordActuationEffectID(accordID, head, winningCommitment string) string {
	return lifecycle.AccordActuationEffectID(accordID, head, winningCommitment)
}

func (m *Manager) ActuateAccordBindingFenced(ctx context.Context, req AccordBindingActuationRequest, fn AccordActuationHandler) (*ExternalEffectRecord, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	accordID, head, winningCommit := strings.TrimSpace(req.AccordID), strings.TrimSpace(req.Head), strings.TrimSpace(req.WinningCommitment)
	if winningCommit == "" && req.Binding != nil {
		winningCommit = strings.TrimSpace(req.Binding.Commitment())
	}
	if accordID == "" || head == "" || winningCommit == "" {
		return nil, errors.New("accord actuation requires non-empty accord_id, head, and winning_commitment")
	}
	effectID := AccordActuationEffectID(accordID, head, winningCommit)
	payloadRaw, err := json.Marshal(struct {
		GateID            string             `json:"gate_id,omitempty"`
		AccordID          string             `json:"accord_id"`
		Head              string             `json:"head"`
		WinningOptionID   string             `json:"winning_option_id,omitempty"`
		WinningCommitment string             `json:"winning_commitment"`
		Binding           *nex.OptionBinding `json:"binding,omitempty"`
		Extra             json.RawMessage    `json:"extra,omitempty"`
	}{sanitizeName(req.GateID), accordID, head, strings.TrimSpace(req.WinningOptionID), winningCommit, req.Binding, req.Payload})
	if err != nil {
		return nil, fmt.Errorf("marshal accord actuation payload: %w", err)
	}
	if fn != nil {
		m.withEffectsState(func(s *effectManagerState) { s.inFlightActFns[effectID] = fn })
		defer m.withEffectsState(func(s *effectManagerState) { delete(s.inFlightActFns, effectID) })
	}
	intended, err := m.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID: req.SwarmID, EffectID: effectID, Namespace: EffectNamespaceAccordActuation, Action: "actuate_accord_binding",
		AgreementID: accordID, AccordGateID: sanitizeName(req.GateID), AccordID: accordID, AccordHead: head,
		WinningOptionID: strings.TrimSpace(req.WinningOptionID), WinningCommitment: winningCommit,
		IdempotencyKey: effectID, Payload: payloadRaw, Evidence: head + ":" + winningCommit,
	})
	if err != nil || (intended.Confirmed && intended.Phase == adapter.EffectPhaseConfirmed) {
		return intended, err
	}
	return m.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{SwarmID: req.SwarmID, EffectID: effectID, Namespace: EffectNamespaceAccordActuation})
}

func (m *Manager) actuateResolvedAccordOnResolve(swarmID, gateID, accordID, head, winningOptionID, winningCommitment string, binding *nex.OptionBinding) {
	if m != nil && m.effects != nil && binding != nil && accordID != "" && head != "" {
		if wc := cmp.Or(winningCommitment, binding.Commitment()); wc != "" {
			_, _ = m.ActuateAccordBindingFenced(context.Background(), AccordBindingActuationRequest{
				SwarmID: swarmID, GateID: gateID, AccordID: accordID, Head: head,
				WinningOptionID: winningOptionID, WinningCommitment: wc, Binding: binding,
			}, nil)
		}
	}
}

func (m *Manager) ActiveSwarmFence(swarmID string) (adapter.Fence, error) {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return adapter.Fence{}, err
	}
	return eo.ActiveFence()
}

func (m *Manager) RotateSwarmFenceEpoch(ctx context.Context, swarmID, newOwner string) (adapter.Fence, error) {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return adapter.Fence{}, err
	}
	return eo.RotateEpoch(ctx, newOwner)
}

func (m *Manager) EnqueueSignedOutboxItem(ctx context.Context, swarmID string, item adapter.OutboundItem) error {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return err
	}
	item.Version, item.Tenant = cmp.Or(item.Version, adapter.Version), cmp.Or(item.Tenant, eo.swarmID)
	if item.CreatedAt.IsZero() {
		item.CreatedAt = time.Now().UTC()
	}
	return eo.outbox.Enqueue(item)
}

func (m *Manager) ReconcileSignedOutboxItem(ctx context.Context, swarmID, operationID string, auth adapter.Authority) (adapter.AuthenticatedResponse, error) {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return adapter.AuthenticatedResponse{}, err
	}
	return eo.outbox.Reconcile(eo.swarmID, operationID, auth)
}

func (m *Manager) RecordSignedOutboxVerified(ctx context.Context, swarmID, operationID string, resp adapter.AuthenticatedResponse, authority nex.Public, sig []byte) error {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return err
	}
	return eo.outbox.RecordVerified(eo.swarmID, operationID, resp, authority, sig)
}

func (m *Manager) OutboxAdmissionStatus(swarmID string) (bool, uint64, error) {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return true, 0, err
	}
	return eo.outbox.AdmissionSealed()
}
