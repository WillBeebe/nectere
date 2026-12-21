package swarm

import (
	"errors"
	"fmt"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/custody"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	BallotPrivacyTwoPhaseSealed    = v3.BallotPrivacyTwoPhaseSealed
	BallotPrivacyThresholdPaillier = v3.BallotPrivacyThresholdPaillier
)

var (
	ErrV3AccordNotFound          = v3.ErrV3AccordNotFound
	ErrV3AccordExists            = v3.ErrV3AccordExists
	ErrV3ThresholdDisabled       = v3.ErrV3ThresholdDisabled
	ErrV3ThresholdEnabled        = v3.ErrV3ThresholdEnabled
	ErrV3ThresholdBundleRequired = v3.ErrV3ThresholdBundleRequired
)

func (m *Manager) V3Accords() *V3AccordManager {
	if m == nil {
		return nil
	}
	if v := m.v3Accords.Load(); v != nil {
		return v
	}
	fresh := v3.NewV3AccordManager()
	if m.v3Accords.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return m.v3Accords.Load()
}
func (m *Manager) localAuthorityShares() *v3.LocalAuthorityShares {
	if m == nil {
		return v3.NewLocalAuthorityShares()
	}
	if v := m.localAuthoritySharesOwner.Load(); v != nil {
		return v
	}
	fresh := v3.NewLocalAuthorityShares()
	if m.localAuthoritySharesOwner.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return m.localAuthoritySharesOwner.Load()
}
func (m *Manager) storeLocalAuthorityCustodians(s, g string, items map[string]*ThresholdAuthorityCustodian) {
	if m != nil {
		m.localAuthorityShares().Store(s, g, items)
	}
}
func (m *Manager) getLocalAuthorityCustodian(s, g, n string) (*ThresholdAuthorityCustodian, bool) {
	if m == nil {
		return nil, false
	}
	return m.localAuthorityShares().Get(s, g, n)
}
func (m *Manager) wipeLocalAuthorityCustodians(s, g string) {
	if m != nil {
		m.localAuthorityShares().Wipe(s, g)
	}
}
func IsV3AccordPrivacy(p nex.BallotPrivacy) bool { return v3.IsV3AccordPrivacy(p) }

type ThresholdAuthorityCustodian = v3.ThresholdAuthorityCustodian

type ThresholdPublicBundle = v3.ThresholdPublicBundle

func applyThresholdPublicBundleToSpec(spec *nex.TwoPhaseSealedAccordSpec, b *ThresholdPublicBundle) error {
	return v3.ApplyThresholdPublicBundleToSpec(spec, b)
}

type ThresholdDKGCustody = v3.ThresholdDKGCustody

func WarmThresholdKeyPool(bits, threshold, total, count int) {
	v3.WarmThresholdKeyPool(bits, threshold, total, count)
}

func buildRealThresholdRoster(threshold int, authorities []nex.Public) ([]nex.ThresholdAuthority, error) {
	return v3.BuildRealThresholdRoster(threshold, authorities)
}

func NewThresholdDKGCustody(bits, threshold int, authorities []nex.Public) (*ThresholdDKGCustody, error) {
	return v3.NewThresholdDKGCustody(bits, threshold, authorities)
}

func cloneThresholdAuthorities(in []nex.ThresholdAuthority) []nex.ThresholdAuthority {
	return v3.CloneThresholdAuthorities(in)
}

type V3AccordOpenRequest = v3.V3AccordOpenRequest

type V3AccordRecord = v3.V3AccordRecord

type V3AccordManager = v3.V3AccordManager

func NewV3AccordManager() *V3AccordManager { return v3.NewV3AccordManager() }

func cloneThresholdSnapshot(in nex.TwoPhaseThresholdSnapshot) nex.TwoPhaseThresholdSnapshot {
	return v3.CloneThresholdSnapshot(in)
}

func v3OutcomeToAccordOutcome(
	spec nex.TwoPhaseSealedAccordSpec,
	frozenOpts []nex.AccordOption,
	partCount, partWeight uint64,
	tallies []nex.OptionTally,
	winnerID string,
	deadlock nex.DeadlockReason,
	facts []nex.VerifiedEvidenceFact,
	resolvedHeight uint64,
) *model.AccordOutcome {
	return v3.V3OutcomeToAccordOutcome(spec, frozenOpts, partCount, partWeight, tallies, winnerID, deadlock, facts, resolvedHeight)
}

func publicV3OutcomeToModel(out *nex.PublicAccordV3Outcome, resolvedAtHeight uint64) *model.AccordOutcome {
	if out == nil {
		return nil
	}
	return model.CloneAccordOutcome(&model.AccordOutcome{
		Phase:                 out.Phase,
		WinningOptionID:       out.WinningOptionID,
		WinningBinding:        out.WinningBinding,
		WinningCommitment:     out.WinningCommitment,
		ParticipatingCount:    out.ParticipatingCount,
		ParticipatingWeight:   out.ParticipatingWeight,
		Tallies:               out.Tallies,
		WinningOptionDissents: out.WinningOptionDissents,
		WinningOptionVetoes:   out.WinningOptionVetoes,
		EvidenceSummary:       out.EvidenceSummary,
		DeadlockReason:        out.DeadlockReason,
		TiedOptionIDs:         out.TiedOptionIDs,
		ResolvedAtHeight:      resolvedAtHeight,
		OutcomeHash:           out.OutcomeHash,
		Head:                  out.Head,
	})
}

func cloneModelAccordOutcome(in *model.AccordOutcome) *model.AccordOutcome {
	return model.CloneAccordOutcome(in)
}

type custodyGateEntry struct {
	scope       *custody.ScopeRef
	pin         custody.GatePin
	setupGuard  *custody.SetupGuard
	shareLeases map[string]custody.ShareLeaseRef
	tallyKey    custody.TallyKeyRef
	bundle      custody.BundleRef
}

type managerCustodyState struct {
	hostMu     sync.Mutex
	host       *custody.Host
	hasCfg     bool
	customCfg  custody.HostConfig
	gatesMu    sync.Mutex
	gates      map[string]*custodyGateEntry
	pubMu      sync.Mutex
	publicAccs map[string]*nex.PublicAccordV3
}

type custodyThresholdSnapPayload struct {
	Authorities []nex.ThresholdAuthority
	Snap        nex.TwoPhaseThresholdSnapshot
	Signer      nex.Identity
	Timestamp   int64
}

type custodyDealerAdapter struct {
	dkg          *ThresholdDKGCustody
	provider     custody.ProviderIdentity
	actorToPubID map[string]string
	authorities  []nex.ThresholdAuthority
	publicBundle any
}

func (d *custodyDealerAdapter) ProviderIdentity() custody.ProviderIdentity { return d.provider }
func (d *custodyDealerAdapter) Remaining() int {
	if d.dkg == nil {
		return 0
	}
	return d.dkg.RemainingCount()
}
func (d *custodyDealerAdapter) PublicBundle() (any, error) {
	if d.publicBundle != nil {
		return d.publicBundle, nil
	}
	if d.dkg == nil {
		return nil, custody.ErrMissingBackend
	}
	return d.dkg.PublicBundle()
}
func (d *custodyDealerAdapter) DetachShare(actor string) (custody.ShareCustodian, error) {
	if d.dkg == nil {
		return nil, custody.ErrMissingBackend
	}
	pubID := d.actorToPubID[actor]
	if pubID == "" {
		pubID = actor
	}
	cust, ok := d.dkg.TakeCustodian(pubID)
	if !ok || cust == nil {
		return nil, fmt.Errorf("threshold DKG missing custodian for %q", actor)
	}
	idx := 0
	for i, ta := range d.authorities {
		if ta.Actor == pubID {
			idx = i + 1
			break
		}
	}
	return &custodyShareAdapter{
		actor:    actor,
		index:    idx,
		provider: d.provider,
		cust:     cust,
	}, nil
}
func (d *custodyDealerAdapter) Abort() {
	if d.dkg != nil {
		d.dkg.WipeUndetached()
	}
}

type custodyShareAdapter struct {
	actor    string
	index    int
	provider custody.ProviderIdentity
	cust     *ThresholdAuthorityCustodian
	wipeOnce sync.Once
}

func (s *custodyShareAdapter) ProviderIdentity() custody.ProviderIdentity { return s.provider }
func (s *custodyShareAdapter) Actor() string                              { return s.actor }
func (s *custodyShareAdapter) Index() int                                 { return s.index }
func (s *custodyShareAdapter) ComputePartial(snap any) (any, error) {
	if s.cust == nil {
		return nil, custody.ErrStaleHandle
	}
	req, ok := snap.(custodyThresholdSnapPayload)
	if !ok {
		return nil, custody.ErrInvalidParams
	}
	return s.cust.ComputePartial(req.Authorities, req.Snap, req.Signer, req.Timestamp)
}
func (s *custodyShareAdapter) Wipe() {
	s.wipeOnce.Do(func() {
		if s.cust != nil {
			s.cust.Wipe()
		}
	})
}

type custodyTallyKeyAdapter struct {
	swarmID  string
	gateID   string
	accordID string
	bits     int
	provider custody.ProviderIdentity
	pubKey   any
	m        *Manager
	wipeOnce sync.Once
}

func (k *custodyTallyKeyAdapter) ProviderIdentity() custody.ProviderIdentity { return k.provider }
func (k *custodyTallyKeyAdapter) Bits() int                                  { return k.bits }
func (k *custodyTallyKeyAdapter) PublicBundle() (any, error)                 { return k.pubKey, nil }
func (k *custodyTallyKeyAdapter) DecryptTally(snap any) (any, error) {
	if fn, ok := snap.(func() (any, error)); ok {
		return fn()
	}
	return snap, nil
}
func (k *custodyTallyKeyAdapter) Wipe() {
	k.wipeOnce.Do(func() {
		if k.m != nil && k.swarmID != "" && k.gateID != "" {
			k.m.V3Accords().WipeSingleTallyKey(k.swarmID, k.gateID)
		}
	})
}

var managerCustodyRegistry sync.Map // *Manager -> *managerCustodyState

func (m *Manager) custodyState() *managerCustodyState {
	if m == nil {
		return &managerCustodyState{
			gates:      make(map[string]*custodyGateEntry),
			publicAccs: make(map[string]*nex.PublicAccordV3),
		}
	}
	if v, ok := managerCustodyRegistry.Load(m); ok {
		return v.(*managerCustodyState)
	}
	st := &managerCustodyState{
		gates:      make(map[string]*custodyGateEntry),
		publicAccs: make(map[string]*nex.PublicAccordV3),
	}
	actual, _ := managerCustodyRegistry.LoadOrStore(m, st)
	return actual.(*managerCustodyState)
}

func newSwarmCustodyBackend() custody.Backend {
	return custody.Backend{
		Contribute: func(cust custody.ShareCustodian, snap any) (any, bool, error) {
			if cust == nil {
				return nil, false, custody.ErrStaleHandle
			}
			partial, err := cust.ComputePartial(snap)
			if err != nil {
				return nil, false, err
			}
			return partial, true, nil
		},
		VerifyCiphertext: func(ct any, _ any) (any, error) {
			if fn, ok := ct.(func() (any, error)); ok {
				return fn()
			}
			return ct, nil
		},
		VerifyShareProof: func(proof any, _ any, _ any) (any, error) {
			if fn, ok := proof.(func() (any, error)); ok {
				return fn()
			}
			return proof, nil
		},
		CombineTally: func(snap any, _ any) (any, error) {
			if fn, ok := snap.(func() (any, error)); ok {
				return fn()
			}
			return snap, nil
		},
		DecryptTally: func(key custody.TallyKeyResource, snap any) (any, error) {
			if key == nil {
				return nil, custody.ErrStaleHandle
			}
			return key.DecryptTally(snap)
		},
		VerifyTally: func(plaintextTally any, bundle any) (any, error) {
			switch tb := plaintextTally.(type) {
			case nex.TwoPhaseSealedAccordBundle:
				if _, err := nex.VerifyV3AccordBundle(nex.NewV3TwoPhaseSealedAccordExportBundle(tb), "", "", nex.TrustedSoDContextV3{}); err != nil {
					return nil, err
				}
				return tb, nil
			case nex.TwoPhaseThresholdAccordBundle:
				if _, err := nex.VerifyV3AccordBundle(nex.NewV3ThresholdAccordExportBundle(tb), "", "", nex.TrustedSoDContextV3{}); err != nil {
					return nil, err
				}
				return tb, nil
			case nex.V3AccordExportBundle:
				if _, err := nex.VerifyV3AccordBundle(tb, "", "", nex.TrustedSoDContextV3{}); err != nil {
					return nil, err
				}
				return tb, nil
			case func() (any, error):
				return tb()
			default:
				_ = bundle
				return plaintextTally, nil
			}
		},
		ReleaseTally: func(verifiedTally any, _ string) (any, error) {
			return verifiedTally, nil
		},
	}
}

func (m *Manager) hasCustomProviderGate() bool {
	st := m.custodyState()
	st.hostMu.Lock()
	defer st.hostMu.Unlock()
	return st.hasCfg && st.customCfg.ProviderGate != nil
}

// ConfigureCustodyHost installs an explicit custody.Host configuration for m
// (for tests and daemon startup wiring), shutting down any previously active host.
func (m *Manager) ConfigureCustodyHost(cfg custody.HostConfig) (*custody.Host, error) {
	st := m.custodyState()
	if cfg.Backend.Contribute == nil {
		cfg.Backend = newSwarmCustodyBackend()
	}
	host, err := custody.NewHost(cfg)
	if err != nil {
		return nil, err
	}
	st.hostMu.Lock()
	prev := st.host
	st.host = host
	st.hasCfg = true
	st.customCfg = cfg
	st.hostMu.Unlock()
	if prev != nil {
		prev.Shutdown()
	}
	st.gatesMu.Lock()
	st.gates = make(map[string]*custodyGateEntry)
	st.gatesMu.Unlock()
	return host, nil
}

// CustodyHost returns m's active Fari 4 custody.Host, initializing it lazily from NECTERE_FARI_CUSTODY.
func (m *Manager) CustodyHost() (*custody.Host, error) {
	st := m.custodyState()
	st.hostMu.Lock()
	defer st.hostMu.Unlock()
	if st.host != nil {
		return st.host, nil
	}
	cfg := custody.HostConfig{
		Backend: newSwarmCustodyBackend(),
	}
	if st.hasCfg {
		cfg = st.customCfg
		if cfg.Backend.Contribute == nil {
			cfg.Backend = newSwarmCustodyBackend()
		}
	}
	host, err := custody.NewHost(cfg)
	if err != nil {
		return nil, err
	}
	st.host = host
	return host, nil
}

// ShutdownCustodyHost tears down and drains m's active custody.Host and clears per-gate custody handles.
func (m *Manager) ShutdownCustodyHost() {
	if m == nil {
		return
	}
	v, ok := managerCustodyRegistry.Load(m)
	if !ok {
		return
	}
	st := v.(*managerCustodyState)
	st.hostMu.Lock()
	host := st.host
	st.host = nil
	st.hostMu.Unlock()
	if host != nil {
		host.Shutdown()
	}
	st.gatesMu.Lock()
	st.gates = make(map[string]*custodyGateEntry)
	st.gatesMu.Unlock()
}

func custodyPinToModel(pin custody.GatePin) *model.CustodyGatePin {
	return &model.CustodyGatePin{
		RuntimeMode:    string(pin.RuntimeMode),
		CustodyABI:     pin.CustodyABI,
		CustodyProfile: pin.CustodyProfile,
		SourceSHA256:   pin.SourceSHA256,
		Privacy:        nex.BallotPrivacy(pin.Privacy),
		LocalCustody:   pin.LocalCustody,
		Provider: model.CustodyProviderIdentity{
			ID:       pin.Provider.ID,
			Revision: pin.Provider.Revision,
			Profile:  string(pin.Provider.Profile),
		},
	}
}

func modelPinToCustody(pin *model.CustodyGatePin) (custody.GatePin, error) {
	if pin == nil {
		return custody.GatePin{}, custody.ErrPinMismatch
	}
	out := custody.GatePin{
		RuntimeMode:    custody.RuntimeMode(pin.RuntimeMode),
		CustodyABI:     pin.CustodyABI,
		CustodyProfile: pin.CustodyProfile,
		SourceSHA256:   pin.SourceSHA256,
		Privacy:        custody.PrivacyMode(pin.Privacy),
		LocalCustody:   pin.LocalCustody,
		Provider: custody.ProviderIdentity{
			ID:       pin.Provider.ID,
			Revision: pin.Provider.Revision,
			Profile:  custody.ProviderProfile(pin.Provider.Profile),
		},
	}
	if err := out.Validate(); err != nil {
		return custody.GatePin{}, err
	}
	return out, nil
}

func custodyGateKey(swarmID, gateID string) string {
	return swarmID + "\x00" + gateID
}

func (m *Manager) setCustodyGateEntry(swarmID, gateID string, ent *custodyGateEntry) {
	st := m.custodyState()
	st.gatesMu.Lock()
	st.gates[custodyGateKey(swarmID, gateID)] = ent
	st.gatesMu.Unlock()
}

func (m *Manager) getCustodyGateEntry(swarmID, gateID string) *custodyGateEntry {
	st := m.custodyState()
	st.gatesMu.Lock()
	defer st.gatesMu.Unlock()
	return st.gates[custodyGateKey(swarmID, gateID)]
}

func (m *Manager) deleteCustodyGateEntry(swarmID, gateID string) {
	st := m.custodyState()
	st.gatesMu.Lock()
	delete(st.gates, custodyGateKey(swarmID, gateID))
	st.gatesMu.Unlock()
}

func (m *Manager) getCustodyShareLease(swarmID, gateID, actor string) (*custody.ScopeRef, custody.ShareLeaseRef, bool) {
	st := m.custodyState()
	st.gatesMu.Lock()
	defer st.gatesMu.Unlock()
	ent := st.gates[custodyGateKey(swarmID, gateID)]
	if ent == nil || ent.scope == nil || ent.shareLeases == nil {
		return nil, custody.ShareLeaseRef{}, false
	}
	lease, ok := ent.shareLeases[actor]
	return ent.scope, lease, ok && !lease.IsZero()
}

func (m *Manager) advanceCustodyShareLease(swarmID, gateID, actor string, next custody.ShareLeaseRef, closed bool) {
	st := m.custodyState()
	st.gatesMu.Lock()
	defer st.gatesMu.Unlock()
	ent := st.gates[custodyGateKey(swarmID, gateID)]
	if ent == nil || ent.shareLeases == nil {
		return
	}
	if closed || next.IsZero() {
		delete(ent.shareLeases, actor)
		return
	}
	ent.shareLeases[actor] = next
}

func (m *Manager) getCustodyScopeAndKey(swarmID, gateID string) (*custody.ScopeRef, custody.GatePin, custody.TallyKeyRef, bool) {
	st := m.custodyState()
	st.gatesMu.Lock()
	defer st.gatesMu.Unlock()
	ent := st.gates[custodyGateKey(swarmID, gateID)]
	if ent == nil || ent.scope == nil {
		return nil, custody.GatePin{}, custody.TallyKeyRef{}, false
	}
	return ent.scope, ent.pin, ent.tallyKey, true
}

func (m *Manager) evaluateAndBeginCustodyScope(
	host *custody.Host,
	swarmID, gateID string,
	privacy nex.BallotPrivacy,
	localCustody, localVoterEncrypt bool,
	modulusBits, threshold, total int,
	providerID string,
) (*custody.ScopeRef, custody.GatePin, error) {
	cPrivacy := custody.PrivacyMode(privacy)
	_ = host.EvaluateShadow(custody.ShadowEvalRequest{
		Privacy:           cPrivacy,
		LocalCustody:      localCustody,
		LocalVoterEncrypt: localVoterEncrypt,
		ModulusBits:       modulusBits,
		Threshold:         threshold,
		Total:             total,
		ProviderID:        providerID,
		ObservedCategory:  custody.CategoryOK,
	})
	return host.BeginProvisionalScope(custody.ScopeOpenRequest{
		SwarmID:           swarmID,
		GateID:            gateID,
		Privacy:           cPrivacy,
		LocalCustody:      localCustody,
		LocalVoterEncrypt: localVoterEncrypt,
		ModulusBits:       modulusBits,
		Threshold:         threshold,
		Total:             total,
		ProviderID:        providerID,
	})
}

// verifyAndRecoverCustodyGate verifies the persisted GatePin on rec against custody.Host,
// rebinding cleanly on crash recovery if rec.GatePin is valid and no live scope exists yet.
// Fails closed with ErrPinMismatch if pin is invalid, mismatched, or missing in enforce mode.
func (m *Manager) verifyAndRecoverCustodyGate(ls *liveSwarm, rec *AccordRecord) (*custody.Host, *custodyGateEntry, error) {
	return m.verifyAndRecoverCustodyGateCore(ls, rec, false)
}

func (m *Manager) verifyAndRecoverCustodyGateLocked(ls *liveSwarm, rec *AccordRecord) (*custody.Host, *custodyGateEntry, error) {
	return m.verifyAndRecoverCustodyGateCore(ls, rec, true)
}

func (m *Manager) verifyAndRecoverCustodyGateCore(ls *liveSwarm, rec *AccordRecord, lockHeld bool) (*custody.Host, *custodyGateEntry, error) {
	if ls == nil || rec == nil {
		return nil, nil, custody.ErrScopeNotFound
	}
	host, err := m.CustodyHost()
	if err != nil {
		return nil, nil, err
	}
	swarmID := ls.aggregate.SwarmID()
	gateID := rec.GateID

	if rec.GatePin == nil {
		if host.RuntimeMode() == custody.ModeEnforce || rec.Privacy != nex.BallotPrivacyPublic {
			return host, nil, custody.ErrPinMismatch
		}
		return host, nil, nil
	}
	expectedPin, pinErr := modelPinToCustody(rec.GatePin)
	if pinErr != nil {
		return host, nil, pinErr
	}
	if string(expectedPin.Privacy) != string(rec.Privacy) {
		return host, nil, custody.ErrPinMismatch
	}
	if modeRankForSwarm(host.RuntimeMode()) < modeRankForSwarm(expectedPin.RuntimeMode) {
		return host, nil, custody.ErrPinMismatch
	}

	scope, _, lErr := host.LookupGate(swarmID, gateID)
	if lErr == nil {
		if err := host.VerifyGatePin(scope, expectedPin); err != nil {
			return host, nil, err
		}
		ent := m.getCustodyGateEntry(swarmID, gateID)
		if ent == nil {
			ent = &custodyGateEntry{scope: scope, pin: expectedPin}
			m.setCustodyGateEntry(swarmID, gateID, ent)
		}
		return host, ent, nil
	}
	if !errors.Is(lErr, custody.ErrScopeNotFound) {
		return host, nil, lErr
	}

	bits := 0
	if rec.Privacy != nex.BallotPrivacyPublic {
		bits = 3072
	}
	reqMode := expectedPin.RuntimeMode
	if modeRankForSwarm(host.RuntimeMode()) > modeRankForSwarm(reqMode) {
		reqMode = host.RuntimeMode()
	}
	provScope, newPin, bErr := host.BeginProvisionalScope(custody.ScopeOpenRequest{
		SwarmID:      swarmID,
		GateID:       gateID,
		Privacy:      expectedPin.Privacy,
		LocalCustody: expectedPin.LocalCustody,
		ModulusBits:  bits,
		Threshold:    rec.ThresholdT,
		Total:        rec.ThresholdN,
		ProviderID:   expectedPin.Provider.ID,
		RuntimeMode:  reqMode,
	})
	if bErr != nil {
		return host, nil, bErr
	}
	if newPin.Provider != expectedPin.Provider || newPin.Privacy != expectedPin.Privacy || newPin.LocalCustody != expectedPin.LocalCustody {
		_ = host.RevokeAndCloseScope(provScope, custody.CloseReasonSetupAborted)
		return host, nil, custody.ErrPinMismatch
	}
	if _, bindErr := host.BindScope(provScope, rec.AccordID); bindErr != nil {
		_ = host.RevokeAndCloseScope(provScope, custody.CloseReasonSetupAborted)
		return host, nil, bindErr
	}
	if newPin != expectedPin {
		applyRatified := func() error {
			rec.GatePin = custodyPinToModel(newPin)
			accSnap := ls.aggregate.Accords().Snapshot()
			if liveRec := accSnap[gateID]; liveRec != nil {
				liveRec.GatePin = custodyPinToModel(newPin)
				ls.aggregate.Accords().Restore(accSnap, ls.aggregate.Accords().Order())
			}
			return ls.persistAccordDirtyLocked(gateID)
		}
		var persistErr error
		if lockHeld {
			persistErr = applyRatified()
		} else {
			ls.mu.Lock()
			persistErr = applyRatified()
			ls.mu.Unlock()
		}
		if persistErr != nil {
			_ = host.RevokeAndCloseScope(provScope, custody.CloseReasonSetupAborted)
			return host, nil, persistErr
		}
	}
	ent := &custodyGateEntry{scope: provScope, pin: newPin}
	m.setCustodyGateEntry(swarmID, gateID, ent)
	return host, ent, nil
}

func modeRankForSwarm(m custody.RuntimeMode) int {
	switch m {
	case custody.ModeOff:
		return 0
	case custody.ModeShadow:
		return 1
	case custody.ModeEnforce:
		return 2
	default:
		return -1
	}
}

func (m *Manager) closeCustodyScope(swarmID, gateID string, reason custody.CloseReason) {
	host, err := m.CustodyHost()
	if err == nil && host != nil {
		_ = host.CloseGate(swarmID, gateID, reason)
	}
	m.deleteCustodyGateEntry(swarmID, gateID)
}

func (m *Manager) storePublicAccordV3(swarmID, accordID string, pa *nex.PublicAccordV3) {
	st := m.custodyState()
	st.pubMu.Lock()
	st.publicAccs[accordCacheKey(swarmID, accordID)] = pa
	st.pubMu.Unlock()
}

func (m *Manager) deletePublicAccordV3(swarmID, accordID string) {
	st := m.custodyState()
	st.pubMu.Lock()
	delete(st.publicAccs, accordCacheKey(swarmID, accordID))
	st.pubMu.Unlock()
}

func (m *Manager) getOrRecoverPublicAccordV3(ls *liveSwarm, stores *NexumStores, accordID string) (*nex.PublicAccordV3, error) {
	swarmID := ls.aggregate.SwarmID()
	key := accordCacheKey(swarmID, accordID)
	st := m.custodyState()
	st.pubMu.Lock()
	pa := st.publicAccs[key]
	st.pubMu.Unlock()
	if pa != nil {
		if _, cached := v3.DefaultAccordSupport().Spec(key); !cached {
			cacheAccordSpec(swarmID, accordID, pa.Bundle().Spec)
		}
		return pa, nil
	}
	if stores == nil || stores.Accords == nil {
		return nil, errors.New("accord v3 store unavailable")
	}
	bundle, err := stores.Accords.ExportBundle(accordID)
	if err != nil {
		return nil, fmt.Errorf("export public accord %s for recovery: %w", accordID, err)
	}
	if bundle.WireKind != nex.WireKindAccordPublicV3 || bundle.Public == nil {
		return nil, fmt.Errorf("accord %s is not a public v3 accord (%s)", accordID, bundle.WireKind)
	}
	pb := bundle.Public
	if pb.Outcome != nil {
		return nil, fmt.Errorf("public accord %s is already terminal (%s)", accordID, pb.Outcome.Phase)
	}
	recovered, err := nex.NewPublicAccordV3(pb.Spec)
	if err != nil {
		return nil, fmt.Errorf("recover PublicAccordV3 %s: %w", accordID, err)
	}

	findIdentityByPubID := func(pubID string) (nex.Identity, error) {
		ls.mu.RLock()
		defer ls.mu.RUnlock()
		if coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator); err == nil && ok && coordPub.ID() == pubID {
			return coordID, nil
		}
		for name, mem := range ls.aggregate.Members() {
			if mem == nil {
				continue
			}
			mv := ls.memberVaultLocked(name)
			if mv == nil {
				continue
			}
			if id, pub, ok, err := mv.Identity(name); err == nil && ok && pub.ID() == pubID {
				return id, nil
			}
		}
		return nex.Identity{}, fmt.Errorf("identity for actor %s missing in vault for accord recovery", pubID)
	}

	for _, at := range pb.Attests {
		attID, iErr := findIdentityByPubID(at.AttesterID)
		if iErr != nil {
			return nil, iErr
		}
		if _, err := recovered.AttestEvidence(attID, at.Payload, at.Height); err != nil {
			return nil, fmt.Errorf("replay attest %q on %s: %w", at.Payload.EvidenceID, accordID, err)
		}
	}
	for _, prop := range pb.Proposals {
		propID, iErr := findIdentityByPubID(prop.ProposerID)
		if iErr != nil {
			return nil, iErr
		}
		if _, err := recovered.ProposeOption(propID, prop.Option, prop.ProposedAt); err != nil {
			return nil, fmt.Errorf("replay proposal %q on %s: %w", prop.Option.ID, accordID, err)
		}
	}
	if pb.Freeze != nil {
		fID, iErr := findIdentityByPubID(pb.Freeze.FreezeAuthority)
		if iErr != nil {
			return nil, iErr
		}
		if _, err := recovered.FreezeProposals(fID, pb.Freeze.FreezeTimestamp); err != nil {
			return nil, fmt.Errorf("replay freeze on %s: %w", accordID, err)
		}
	}
	for _, b := range pb.Ballots {
		if err := recovered.CastBallot(b); err != nil {
			return nil, fmt.Errorf("replay ballot by %s on %s: %w", b.VoterID, accordID, err)
		}
	}
	for _, vt := range pb.Vetoes {
		if err := recovered.CastVeto(vt); err != nil {
			return nil, fmt.Errorf("replay veto by %s on %s: %w", vt.VetoerID, accordID, err)
		}
	}
	m.storePublicAccordV3(swarmID, accordID, recovered)
	cacheAccordSpec(swarmID, accordID, pb.Spec)
	return recovered, nil
}

func persistV3AccordBundleToStore(stores *NexumStores, bundle nex.V3AccordExportBundle, sodCtx nex.TrustedSoDContextV3) error {
	if stores == nil || stores.Accords == nil {
		return errors.New("accord v3 store unavailable")
	}
	_, err := stores.Accords.PutVerified(bundle, sodCtx)
	return err
}

// RecoverSwarmCustodyAndAccords verifies persisted V3 GatePins and recovers open Accord state on startup.
func (m *Manager) RecoverSwarmCustodyAndAccords(ls *liveSwarm) error {
	if m == nil || ls == nil {
		return nil
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return err
	}
	defer releaseStores()

	ls.mu.RLock()
	var openAccords []*AccordRecord
	for _, gid := range ls.aggregate.Accords().Order() {
		if ac := ls.aggregate.Accords().Record(gid); ac != nil && ac.Phase == nex.AccordPhaseOpen {
			openAccords = append(openAccords, cloneAccord(ac))
		}
	}
	ls.mu.RUnlock()

	for _, rec := range openAccords {
		if _, _, err := m.verifyAndRecoverCustodyGate(ls, rec); err != nil {
			return fmt.Errorf("recover custody gate %q: %w", rec.GateID, err)
		}
		if rec.Privacy == nex.BallotPrivacyPublic {
			if _, err := m.getOrRecoverPublicAccordV3(ls, stores, rec.AccordID); err != nil {
				return fmt.Errorf("recover public accord %q: %w", rec.GateID, err)
			}
		}
	}
	return nil
}

func v3RecordToAccordOptionSpecs(opts []nex.AccordOption) []AccordOptionSpec {
	return v3.V3RecordToAccordOptionSpecs(opts)
}

func v3GuardStatusesFromFacts(opts []nex.AccordOption, facts []nex.VerifiedEvidenceFact) []nex.OptionGuardStatus {
	return v3.V3GuardStatusesFromFacts(opts, facts)
}

func evaluateV3EvidencePredicate(p nex.EvidencePredicate, facts map[string]nex.VerifiedEvidenceFact) (bool, string) {
	return v3.EvaluateV3EvidencePredicate(p, facts)
}

func jsonRawEqual(a, b any) bool { return v3.JsonRawEqual(a, b) }
