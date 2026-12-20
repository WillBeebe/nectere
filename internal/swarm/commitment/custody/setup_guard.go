package custody

import (
	"strings"
	"sync"
)

// SetupGuard owns both undetached dealer shares and already-detached authority
// custodians during a provisional open until registry acceptance + scope bind
// succeed atomically. Aborting a SetupGuard never touches any existing gate.
type SetupGuard struct {
	mu        sync.Mutex
	host      *Host
	scope     *ScopeRef
	dealer    DealerResource
	detached  map[string]ShareCustodian
	tallyKey  TallyKeyResource
	committed bool
	aborted   bool
}

func (g *SetupGuard) String() string               { return custodyRedactedString }
func (g *SetupGuard) GoString() string             { return custodyRedactedString }
func (g *SetupGuard) MarshalText() ([]byte, error) { return nil, ErrHandleNotSerializable }
func (g *SetupGuard) MarshalJSON() ([]byte, error) { return nil, ErrHandleNotSerializable }

// NewSetupGuard creates a scoped setup guard bound to a live provisional scope.
func (h *Host) NewSetupGuard(scope *ScopeRef) (*SetupGuard, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return nil, ErrScopeNotFound
	}
	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err == nil && !sc.provisional {
		err = ErrScopeAlreadyBound
	}
	h.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &SetupGuard{
		host:     h,
		scope:    &ScopeRef{scopeID: scope.scopeID},
		detached: make(map[string]ShareCustodian),
	}, nil
}

// AttachDealer registers an active dealer so Close/Abort wipes all undetached shares.
func (g *SetupGuard) AttachDealer(dealer DealerResource) error {
	if g == nil || dealer == nil {
		return ErrInvalidParams
	}
	g.mu.Lock()
	if g.committed || g.aborted || g.dealer != nil {
		g.mu.Unlock()
		dealer.Abort()
		return ErrSetupGuardClosed
	}
	g.dealer = dealer
	g.mu.Unlock()
	return nil
}

// DetachShare detaches actor's share from the attached dealer outside locks
// and registers it under the guard so failure at any later step wipes it.
func (g *SetupGuard) DetachShare(actor string) (ShareCustodian, error) {
	if g == nil {
		return nil, ErrSetupGuardClosed
	}
	actor = strings.TrimSpace(actor)
	if actor == "" {
		return nil, ErrInvalidParams
	}
	g.mu.Lock()
	if g.committed || g.aborted {
		g.mu.Unlock()
		return nil, ErrSetupGuardClosed
	}
	dealer := g.dealer
	g.mu.Unlock()
	if dealer == nil {
		return nil, ErrMissingBackend
	}
	cust, err := dealer.DetachShare(actor)
	if err != nil {
		return nil, err
	}
	if cust == nil {
		return nil, ErrMissingBackend
	}
	if err := g.TrackDetached(actor, cust); err != nil {
		return nil, err
	}
	return cust, nil
}

// TrackDetached registers an already-detached custodian under the guard. If the
// guard is closed/aborted or actor is duplicate, cust is wiped synchronously.
func (g *SetupGuard) TrackDetached(actor string, cust ShareCustodian) error {
	if g == nil || cust == nil {
		if cust != nil {
			cust.Wipe()
		}
		return ErrSetupGuardClosed
	}
	actor = strings.TrimSpace(actor)
	if actor == "" {
		cust.Wipe()
		return ErrInvalidParams
	}
	g.mu.Lock()
	if g.committed || g.aborted {
		g.mu.Unlock()
		cust.Wipe()
		return ErrSetupGuardClosed
	}
	if _, dup := g.detached[actor]; dup {
		g.mu.Unlock()
		cust.Wipe()
		return ErrInvalidParams
	}
	g.detached[actor] = cust
	g.mu.Unlock()
	return nil
}

// AttachTallyKey registers a single-authority tally key under the guard.
func (g *SetupGuard) AttachTallyKey(key TallyKeyResource) error {
	if g == nil || key == nil {
		return ErrInvalidParams
	}
	g.mu.Lock()
	if g.committed || g.aborted || g.tallyKey != nil {
		g.mu.Unlock()
		key.Wipe()
		return ErrSetupGuardClosed
	}
	g.tallyKey = key
	g.mu.Unlock()
	return nil
}

// Commit atomically hands off all detached custodians / tally key to acceptRegistry
// and binds the provisional scope to accordID. If an active gate already exists
// or acceptRegistry fails, no existing gate is modified and Close/Abort wipes
// ONLY this guard's undetached and detached resources.
func (g *SetupGuard) Commit(
	accordID string,
	acceptRegistry func(detached map[string]ShareCustodian) error,
) (map[string]ShareLeaseRef, TallyKeyRef, error) {
	if g == nil || g.host == nil || g.scope == nil {
		return nil, TallyKeyRef{}, ErrSetupGuardClosed
	}
	accordID = strings.TrimSpace(accordID)
	if accordID == "" {
		return nil, TallyKeyRef{}, ErrInvalidParams
	}

	g.mu.Lock()
	if g.committed || g.aborted {
		g.mu.Unlock()
		return nil, TallyKeyRef{}, ErrSetupGuardClosed
	}
	dealer := g.dealer
	tallyKey := g.tallyKey
	detachedCopy := make(map[string]ShareCustodian, len(g.detached))
	for k, v := range g.detached {
		detachedCopy[k] = v
	}
	g.mu.Unlock()

	if dealer != nil && dealer.Remaining() != 0 {
		return nil, TallyKeyRef{}, ErrSetupIncomplete
	}

	h := g.host
	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(g.scope.scopeID)
	if err != nil {
		h.mu.Unlock()
		return nil, TallyKeyRef{}, err
	}
	if !sc.provisional {
		h.mu.Unlock()
		return nil, TallyKeyRef{}, ErrScopeAlreadyBound
	}
	if (dealer != nil || len(detachedCopy) > 0) && (sc.privacy != PrivacyThresholdPaillier || !sc.localCustody) {
		h.mu.Unlock()
		return nil, TallyKeyRef{}, ErrPinMismatch
	}
	if tallyKey != nil && (sc.privacy != PrivacyTwoPhaseSealed || !sc.localCustody) {
		h.mu.Unlock()
		return nil, TallyKeyRef{}, ErrPinMismatch
	}
	gk := gateKey{swarmID: sc.swarmID, gateID: sc.gateID}
	if _, exists := h.activeGate[gk]; exists {
		h.mu.Unlock()
		return nil, TallyKeyRef{}, ErrGateAlreadyExists
	}
	wantProvider := sc.provider
	h.mu.Unlock()

	if !wantProvider.IsZero() {
		if dealer != nil && !dealer.ProviderIdentity().Equal(wantProvider) {
			return nil, TallyKeyRef{}, ErrProviderMismatch
		}
		for _, cust := range detachedCopy {
			if !cust.ProviderIdentity().Equal(wantProvider) {
				return nil, TallyKeyRef{}, ErrProviderMismatch
			}
		}
		if tallyKey != nil && !tallyKey.ProviderIdentity().Equal(wantProvider) {
			return nil, TallyKeyRef{}, ErrProviderMismatch
		}
	}

	// Invoke external registry acceptance OUTSIDE both guard and host locks.
	if acceptRegistry != nil {
		if err := acceptRegistry(detachedCopy); err != nil {
			return nil, TallyKeyRef{}, err
		}
	}

	// Final atomic visibility point: commit scope bind and register generation-1 handles.
	g.mu.Lock()
	if g.committed || g.aborted {
		g.mu.Unlock()
		return nil, TallyKeyRef{}, ErrSetupGuardClosed
	}
	h.mu.Lock()
	sc, err = h.lookupLiveScopeLocked(g.scope.scopeID)
	if err != nil {
		h.mu.Unlock()
		g.mu.Unlock()
		return nil, TallyKeyRef{}, err
	}
	if !sc.provisional {
		h.mu.Unlock()
		g.mu.Unlock()
		return nil, TallyKeyRef{}, ErrScopeAlreadyBound
	}
	if _, exists := h.activeGate[gk]; exists {
		h.mu.Unlock()
		g.mu.Unlock()
		return nil, TallyKeyRef{}, ErrGateAlreadyExists
	}

	leases := make(map[string]ShareLeaseRef, len(detachedCopy))
	for actor, cust := range detachedCopy {
		leases[actor] = h.mintShareLeaseSlotLocked(sc, actor, cust, 1)
	}

	var tkRef TallyKeyRef
	if tallyKey != nil {
		tk := tallyKey
		slotID := h.allocSlotIDLocked()
		sc.slots[slotID] = &slotEntry{
			slotID:   slotID,
			scopeID:  sc.id,
			kind:     custodyKindTallyKeyLease,
			gen:      1,
			state:    slotLive,
			linear:   true,
			provider: tk.ProviderIdentity(),
			resource: tk,
			wipeFn:   tk.Wipe,
		}
		tkRef = TallyKeyRef{handleRef{scopeID: sc.id, slotID: slotID, gen: 1, kind: custodyKindTallyKeyLease}}
	}

	sc.accordID = accordID
	sc.provisional = false
	sc.phase = PhaseVoting
	h.activeGate[gk] = sc.id

	g.committed = true
	g.dealer = nil
	g.detached = nil
	g.tallyKey = nil
	h.mu.Unlock()
	g.mu.Unlock()

	if dealer != nil {
		dealer.Abort()
	}
	return leases, tkRef, nil
}

// Abort idempotently wipes ALL undetached dealer shares AND ALL already-detached
// custodians owned by this guard, and revokes ONLY this guard's provisional scope.
// No-op after Commit succeeds.
func (g *SetupGuard) Abort() {
	if g == nil {
		return
	}
	g.mu.Lock()
	if g.committed || g.aborted {
		g.mu.Unlock()
		return
	}
	g.aborted = true
	dealer := g.dealer
	tallyKey := g.tallyKey
	detached := g.detached
	g.dealer = nil
	g.tallyKey = nil
	g.detached = nil
	h := g.host
	scope := g.scope
	g.mu.Unlock()

	if dealer != nil {
		dealer.Abort()
	}
	for _, cust := range detached {
		if cust != nil {
			cust.Wipe()
		}
	}
	if tallyKey != nil {
		tallyKey.Wipe()
	}
	if h != nil && scope != nil {
		_ = h.RevokeAndCloseScope(scope, CloseReasonSetupAborted)
	}
}

// Close is an alias for Abort suitable for defer guard.Close().
func (g *SetupGuard) Close() { g.Abort() }
