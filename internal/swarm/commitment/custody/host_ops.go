package custody

import "fmt"

// cleanFailureResult wraps err into a custodyResult Err(cleanFailure) handle.
func cleanFailureResult[Ok any](h *Host, err error) (custodyResult[Ok, cleanFailure], error) {
	cf, mErr := h.recordCleanFailure(err)
	if mErr != nil {
		return custodyResult[Ok, cleanFailure]{}, mErr
	}
	return custodyErr[Ok, cleanFailure](cf), nil
}

func (h *Host) lookupLiveScopeLocked(scopeID uint64) (*custodyScope, error) {
	sc, ok := h.scopes[scopeID]
	if !ok || sc == nil {
		return nil, ErrScopeNotFound
	}
	if sc.revoked || sc.closed {
		return nil, ErrScopeRevoked
	}
	return sc, nil
}

func (h *Host) reserveLinearSlotLocked(sc *custodyScope, slotID, gen uint64, wantKind custodyKind) (*slotEntry, error) {
	sl := sc.slots[slotID]
	if sl == nil || sl.kind != wantKind || sl.gen != gen {
		return nil, ErrStaleHandle
	}
	if sl.state == slotReserved {
		return nil, ErrHandleInUse
	}
	if sl.state != slotLive {
		return nil, ErrStaleHandle
	}
	return sl, nil
}

func (h *Host) mintShareLeaseSlotLocked(sc *custodyScope, actor string, cust ShareCustodian, gen uint64) ShareLeaseRef {
	c := cust
	slotID := h.allocSlotIDLocked()
	sc.slots[slotID] = &slotEntry{
		slotID:   slotID,
		scopeID:  sc.id,
		kind:     custodyKindShareLease,
		gen:      gen,
		state:    slotLive,
		linear:   true,
		actor:    actor,
		provider: c.ProviderIdentity(),
		resource: c,
		wipeFn:   c.Wipe,
	}
	return ShareLeaseRef{handleRef{scopeID: sc.id, slotID: slotID, gen: gen, kind: custodyKindShareLease}}
}

// --- Closed 14-Method custodyHost Implementation (invoked exclusively by accord_gen.go) ---

func (h *Host) beginSetup(params custodyParams, permit commitPermit) (custodyResult[dealerSecret, cleanFailure], error) {
	scopeID, pSlot, pGen, ok := permit.handleMeta()
	if !ok {
		return custodyResult[dealerSecret, cleanFailure]{}, ErrStaleHandle
	}
	if h.backend.BeginSetup == nil {
		return cleanFailureResult[dealerSecret](h, ErrMissingBackend)
	}

	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scopeID)
	if err != nil {
		h.mu.Unlock()
		return custodyResult[dealerSecret, cleanFailure]{}, err
	}
	if sc.privacy != PrivacyThresholdPaillier || !sc.localCustody {
		h.mu.Unlock()
		return custodyResult[dealerSecret, cleanFailure]{}, ErrPinMismatch
	}
	pd, err := h.consumePermitLocked(sc, pSlot, pGen, custodyKindCommitPermit, opBeginSetup)
	if err != nil {
		h.mu.Unlock()
		return custodyResult[dealerSecret, cleanFailure]{}, err
	}
	req := SetupBackendRequest{
		SwarmID:     sc.swarmID,
		GateID:      sc.gateID,
		AccordID:    sc.accordID,
		ProviderID:  pd.providerID,
		Bits:        int(params.modulusBits()),
		Threshold:   int(params.threshold()),
		Total:       int(params.authorities()),
		Authorities: append([]string(nil), pd.actors...),
		Enforce:     sc.runtimeMode == ModeEnforce,
	}
	wantProvider := sc.provider
	sc.inflight++
	h.mu.Unlock()

	dealer, bErr := h.backend.BeginSetup(req)

	h.mu.Lock()
	staleOrErr := bErr != nil || dealer == nil || sc.revoked || sc.closed ||
		(!wantProvider.IsZero() && !dealer.ProviderIdentity().Equal(wantProvider))
	if staleOrErr {
		wasRevoked := sc.revoked || sc.closed
		mismatch := bErr == nil && dealer != nil && !wasRevoked && !wantProvider.IsZero() && !dealer.ProviderIdentity().Equal(wantProvider)
		h.mu.Unlock()
		if dealer != nil {
			dealer.Abort()
		}
		h.mu.Lock()
		h.releaseInflightLocked(sc, nil)
		h.mu.Unlock()
		if bErr != nil {
			return cleanFailureResult[dealerSecret](h, bErr)
		}
		if dealer == nil {
			return cleanFailureResult[dealerSecret](h, ErrMissingBackend)
		}
		if wasRevoked {
			return custodyResult[dealerSecret, cleanFailure]{}, ErrScopeRevoked
		}
		if mismatch {
			return cleanFailureResult[dealerSecret](h, ErrProviderMismatch)
		}
		return cleanFailureResult[dealerSecret](h, ErrBackendErrorFallback)
	}
	h.releaseInflightLocked(sc, nil)
	slotID := h.allocSlotIDLocked()
	sc.slots[slotID] = &slotEntry{
		slotID:   slotID,
		scopeID:  sc.id,
		kind:     custodyKindDealerSecret,
		gen:      1,
		state:    slotLive,
		linear:   true,
		provider: dealer.ProviderIdentity(),
		resource: dealer,
		wipeFn:   dealer.Abort,
	}
	sc.phase = PhaseSetup
	h.mu.Unlock()

	ds, err := mintDealerSecretHandle(scopeID, slotID, 1)
	if err != nil {
		return custodyResult[dealerSecret, cleanFailure]{}, err
	}
	return custodyOk[dealerSecret, cleanFailure](ds), nil
}

func (h *Host) finishSetup(secret dealerSecret, permit commitPermit) (custodyResult[publicBundle, cleanFailure], error) {
	scopeID, dSlot, dGen, ok := secret.handleMeta()
	if !ok {
		return custodyResult[publicBundle, cleanFailure]{}, ErrStaleHandle
	}
	pScope, pSlot, pGen, ok := permit.handleMeta()
	if !ok || pScope != scopeID {
		return custodyResult[publicBundle, cleanFailure]{}, ErrHandleScopeMismatch
	}

	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scopeID)
	if err != nil {
		h.mu.Unlock()
		return custodyResult[publicBundle, cleanFailure]{}, err
	}
	pd, err := h.consumePermitLocked(sc, pSlot, pGen, custodyKindCommitPermit, opFinishSetup)
	if err != nil {
		h.mu.Unlock()
		return custodyResult[publicBundle, cleanFailure]{}, err
	}
	sl, err := h.reserveLinearSlotLocked(sc, dSlot, dGen, custodyKindDealerSecret)
	if err != nil {
		h.mu.Unlock()
		return custodyResult[publicBundle, cleanFailure]{}, err
	}
	dealer, ok := sl.resource.(DealerResource)
	if !ok || dealer == nil {
		h.mu.Unlock()
		return custodyResult[publicBundle, cleanFailure]{}, ErrStaleHandle
	}
	wantProvider := sc.provider
	sl.state = slotReserved
	sl.inflight++
	sc.inflight++
	h.mu.Unlock()

	var (
		pubData    any
		custodians map[string]ShareCustodian
		bErr       error
	)
	if h.backend.FinishSetup != nil {
		pubData, custodians, bErr = h.backend.FinishSetup(dealer, append([]string(nil), pd.actors...))
	} else {
		pubData, bErr = dealer.PublicBundle()
		if bErr == nil {
			custodians = make(map[string]ShareCustodian, len(pd.actors))
			for _, actor := range pd.actors {
				c, dErr := dealer.DetachShare(actor)
				if dErr != nil {
					bErr = dErr
					break
				}
				custodians[actor] = c
			}
			if bErr == nil && dealer.Remaining() != 0 {
				bErr = ErrSetupIncomplete
			}
		}
	}
	wipeDetached := func() {
		for _, c := range custodians {
			if c != nil {
				c.Wipe()
			}
		}
	}

	h.mu.Lock()
	wasRevoked := sc.revoked || sc.closed || sl.state == slotRevoked
	providerMismatch := false
	if bErr == nil && !wasRevoked && !wantProvider.IsZero() {
		for _, c := range custodians {
			if c == nil || !c.ProviderIdentity().Equal(wantProvider) {
				providerMismatch = true
				break
			}
		}
	}
	sl.state = slotConsumed
	sl.resource = nil

	if bErr != nil || wasRevoked || providerMismatch {
		h.mu.Unlock()
		wipeDetached()
		sl.wipeOnceNow()
		h.mu.Lock()
		h.releaseInflightLocked(sc, sl)
		h.mu.Unlock()
		if bErr != nil {
			return cleanFailureResult[publicBundle](h, bErr)
		}
		if wasRevoked {
			return custodyResult[publicBundle, cleanFailure]{}, ErrScopeRevoked
		}
		return cleanFailureResult[publicBundle](h, ErrProviderMismatch)
	}
	h.releaseInflightLocked(sc, sl)

	leases := make(map[string]ShareLeaseRef, len(custodians))
	for actor, c := range custodians {
		leases[actor] = h.mintShareLeaseSlotLocked(sc, actor, c, 1)
	}
	bSlot := h.allocSlotIDLocked()
	sc.slots[bSlot] = &slotEntry{
		slotID:   bSlot,
		scopeID:  sc.id,
		kind:     custodyKindPublicBundle,
		gen:      1,
		state:    slotLive,
		provider: sc.provider,
		resource: pubData,
	}
	pd.outBundle = pubData
	pd.outLeases = leases
	if pd.recordOp != "" {
		h.recordReceiptLocked(sc, pd.opCtx, pd.recordOp, &LocalThresholdOpenResult{
			PublicBundle: pubData,
			Bundle:       BundleRef{handleRef{scopeID: sc.id, slotID: bSlot, gen: 1, kind: custodyKindPublicBundle}},
			Leases:       leases,
		})
	}
	h.mu.Unlock()

	sl.wipeOnceNow()
	bh, err := mintPublicBundleHandle(scopeID, bSlot, 1)
	if err != nil {
		return custodyResult[publicBundle, cleanFailure]{}, err
	}
	return custodyOk[publicBundle, cleanFailure](bh), nil
}

func (h *Host) abortSetup(secret dealerSecret) (cleanReceipt, error) {
	scopeID, dSlot, dGen, ok := secret.handleMeta()
	if !ok {
		return cleanReceipt{}, ErrStaleHandle
	}
	return h.revokeDrainWipeSlot(scopeID, dSlot, dGen, custodyKindDealerSecret)
}

func (h *Host) contribute(lease shareLease, snap custodySnapshot, permit commitPermit) (nextLeaseOrClosed, error) {
	scopeID, lSlot, lGen, ok := lease.handleMeta()
	if !ok {
		return nextLeaseOrClosed{}, ErrStaleHandle
	}
	sScope, sSlot, sGen, ok := snap.handleMeta()
	if !ok || sScope != scopeID {
		return nextLeaseOrClosed{}, ErrHandleScopeMismatch
	}
	pScope, pSlot, pGen, ok := permit.handleMeta()
	if !ok || pScope != scopeID {
		return nextLeaseOrClosed{}, ErrHandleScopeMismatch
	}

	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scopeID)
	if err != nil {
		h.mu.Unlock()
		return nextLeaseOrClosed{}, err
	}
	if sc.provisional {
		h.mu.Unlock()
		return nextLeaseOrClosed{}, ErrScopeNotBound
	}
	if sc.privacy != PrivacyThresholdPaillier || !sc.localCustody {
		h.mu.Unlock()
		return nextLeaseOrClosed{}, ErrPinMismatch
	}
	pd, err := h.consumePermitLocked(sc, pSlot, pGen, custodyKindCommitPermit, opContribute)
	if err != nil {
		h.mu.Unlock()
		return nextLeaseOrClosed{}, err
	}
	lEntry, err := h.reserveLinearSlotLocked(sc, lSlot, lGen, custodyKindShareLease)
	if err != nil {
		h.mu.Unlock()
		return nextLeaseOrClosed{}, err
	}
	if pd.callerID != "" && lEntry.actor != "" && pd.callerID != lEntry.actor {
		h.mu.Unlock()
		return nextLeaseOrClosed{}, ErrAuthorityMismatch
	}
	sEntry := sc.slots[sSlot]
	if sEntry == nil || sEntry.kind != custodyKindCustodySnapshot || sEntry.gen != sGen || sEntry.state != slotLive {
		h.mu.Unlock()
		return nextLeaseOrClosed{}, ErrStaleHandle
	}
	if sEntry.ballotEpoch != sc.ballotEpoch {
		h.mu.Unlock()
		return nextLeaseOrClosed{}, ErrStaleEpoch
	}
	if sc.aggregateDigest == "" || sEntry.aggregateDigest != sc.aggregateDigest {
		h.mu.Unlock()
		return nextLeaseOrClosed{}, ErrAggregateMismatch
	}
	cust, ok := lEntry.resource.(ShareCustodian)
	if !ok || cust == nil {
		h.mu.Unlock()
		return nextLeaseOrClosed{}, ErrStaleHandle
	}
	snapData := sEntry.resource
	snapEpoch := sc.ballotEpoch
	snapDigest := sc.aggregateDigest
	actor := lEntry.actor
	wantProvider := sc.provider
	lEntry.state = slotReserved
	lEntry.inflight++
	sc.inflight++
	h.mu.Unlock()

	var (
		partial  any
		reusable = true
		bErr     error
	)
	if !wantProvider.IsZero() && !cust.ProviderIdentity().Equal(wantProvider) {
		bErr = ErrProviderMismatch
		reusable = false
	} else if h.backend.Contribute != nil {
		partial, reusable, bErr = h.backend.Contribute(cust, snapData)
	} else {
		partial, bErr = cust.ComputePartial(snapData)
	}

	h.mu.Lock()
	wasRevoked := sc.revoked || sc.closed || lEntry.state == slotRevoked
	lEntry.state = slotConsumed
	lEntry.resource = nil

	if wasRevoked {
		h.mu.Unlock()
		lEntry.wipeOnceNow()
		h.mu.Lock()
		h.releaseInflightLocked(sc, lEntry)
		h.mu.Unlock()
		return nextLeaseOrClosed{}, ErrScopeRevoked
	}
	h.releaseInflightLocked(sc, lEntry)
	if sc.ballotEpoch != snapEpoch || sc.aggregateDigest != snapDigest {
		// Stale epoch completion: discard stale partial and mint fresh gen+1 lease
		// inside NextLeaseOrClosed while surfacing ErrStaleEpoch to the caller.
		lEntry.transferred = true
		freshRef := h.mintShareLeaseSlotLocked(sc, actor, cust, lGen+1)
		nextSlot := h.allocSlotIDLocked()
		sc.slots[nextSlot] = &slotEntry{
			slotID:   nextSlot,
			scopeID:  sc.id,
			kind:     custodyKindNextLeaseOrClosed,
			gen:      1,
			state:    slotLive,
			linear:   true,
			actor:    actor,
			resource: &nextLeaseState{leaseRef: freshRef, closed: false, cleanErr: ErrStaleEpoch},
		}
		pd.outNextRef = freshRef
		pd.outClosed = false
		pd.outCleanErr = ErrStaleEpoch
		h.mu.Unlock()
		return mintNextLeaseOrClosedHandle(scopeID, nextSlot, 1)
	}

	var nextRef ShareLeaseRef
	closed := !reusable
	if reusable {
		lEntry.transferred = true
		nextRef = h.mintShareLeaseSlotLocked(sc, actor, cust, lGen+1)
	}
	nextSlot := h.allocSlotIDLocked()
	sc.slots[nextSlot] = &slotEntry{
		slotID:   nextSlot,
		scopeID:  sc.id,
		kind:     custodyKindNextLeaseOrClosed,
		gen:      1,
		state:    slotLive,
		linear:   true,
		actor:    actor,
		resource: &nextLeaseState{leaseRef: nextRef, closed: closed, partial: partial, cleanErr: bErr},
	}
	pd.outPartial = partial
	pd.outNextRef = nextRef
	pd.outClosed = closed
	pd.outCleanErr = bErr
	if bErr == nil {
		h.recordReceiptLocked(sc, pd.opCtx, opContribute, &ContributeResult{
			Partial:     partial,
			NextLease:   nextRef,
			LeaseClosed: closed,
		})
	}
	h.mu.Unlock()

	if closed {
		lEntry.wipeOnceNow()
	}
	return mintNextLeaseOrClosedHandle(scopeID, nextSlot, 1)
}

func (h *Host) closeLease(lease shareLease) (cleanReceipt, error) {
	scopeID, lSlot, lGen, ok := lease.handleMeta()
	if !ok {
		return cleanReceipt{}, ErrStaleHandle
	}
	return h.revokeDrainWipeSlot(scopeID, lSlot, lGen, custodyKindShareLease)
}

func (h *Host) closeNextLease(next nextLeaseOrClosed) (cleanReceipt, error) {
	scopeID, nSlot, nGen, ok := next.handleMeta()
	if !ok {
		return cleanReceipt{}, ErrStaleHandle
	}
	h.mu.Lock()
	sc, ok := h.scopes[scopeID]
	if !ok || sc == nil {
		h.mu.Unlock()
		return cleanReceipt{}, ErrScopeNotFound
	}
	sl := sc.slots[nSlot]
	if sl == nil || sl.kind != custodyKindNextLeaseOrClosed || sl.gen != nGen || sl.state != slotLive {
		h.mu.Unlock()
		return cleanReceipt{}, ErrStaleHandle
	}
	ns, _ := sl.resource.(*nextLeaseState)
	sl.state = slotConsumed
	sl.resource = nil
	rSlot := h.allocSlotIDLocked()
	h.mu.Unlock()

	if ns != nil && !ns.closed && !ns.leaseRef.IsZero() {
		_, _ = h.revokeDrainWipeSlot(ns.leaseRef.scopeID, ns.leaseRef.slotID, ns.leaseRef.gen, custodyKindShareLease)
	}
	return mintCleanReceiptHandle(rSlot, 1)
}

func (h *Host) verifyCiphertext(ct ciphertext, bundle publicBundle) (custodyResult[ciphertext, cleanFailure], error) {
	scopeID, cSlot, cGen, ok := ct.handleMeta()
	if !ok {
		return custodyResult[ciphertext, cleanFailure]{}, ErrStaleHandle
	}
	bScope, bSlot, bGen, ok := bundle.handleMeta()
	if !ok || bScope != scopeID {
		return custodyResult[ciphertext, cleanFailure]{}, ErrHandleScopeMismatch
	}
	if h.backend.VerifyCiphertext == nil {
		return cleanFailureResult[ciphertext](h, ErrMissingBackend)
	}

	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scopeID)
	if err != nil {
		h.mu.Unlock()
		return custodyResult[ciphertext, cleanFailure]{}, err
	}
	if sc.privacy != PrivacyTwoPhaseSealed && sc.privacy != PrivacyThresholdPaillier {
		h.mu.Unlock()
		return custodyResult[ciphertext, cleanFailure]{}, ErrPinMismatch
	}
	cEntry, bEntry := sc.slots[cSlot], sc.slots[bSlot]
	if cEntry == nil || cEntry.kind != custodyKindCiphertext || cEntry.gen != cGen || cEntry.state != slotLive ||
		bEntry == nil || bEntry.kind != custodyKindPublicBundle || bEntry.gen != bGen || bEntry.state != slotLive {
		h.mu.Unlock()
		return custodyResult[ciphertext, cleanFailure]{}, ErrStaleHandle
	}
	ctData, bundleData := cEntry.resource, bEntry.resource
	sc.inflight++
	h.mu.Unlock()

	verified, vErr := h.backend.VerifyCiphertext(ctData, bundleData)

	h.mu.Lock()
	h.releaseInflightLocked(sc, nil)
	if vErr != nil {
		h.mu.Unlock()
		return cleanFailureResult[ciphertext](h, fmt.Errorf("%w: %v", ErrVerificationFailed, vErr))
	}
	if sc.revoked || sc.closed {
		h.mu.Unlock()
		return custodyResult[ciphertext, cleanFailure]{}, ErrScopeRevoked
	}
	outSlot := h.allocSlotIDLocked()
	sc.slots[outSlot] = &slotEntry{
		slotID:   outSlot,
		scopeID:  sc.id,
		kind:     custodyKindCiphertext,
		gen:      1,
		state:    slotLive,
		resource: verified,
	}
	h.mu.Unlock()

	outH, err := mintCiphertextHandle(scopeID, outSlot, 1)
	if err != nil {
		return custodyResult[ciphertext, cleanFailure]{}, err
	}
	return custodyOk[ciphertext, cleanFailure](outH), nil
}

func (h *Host) verifyShareProof(proof shareProof, snap custodySnapshot, bundle publicBundle) (custodyResult[shareProof, cleanFailure], error) {
	scopeID, pfSlot, pfGen, ok := proof.handleMeta()
	if !ok {
		return custodyResult[shareProof, cleanFailure]{}, ErrStaleHandle
	}
	sScope, sSlot, sGen, ok := snap.handleMeta()
	if !ok || sScope != scopeID {
		return custodyResult[shareProof, cleanFailure]{}, ErrHandleScopeMismatch
	}
	bScope, bSlot, bGen, ok := bundle.handleMeta()
	if !ok || bScope != scopeID {
		return custodyResult[shareProof, cleanFailure]{}, ErrHandleScopeMismatch
	}
	if h.backend.VerifyShareProof == nil {
		return cleanFailureResult[shareProof](h, ErrMissingBackend)
	}

	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scopeID)
	if err != nil {
		h.mu.Unlock()
		return custodyResult[shareProof, cleanFailure]{}, err
	}
	if sc.privacy != PrivacyThresholdPaillier {
		h.mu.Unlock()
		return custodyResult[shareProof, cleanFailure]{}, ErrPinMismatch
	}
	pfEntry, sEntry, bEntry := sc.slots[pfSlot], sc.slots[sSlot], sc.slots[bSlot]
	if pfEntry == nil || pfEntry.kind != custodyKindShareProof || pfEntry.gen != pfGen || pfEntry.state != slotLive ||
		sEntry == nil || sEntry.kind != custodyKindCustodySnapshot || sEntry.gen != sGen || sEntry.state != slotLive ||
		bEntry == nil || bEntry.kind != custodyKindPublicBundle || bEntry.gen != bGen || bEntry.state != slotLive {
		h.mu.Unlock()
		return custodyResult[shareProof, cleanFailure]{}, ErrStaleHandle
	}
	if sEntry.ballotEpoch != sc.ballotEpoch {
		h.mu.Unlock()
		return custodyResult[shareProof, cleanFailure]{}, ErrStaleEpoch
	}
	pfData, snapData, bundleData := pfEntry.resource, sEntry.resource, bEntry.resource
	snapEpoch := sc.ballotEpoch
	sc.inflight++
	h.mu.Unlock()

	verified, vErr := h.backend.VerifyShareProof(pfData, snapData, bundleData)

	h.mu.Lock()
	h.releaseInflightLocked(sc, nil)
	if vErr != nil {
		h.mu.Unlock()
		return cleanFailureResult[shareProof](h, fmt.Errorf("%w: %v", ErrVerificationFailed, vErr))
	}
	if sc.revoked || sc.closed {
		h.mu.Unlock()
		return custodyResult[shareProof, cleanFailure]{}, ErrScopeRevoked
	}
	if sc.ballotEpoch != snapEpoch {
		h.mu.Unlock()
		return custodyResult[shareProof, cleanFailure]{}, ErrStaleEpoch
	}
	outSlot := h.allocSlotIDLocked()
	sc.slots[outSlot] = &slotEntry{
		slotID:      outSlot,
		scopeID:     sc.id,
		kind:        custodyKindShareProof,
		gen:         1,
		state:       slotLive,
		ballotEpoch: snapEpoch,
		resource:    verified,
	}
	h.mu.Unlock()

	outH, err := mintShareProofHandle(scopeID, outSlot, 1)
	if err != nil {
		return custodyResult[shareProof, cleanFailure]{}, err
	}
	return custodyOk[shareProof, cleanFailure](outH), nil
}

func (h *Host) combineTally(snap custodySnapshot, bundle publicBundle, permit commitPermit) (custodyResult[plaintextTally, cleanFailure], error) {
	scopeID, sSlot, sGen, ok := snap.handleMeta()
	if !ok {
		return custodyResult[plaintextTally, cleanFailure]{}, ErrStaleHandle
	}
	bScope, bSlot, bGen, ok := bundle.handleMeta()
	if !ok || bScope != scopeID {
		return custodyResult[plaintextTally, cleanFailure]{}, ErrHandleScopeMismatch
	}
	pScope, pSlot, pGen, ok := permit.handleMeta()
	if !ok || pScope != scopeID {
		return custodyResult[plaintextTally, cleanFailure]{}, ErrHandleScopeMismatch
	}
	if h.backend.CombineTally == nil {
		return cleanFailureResult[plaintextTally](h, ErrMissingBackend)
	}

	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scopeID)
	if err != nil {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, err
	}
	if sc.provisional {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, ErrScopeNotBound
	}
	if sc.privacy != PrivacyThresholdPaillier {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, ErrPinMismatch
	}
	if _, err := h.consumePermitLocked(sc, pSlot, pGen, custodyKindCommitPermit, opCombineTally); err != nil {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, err
	}
	sEntry, bEntry := sc.slots[sSlot], sc.slots[bSlot]
	if sEntry == nil || sEntry.kind != custodyKindCustodySnapshot || sEntry.gen != sGen || sEntry.state != slotLive ||
		bEntry == nil || bEntry.kind != custodyKindPublicBundle || bEntry.gen != bGen || bEntry.state != slotLive {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, ErrStaleHandle
	}
	if sEntry.ballotEpoch != sc.ballotEpoch {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, ErrStaleEpoch
	}
	snapData, bundleData := sEntry.resource, bEntry.resource
	snapEpoch := sc.ballotEpoch
	sc.inflight++
	h.mu.Unlock()

	plain, bErr := h.backend.CombineTally(snapData, bundleData)

	h.mu.Lock()
	h.releaseInflightLocked(sc, nil)
	if bErr != nil {
		h.mu.Unlock()
		return cleanFailureResult[plaintextTally](h, bErr)
	}
	if sc.revoked || sc.closed {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, ErrScopeRevoked
	}
	if sc.ballotEpoch != snapEpoch {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, ErrStaleEpoch
	}
	ptSlot := h.allocSlotIDLocked()
	sc.slots[ptSlot] = &slotEntry{
		slotID:      ptSlot,
		scopeID:     sc.id,
		kind:        custodyKindPlaintextTally,
		gen:         1,
		state:       slotLive,
		linear:      true,
		ballotEpoch: snapEpoch,
		resource:    plain,
	}
	sc.phase = PhaseTallied
	h.mu.Unlock()

	ptH, err := mintPlaintextTallyHandle(scopeID, ptSlot, 1)
	if err != nil {
		return custodyResult[plaintextTally, cleanFailure]{}, err
	}
	return custodyOk[plaintextTally, cleanFailure](ptH), nil
}

func (h *Host) beginTallyKey(params custodyParams, permit commitPermit) (custodyResult[tallyKeyLease, cleanFailure], error) {
	scopeID, pSlot, pGen, ok := permit.handleMeta()
	if !ok {
		return custodyResult[tallyKeyLease, cleanFailure]{}, ErrStaleHandle
	}
	if h.backend.BeginTallyKey == nil {
		return cleanFailureResult[tallyKeyLease](h, ErrMissingBackend)
	}

	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scopeID)
	if err != nil {
		h.mu.Unlock()
		return custodyResult[tallyKeyLease, cleanFailure]{}, err
	}
	if sc.privacy != PrivacyTwoPhaseSealed || !sc.localCustody {
		h.mu.Unlock()
		return custodyResult[tallyKeyLease, cleanFailure]{}, ErrPinMismatch
	}
	pd, err := h.consumePermitLocked(sc, pSlot, pGen, custodyKindCommitPermit, opBeginTallyKey)
	if err != nil {
		h.mu.Unlock()
		return custodyResult[tallyKeyLease, cleanFailure]{}, err
	}
	req := SingleKeyBackendRequest{
		SwarmID:    sc.swarmID,
		GateID:     sc.gateID,
		AccordID:   sc.accordID,
		ProviderID: pd.providerID,
		Bits:       int(params.modulusBits()),
		Enforce:    sc.runtimeMode == ModeEnforce,
	}
	wantProvider := sc.provider
	sc.inflight++
	h.mu.Unlock()

	key, bErr := h.backend.BeginTallyKey(req)
	var pubData any
	if bErr == nil && key != nil {
		pubData, bErr = key.PublicBundle()
	}

	h.mu.Lock()
	staleOrErr := bErr != nil || key == nil || sc.revoked || sc.closed ||
		(!wantProvider.IsZero() && !key.ProviderIdentity().Equal(wantProvider))
	if staleOrErr {
		wasRevoked := sc.revoked || sc.closed
		mismatch := bErr == nil && key != nil && !wasRevoked && !wantProvider.IsZero() && !key.ProviderIdentity().Equal(wantProvider)
		h.mu.Unlock()
		if key != nil {
			key.Wipe()
		}
		h.mu.Lock()
		h.releaseInflightLocked(sc, nil)
		h.mu.Unlock()
		if bErr != nil {
			return cleanFailureResult[tallyKeyLease](h, bErr)
		}
		if key == nil {
			return cleanFailureResult[tallyKeyLease](h, ErrMissingBackend)
		}
		if wasRevoked {
			return custodyResult[tallyKeyLease, cleanFailure]{}, ErrScopeRevoked
		}
		if mismatch {
			return cleanFailureResult[tallyKeyLease](h, ErrProviderMismatch)
		}
		return cleanFailureResult[tallyKeyLease](h, ErrBackendErrorFallback)
	}
	h.releaseInflightLocked(sc, nil)
	slotID := h.allocSlotIDLocked()
	sc.slots[slotID] = &slotEntry{
		slotID:   slotID,
		scopeID:  sc.id,
		kind:     custodyKindTallyKeyLease,
		gen:      1,
		state:    slotLive,
		linear:   true,
		provider: key.ProviderIdentity(),
		resource: key,
		wipeFn:   key.Wipe,
	}
	pd.outBundle = pubData
	h.mu.Unlock()

	klH, err := mintTallyKeyLeaseHandle(scopeID, slotID, 1)
	if err != nil {
		return custodyResult[tallyKeyLease, cleanFailure]{}, err
	}
	return custodyOk[tallyKeyLease, cleanFailure](klH), nil
}

func (h *Host) decryptTally(lease tallyKeyLease, snap custodySnapshot, permit commitPermit) (custodyResult[plaintextTally, cleanFailure], error) {
	scopeID, kSlot, kGen, ok := lease.handleMeta()
	if !ok {
		return custodyResult[plaintextTally, cleanFailure]{}, ErrStaleHandle
	}
	sScope, sSlot, sGen, ok := snap.handleMeta()
	if !ok || sScope != scopeID {
		return custodyResult[plaintextTally, cleanFailure]{}, ErrHandleScopeMismatch
	}
	pScope, pSlot, pGen, ok := permit.handleMeta()
	if !ok || pScope != scopeID {
		return custodyResult[plaintextTally, cleanFailure]{}, ErrHandleScopeMismatch
	}

	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scopeID)
	if err != nil {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, err
	}
	if sc.provisional {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, ErrScopeNotBound
	}
	if sc.privacy != PrivacyTwoPhaseSealed || !sc.localCustody {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, ErrPinMismatch
	}
	if _, err := h.consumePermitLocked(sc, pSlot, pGen, custodyKindCommitPermit, opDecryptTally); err != nil {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, err
	}
	kEntry, err := h.reserveLinearSlotLocked(sc, kSlot, kGen, custodyKindTallyKeyLease)
	if err != nil {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, err
	}
	sEntry := sc.slots[sSlot]
	if sEntry == nil || sEntry.kind != custodyKindCustodySnapshot || sEntry.gen != sGen || sEntry.state != slotLive {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, ErrStaleHandle
	}
	if sEntry.ballotEpoch != sc.ballotEpoch {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, ErrStaleEpoch
	}
	key, ok := kEntry.resource.(TallyKeyResource)
	if !ok || key == nil {
		h.mu.Unlock()
		return custodyResult[plaintextTally, cleanFailure]{}, ErrStaleHandle
	}
	snapData := sEntry.resource
	snapEpoch := sc.ballotEpoch
	wantProvider := sc.provider
	kEntry.state = slotReserved
	kEntry.inflight++
	sc.inflight++
	h.mu.Unlock()

	var (
		plain any
		bErr  error
	)
	if !wantProvider.IsZero() && !key.ProviderIdentity().Equal(wantProvider) {
		bErr = ErrProviderMismatch
	} else if h.backend.DecryptTally != nil {
		plain, bErr = h.backend.DecryptTally(key, snapData)
	} else {
		plain, bErr = key.DecryptTally(snapData)
	}

	h.mu.Lock()
	wasRevoked := sc.revoked || sc.closed || kEntry.state == slotRevoked
	staleEpoch := sc.ballotEpoch != snapEpoch
	kEntry.state = slotConsumed
	kEntry.resource = nil
	if bErr != nil || wasRevoked || staleEpoch {
		h.mu.Unlock()
		kEntry.wipeOnceNow()
		h.mu.Lock()
		h.releaseInflightLocked(sc, kEntry)
		h.mu.Unlock()
		if bErr != nil {
			return cleanFailureResult[plaintextTally](h, bErr)
		}
		if wasRevoked {
			return custodyResult[plaintextTally, cleanFailure]{}, ErrScopeRevoked
		}
		return custodyResult[plaintextTally, cleanFailure]{}, ErrStaleEpoch
	}
	h.releaseInflightLocked(sc, kEntry)
	ptSlot := h.allocSlotIDLocked()
	sc.slots[ptSlot] = &slotEntry{
		slotID:      ptSlot,
		scopeID:     sc.id,
		kind:        custodyKindPlaintextTally,
		gen:         1,
		state:       slotLive,
		linear:      true,
		ballotEpoch: snapEpoch,
		resource:    plain,
	}
	sc.phase = PhaseTallied
	h.mu.Unlock()

	kEntry.wipeOnceNow()
	ptH, err := mintPlaintextTallyHandle(scopeID, ptSlot, 1)
	if err != nil {
		return custodyResult[plaintextTally, cleanFailure]{}, err
	}
	return custodyOk[plaintextTally, cleanFailure](ptH), nil
}

func (h *Host) abortTallyKey(lease tallyKeyLease) (cleanReceipt, error) {
	scopeID, kSlot, kGen, ok := lease.handleMeta()
	if !ok {
		return cleanReceipt{}, ErrStaleHandle
	}
	return h.revokeDrainWipeSlot(scopeID, kSlot, kGen, custodyKindTallyKeyLease)
}

func (h *Host) verifyTally(tally plaintextTally, bundle publicBundle) (custodyResult[verifiedTally, cleanFailure], error) {
	scopeID, tSlot, tGen, ok := tally.handleMeta()
	if !ok {
		return custodyResult[verifiedTally, cleanFailure]{}, ErrStaleHandle
	}
	bScope, bSlot, bGen, ok := bundle.handleMeta()
	if !ok || bScope != scopeID {
		return custodyResult[verifiedTally, cleanFailure]{}, ErrHandleScopeMismatch
	}
	if h.backend.VerifyTally == nil {
		return cleanFailureResult[verifiedTally](h, ErrMissingBackend)
	}

	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scopeID)
	if err != nil {
		h.mu.Unlock()
		return custodyResult[verifiedTally, cleanFailure]{}, err
	}
	tEntry, bEntry := sc.slots[tSlot], sc.slots[bSlot]
	if tEntry == nil || tEntry.kind != custodyKindPlaintextTally || tEntry.gen != tGen || tEntry.state != slotLive ||
		bEntry == nil || bEntry.kind != custodyKindPublicBundle || bEntry.gen != bGen || bEntry.state != slotLive {
		h.mu.Unlock()
		return custodyResult[verifiedTally, cleanFailure]{}, ErrStaleHandle
	}
	plainData, bundleData := tEntry.resource, bEntry.resource
	tEntry.state = slotConsumed
	tEntry.resource = nil
	sc.inflight++
	h.mu.Unlock()

	verified, vErr := h.backend.VerifyTally(plainData, bundleData)

	h.mu.Lock()
	h.releaseInflightLocked(sc, nil)
	if vErr != nil {
		h.mu.Unlock()
		return cleanFailureResult[verifiedTally](h, fmt.Errorf("%w: %v", ErrVerificationFailed, vErr))
	}
	if sc.revoked || sc.closed {
		h.mu.Unlock()
		return custodyResult[verifiedTally, cleanFailure]{}, ErrScopeRevoked
	}
	vtSlot := h.allocSlotIDLocked()
	sc.slots[vtSlot] = &slotEntry{
		slotID:   vtSlot,
		scopeID:  sc.id,
		kind:     custodyKindVerifiedTally,
		gen:      1,
		state:    slotLive,
		linear:   true,
		resource: verified,
	}
	h.mu.Unlock()

	vtH, err := mintVerifiedTallyHandle(scopeID, vtSlot, 1)
	if err != nil {
		return custodyResult[verifiedTally, cleanFailure]{}, err
	}
	return custodyOk[verifiedTally, cleanFailure](vtH), nil
}

func (h *Host) releaseTally(tally verifiedTally, permit releasePermit) (publishedTally, error) {
	scopeID, vSlot, vGen, ok := tally.handleMeta()
	if !ok {
		return publishedTally{}, ErrStaleHandle
	}
	pScope, pSlot, pGen, ok := permit.handleMeta()
	if !ok || pScope != scopeID {
		return publishedTally{}, ErrHandleScopeMismatch
	}

	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scopeID)
	if err != nil {
		h.mu.Unlock()
		return publishedTally{}, err
	}
	if sc.provisional {
		h.mu.Unlock()
		return publishedTally{}, ErrScopeNotBound
	}
	pd, err := h.consumePermitLocked(sc, pSlot, pGen, custodyKindReleasePermit, opReleaseTally)
	if err != nil {
		h.mu.Unlock()
		return publishedTally{}, err
	}
	vEntry := sc.slots[vSlot]
	if vEntry == nil || vEntry.kind != custodyKindVerifiedTally || vEntry.gen != vGen || vEntry.state != slotLive {
		h.mu.Unlock()
		return publishedTally{}, ErrStaleHandle
	}
	verifiedData := vEntry.resource
	vEntry.state = slotConsumed
	vEntry.resource = nil
	sc.inflight++
	h.mu.Unlock()

	var (
		published = verifiedData
		bErr      error
	)
	if h.backend.ReleaseTally != nil {
		published, bErr = h.backend.ReleaseTally(verifiedData, pd.audience)
	}

	h.mu.Lock()
	h.releaseInflightLocked(sc, nil)
	if bErr != nil {
		h.mu.Unlock()
		return publishedTally{}, bErr
	}
	if sc.revoked || sc.closed {
		h.mu.Unlock()
		return publishedTally{}, ErrScopeRevoked
	}
	pubSlot := h.allocSlotIDLocked()
	sc.slots[pubSlot] = &slotEntry{
		slotID:   pubSlot,
		scopeID:  sc.id,
		kind:     custodyKindPublishedTally,
		gen:      1,
		state:    slotLive,
		resource: published,
	}
	sc.phase = PhasePublished
	h.recordReceiptLocked(sc, pd.opCtx, opReleaseTally, &PublishedTallyResult{Published: published})
	h.mu.Unlock()

	return mintPublishedTallyHandle(scopeID, pubSlot, 1)
}

func (h *Host) revokeDrainWipeSlot(scopeID, slotID, gen uint64, wantKind custodyKind) (cleanReceipt, error) {
	h.mu.Lock()
	sc, ok := h.scopes[scopeID]
	if !ok || sc == nil {
		h.mu.Unlock()
		return cleanReceipt{}, ErrScopeNotFound
	}
	sl := sc.slots[slotID]
	if sl == nil || sl.kind != wantKind || sl.gen != gen || sl.state == slotConsumed || sl.state == slotWiped {
		h.mu.Unlock()
		return cleanReceipt{}, ErrStaleHandle
	}
	sl.state = slotRevoked
	var drained chan struct{}
	if sl.inflight > 0 {
		if sl.drained == nil {
			sl.drained = make(chan struct{})
		}
		drained = sl.drained
	}
	rSlot := h.allocSlotIDLocked()
	h.mu.Unlock()

	if drained != nil {
		<-drained
	}

	h.mu.Lock()
	transferred := sl.transferred
	h.mu.Unlock()

	if !transferred {
		sl.wipeOnceNow()
	}

	h.mu.Lock()
	sl.state = slotWiped
	sl.resource = nil
	h.mu.Unlock()

	return mintCleanReceiptHandle(rSlot, 1)
}
