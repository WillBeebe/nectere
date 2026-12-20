package custody

import "maps"

// --- Public Fari-Checked Custody Operations ---

// OpenLocalThreshold runs the checked Fari 4 openLocalThreshold ceremony
// (refineParams -> beginSetup -> finishSetup) with provider gate enforcement
// and idempotent receipt lookup.
func (h *Host) OpenLocalThreshold(scope *ScopeRef, req LocalThresholdOpenRequest, op OperationContext) (*LocalThresholdOpenResult, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return nil, ErrScopeNotFound
	}
	if err := validateOpContext(op); err != nil {
		return nil, err
	}
	if raw, hit, err := h.lookupReceipt(scope.scopeID, op, opOpenThreshold); err != nil {
		return nil, err
	} else if hit {
		cp := *(raw.(*LocalThresholdOpenResult))
		cp.Leases = maps.Clone(cp.Leases)
		cp.FromReceipt = true
		return &cp, nil
	}
	if req.Bits < 0 || req.Threshold < 0 || req.Total < 0 {
		return nil, ErrInvalidParams
	}

	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err != nil {
		h.mu.Unlock()
		return nil, err
	}
	if sc.privacy != PrivacyThresholdPaillier || !sc.localCustody {
		h.mu.Unlock()
		return nil, ErrPinMismatch
	}
	mode, providerID := sc.runtimeMode, sc.providerID
	h.mu.Unlock()

	if _, err := h.CheckProviderReadiness(providerID, ProviderRequirement{
		Privacy:      PrivacyThresholdPaillier,
		LocalCustody: true,
		ModulusBits:  req.Bits,
		Threshold:    req.Threshold,
		Total:        req.Total,
		RuntimeMode:  mode,
	}); err != nil {
		return nil, err
	}

	actors := append([]string(nil), req.Authorities...)
	pBegin, pBeginSlot, err := h.mintCommitPermit(scope.scopeID, &permitData{op: opBeginSetup, callerID: op.CallerID, providerID: providerID, actors: actors})
	if err != nil {
		return nil, err
	}
	defer h.revokePermitSlot(scope.scopeID, pBeginSlot)

	pFinishData := &permitData{op: opFinishSetup, recordOp: opOpenThreshold, callerID: op.CallerID, providerID: providerID, actors: actors, opCtx: op}
	pFinish, pFinishSlot, err := h.mintCommitPermit(scope.scopeID, pFinishData)
	if err != nil {
		return nil, err
	}
	defer h.revokePermitSlot(scope.scopeID, pFinishSlot)

	res, err := h.driver.OpenLocalThreshold(uint64(req.Bits), uint64(req.Threshold), uint64(req.Total), pBegin, pFinish)
	if err != nil {
		return nil, err
	}
	if cf, isErr := res.errValue(); isErr {
		return nil, h.takeCleanFailure(cf)
	}
	bHandle, ok := res.okValue()
	if !ok {
		return nil, ErrBackendErrorFallback
	}
	bScope, bSlot, bGen, _ := bHandle.handleMeta()
	return &LocalThresholdOpenResult{
		PublicBundle: pFinishData.outBundle,
		Bundle:       BundleRef{handleRef{scopeID: bScope, slotID: bSlot, gen: bGen, kind: custodyKindPublicBundle}},
		Leases:       pFinishData.outLeases,
	}, nil
}

// BeginLocalThreshold starts a Fari-checked dealer setup obligation and returns
// a linear DealerRef that must be consumed by FinishLocalThreshold or AbortLocalThreshold.
func (h *Host) BeginLocalThreshold(scope *ScopeRef, req LocalThresholdOpenRequest, op OperationContext) (DealerRef, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return DealerRef{}, ErrScopeNotFound
	}
	if req.Bits < 0 || req.Threshold < 0 || req.Total < 0 {
		return DealerRef{}, ErrInvalidParams
	}
	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err != nil {
		h.mu.Unlock()
		return DealerRef{}, err
	}
	if sc.privacy != PrivacyThresholdPaillier || !sc.localCustody {
		h.mu.Unlock()
		return DealerRef{}, ErrPinMismatch
	}
	mode, providerID := sc.runtimeMode, sc.providerID
	h.mu.Unlock()

	if _, err := h.CheckProviderReadiness(providerID, ProviderRequirement{
		Privacy:      PrivacyThresholdPaillier,
		LocalCustody: true,
		ModulusBits:  req.Bits,
		Threshold:    req.Threshold,
		Total:        req.Total,
		RuntimeMode:  mode,
	}); err != nil {
		return DealerRef{}, err
	}

	pBegin, pBeginSlot, err := h.mintCommitPermit(scope.scopeID, &permitData{op: opBeginSetup, callerID: op.CallerID, providerID: providerID, actors: append([]string(nil), req.Authorities...)})
	if err != nil {
		return DealerRef{}, err
	}
	defer h.revokePermitSlot(scope.scopeID, pBeginSlot)

	res, err := h.driver.BeginLocalThreshold(uint64(req.Bits), uint64(req.Threshold), uint64(req.Total), pBegin)
	if err != nil {
		return DealerRef{}, err
	}
	if cf, isErr := res.errValue(); isErr {
		return DealerRef{}, h.takeCleanFailure(cf)
	}
	ds, ok := res.okValue()
	if !ok {
		return DealerRef{}, ErrBackendErrorFallback
	}
	sID, slID, gen, _ := ds.handleMeta()
	return DealerRef{handleRef{scopeID: sID, slotID: slID, gen: gen, kind: custodyKindDealerSecret}}, nil
}

// FinishLocalThreshold linearly consumes dealer and distributes per-authority leases.
func (h *Host) FinishLocalThreshold(scope *ScopeRef, dealer DealerRef, actors []string, op OperationContext) (*LocalThresholdOpenResult, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return nil, ErrScopeNotFound
	}
	if err := validateOpContext(op); err != nil {
		return nil, err
	}
	if raw, hit, err := h.lookupReceipt(scope.scopeID, op, opFinishSetup); err != nil {
		return nil, err
	} else if hit {
		cp := *(raw.(*LocalThresholdOpenResult))
		cp.Leases = maps.Clone(cp.Leases)
		cp.FromReceipt = true
		return &cp, nil
	}
	if dealer.scopeID != scope.scopeID {
		return nil, ErrHandleScopeMismatch
	}
	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err != nil {
		h.mu.Unlock()
		return nil, err
	}
	if sc.privacy != PrivacyThresholdPaillier || !sc.localCustody {
		h.mu.Unlock()
		return nil, ErrPinMismatch
	}
	h.mu.Unlock()
	ds, err := mintDealerSecretHandle(dealer.scopeID, dealer.slotID, dealer.gen)
	if err != nil {
		return nil, ErrStaleHandle
	}
	pFinishData := &permitData{op: opFinishSetup, recordOp: opFinishSetup, callerID: op.CallerID, actors: append([]string(nil), actors...), opCtx: op}
	pFinish, pFinishSlot, err := h.mintCommitPermit(scope.scopeID, pFinishData)
	if err != nil {
		return nil, err
	}
	defer h.revokePermitSlot(scope.scopeID, pFinishSlot)

	res, err := h.driver.FinishLocalThreshold(ds, pFinish)
	if err != nil {
		return nil, err
	}
	if cf, isErr := res.errValue(); isErr {
		return nil, h.takeCleanFailure(cf)
	}
	bh, ok := res.okValue()
	if !ok {
		return nil, ErrBackendErrorFallback
	}
	bScope, bSlot, bGen, _ := bh.handleMeta()
	return &LocalThresholdOpenResult{
		PublicBundle: pFinishData.outBundle,
		Bundle:       BundleRef{handleRef{scopeID: bScope, slotID: bSlot, gen: bGen, kind: custodyKindPublicBundle}},
		Leases:       pFinishData.outLeases,
	}, nil
}

// AbortLocalThreshold linearly consumes dealer and wipes all undetached shares.
func (h *Host) AbortLocalThreshold(scope *ScopeRef, dealer DealerRef) error {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return ErrScopeNotFound
	}
	if dealer.scopeID != scope.scopeID {
		return ErrHandleScopeMismatch
	}
	ds, err := mintDealerSecretHandle(dealer.scopeID, dealer.slotID, dealer.gen)
	if err != nil {
		return ErrStaleHandle
	}
	_, err = h.driver.AbortLocalThreshold(ds)
	return err
}

// ContributeShare executes a Fari-checked share contribution, consuming lease's
// generation and returning either a fresh generation (gen+1) or closed state.
// Retries of already-committed operations return the recorded public partial receipt.
func (h *Host) ContributeShare(scope *ScopeRef, lease ShareLeaseRef, snap SnapshotRef, op OperationContext) (*ContributeResult, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return nil, ErrScopeNotFound
	}
	if err := validateOpContext(op); err != nil {
		return nil, err
	}
	if raw, hit, err := h.lookupReceipt(scope.scopeID, op, opContribute); err != nil {
		return nil, err
	} else if hit {
		cp := *(raw.(*ContributeResult))
		cp.FromReceipt = true
		return &cp, nil
	}
	if lease.scopeID != scope.scopeID || snap.scopeID != scope.scopeID {
		return nil, ErrHandleScopeMismatch
	}
	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err != nil {
		h.mu.Unlock()
		return nil, err
	}
	if sc.privacy != PrivacyThresholdPaillier || !sc.localCustody {
		h.mu.Unlock()
		return nil, ErrPinMismatch
	}
	h.mu.Unlock()
	leaseH, err := mintShareLeaseHandle(lease.scopeID, lease.slotID, lease.gen)
	if err != nil {
		return nil, ErrStaleHandle
	}
	snapH, err := mintCustodySnapshotHandle(snap.scopeID, snap.slotID, snap.gen)
	if err != nil {
		return nil, ErrStaleHandle
	}
	pData := &permitData{op: opContribute, callerID: op.CallerID, opCtx: op}
	pCommit, pSlot, err := h.mintCommitPermit(scope.scopeID, pData)
	if err != nil {
		return nil, err
	}
	defer h.revokePermitSlot(scope.scopeID, pSlot)

	nextH, err := h.driver.ContributeShare(leaseH, snapH, pCommit)
	if err != nil {
		return nil, err
	}
	nScope, nSlot, nGen, _ := nextH.handleMeta()
	out := &ContributeResult{
		Partial:     pData.outPartial,
		NextLease:   pData.outNextRef,
		NextRaw:     NextLeaseRef{handleRef{scopeID: nScope, slotID: nSlot, gen: nGen, kind: custodyKindNextLeaseOrClosed}},
		LeaseClosed: pData.outClosed,
		CleanError:  pData.outCleanErr,
	}
	if pData.outCleanErr != nil {
		return out, pData.outCleanErr
	}
	return out, nil
}

// CloseShareLease linearly closes a share lease (revoke, drain, wipe once).
func (h *Host) CloseShareLease(scope *ScopeRef, lease ShareLeaseRef) error {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return ErrScopeNotFound
	}
	if lease.scopeID != scope.scopeID {
		return ErrHandleScopeMismatch
	}
	lh, err := mintShareLeaseHandle(lease.scopeID, lease.slotID, lease.gen)
	if err != nil {
		return ErrStaleHandle
	}
	_, err = h.driver.CloseShareLease(lh)
	return err
}

// CloseNextShareLease linearly closes the NextLeaseOrClosed returned by ContributeShare.
func (h *Host) CloseNextShareLease(scope *ScopeRef, next NextLeaseRef) error {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return ErrScopeNotFound
	}
	if next.scopeID != scope.scopeID {
		return ErrHandleScopeMismatch
	}
	nh, err := mintNextLeaseOrClosedHandle(next.scopeID, next.slotID, next.gen)
	if err != nil {
		return ErrStaleHandle
	}
	_, err = h.driver.CloseNextShareLease(nh)
	return err
}

// VerifyBallotCiphertext runs Fari-checked ballot ciphertext verification.
func (h *Host) VerifyBallotCiphertext(scope *ScopeRef, bundle BundleRef, ctData any) (any, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return nil, ErrScopeNotFound
	}
	if bundle.scopeID != scope.scopeID {
		return nil, ErrHandleScopeMismatch
	}
	bh, err := mintPublicBundleHandle(bundle.scopeID, bundle.slotID, bundle.gen)
	if err != nil {
		return nil, ErrStaleHandle
	}
	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err != nil {
		h.mu.Unlock()
		return nil, err
	}
	if sc.privacy != PrivacyTwoPhaseSealed && sc.privacy != PrivacyThresholdPaillier {
		h.mu.Unlock()
		return nil, ErrPinMismatch
	}
	ctSlot := h.allocSlotIDLocked()
	sc.slots[ctSlot] = &slotEntry{slotID: ctSlot, scopeID: sc.id, kind: custodyKindCiphertext, gen: 1, state: slotLive, resource: ctData}
	h.mu.Unlock()
	defer h.revokePermitSlot(scope.scopeID, ctSlot)

	ctH, err := mintCiphertextHandle(scope.scopeID, ctSlot, 1)
	if err != nil {
		return nil, err
	}
	res, err := h.driver.VerifyBallotCiphertext(ctH, bh)
	if err != nil {
		return nil, err
	}
	if cf, isErr := res.errValue(); isErr {
		return nil, h.takeCleanFailure(cf)
	}
	outH, ok := res.okValue()
	if !ok {
		return nil, ErrBackendErrorFallback
	}
	_, outSlot, _, _ := outH.handleMeta()
	h.mu.Lock()
	var verified any
	if sc := h.scopes[scope.scopeID]; sc != nil {
		if sl := sc.slots[outSlot]; sl != nil {
			verified = sl.resource
			sl.state = slotConsumed
			sl.resource = nil
		}
	}
	h.mu.Unlock()
	return verified, nil
}

// VerifyThresholdPartial runs Fari-checked threshold partial proof verification.
func (h *Host) VerifyThresholdPartial(scope *ScopeRef, snap SnapshotRef, bundle BundleRef, proofData any) (ShareProofRef, any, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return ShareProofRef{}, nil, ErrScopeNotFound
	}
	if snap.scopeID != scope.scopeID || bundle.scopeID != scope.scopeID {
		return ShareProofRef{}, nil, ErrHandleScopeMismatch
	}
	snapH, err := mintCustodySnapshotHandle(snap.scopeID, snap.slotID, snap.gen)
	if err != nil {
		return ShareProofRef{}, nil, ErrStaleHandle
	}
	bh, err := mintPublicBundleHandle(bundle.scopeID, bundle.slotID, bundle.gen)
	if err != nil {
		return ShareProofRef{}, nil, ErrStaleHandle
	}
	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err != nil {
		h.mu.Unlock()
		return ShareProofRef{}, nil, err
	}
	if sc.privacy != PrivacyThresholdPaillier {
		h.mu.Unlock()
		return ShareProofRef{}, nil, ErrPinMismatch
	}
	pfSlot := h.allocSlotIDLocked()
	sc.slots[pfSlot] = &slotEntry{slotID: pfSlot, scopeID: sc.id, kind: custodyKindShareProof, gen: 1, state: slotLive, ballotEpoch: sc.ballotEpoch, resource: proofData}
	h.mu.Unlock()
	defer h.revokePermitSlot(scope.scopeID, pfSlot)

	pfH, err := mintShareProofHandle(scope.scopeID, pfSlot, 1)
	if err != nil {
		return ShareProofRef{}, nil, err
	}
	res, err := h.driver.VerifyThresholdPartial(pfH, snapH, bh)
	if err != nil {
		return ShareProofRef{}, nil, err
	}
	if cf, isErr := res.errValue(); isErr {
		return ShareProofRef{}, nil, h.takeCleanFailure(cf)
	}
	outH, ok := res.okValue()
	if !ok {
		return ShareProofRef{}, nil, ErrBackendErrorFallback
	}
	oScope, oSlot, oGen, _ := outH.handleMeta()
	h.mu.Lock()
	var verified any
	if sc := h.scopes[scope.scopeID]; sc != nil {
		if sl := sc.slots[oSlot]; sl != nil {
			verified = sl.resource
		}
	}
	h.mu.Unlock()
	return ShareProofRef{handleRef{scopeID: oScope, slotID: oSlot, gen: oGen, kind: custodyKindShareProof}}, verified, nil
}

// CombineAndReleaseThresholdTally runs combineTally -> verifyTally -> releaseTally
// through the Fari 4 checked driver, recording a zero-secret public terminal receipt.
func (h *Host) CombineAndReleaseThresholdTally(scope *ScopeRef, snap SnapshotRef, bundle BundleRef, audience string, op OperationContext) (*PublishedTallyResult, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return nil, ErrScopeNotFound
	}
	if err := validateOpContext(op); err != nil {
		return nil, err
	}
	if raw, hit, err := h.lookupReceipt(scope.scopeID, op, opReleaseTally); err != nil {
		return nil, err
	} else if hit {
		cp := *(raw.(*PublishedTallyResult))
		cp.FromReceipt = true
		return &cp, nil
	}
	if snap.scopeID != scope.scopeID || bundle.scopeID != scope.scopeID {
		return nil, ErrHandleScopeMismatch
	}
	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err != nil {
		h.mu.Unlock()
		return nil, err
	}
	if sc.privacy != PrivacyThresholdPaillier {
		h.mu.Unlock()
		return nil, ErrPinMismatch
	}
	h.mu.Unlock()
	snapH, err := mintCustodySnapshotHandle(snap.scopeID, snap.slotID, snap.gen)
	if err != nil {
		return nil, ErrStaleHandle
	}
	bh, err := mintPublicBundleHandle(bundle.scopeID, bundle.slotID, bundle.gen)
	if err != nil {
		return nil, ErrStaleHandle
	}

	pCombine, pCombineSlot, err := h.mintCommitPermit(scope.scopeID, &permitData{op: opCombineTally, callerID: op.CallerID})
	if err != nil {
		return nil, err
	}
	defer h.revokePermitSlot(scope.scopeID, pCombineSlot)

	rp, rpSlot, err := h.mintReleasePermit(scope.scopeID, &permitData{op: opReleaseTally, callerID: op.CallerID, audience: audience, opCtx: op})
	if err != nil {
		return nil, err
	}
	defer h.revokePermitSlot(scope.scopeID, rpSlot)

	res, err := h.driver.CombineAndReleaseThresholdTally(snapH, bh, pCombine, rp)
	if err != nil {
		return nil, err
	}
	if cf, isErr := res.errValue(); isErr {
		return nil, h.takeCleanFailure(cf)
	}
	pubH, ok := res.okValue()
	if !ok {
		return nil, ErrBackendErrorFallback
	}
	return h.extractPublishedTally(scope.scopeID, pubH)
}

// BeginSingleTallyKey runs Fari-checked single-authority tally key setup
// (refineModulus -> beginTallyKey) with hard provider gate enforcement.
func (h *Host) BeginSingleTallyKey(scope *ScopeRef, bits int, op OperationContext) (TallyKeyRef, BundleRef, any, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return TallyKeyRef{}, BundleRef{}, nil, ErrScopeNotFound
	}
	if bits < 0 {
		return TallyKeyRef{}, BundleRef{}, nil, ErrInvalidParams
	}
	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err != nil {
		h.mu.Unlock()
		return TallyKeyRef{}, BundleRef{}, nil, err
	}
	if sc.privacy != PrivacyTwoPhaseSealed || !sc.localCustody {
		h.mu.Unlock()
		return TallyKeyRef{}, BundleRef{}, nil, ErrPinMismatch
	}
	mode, providerID := sc.runtimeMode, sc.providerID
	h.mu.Unlock()

	if _, err := h.CheckProviderReadiness(providerID, ProviderRequirement{
		Privacy:      PrivacyTwoPhaseSealed,
		LocalCustody: true,
		ModulusBits:  bits,
		RuntimeMode:  mode,
	}); err != nil {
		return TallyKeyRef{}, BundleRef{}, nil, err
	}

	pData := &permitData{op: opBeginTallyKey, callerID: op.CallerID, providerID: providerID}
	pBegin, pSlot, err := h.mintCommitPermit(scope.scopeID, pData)
	if err != nil {
		return TallyKeyRef{}, BundleRef{}, nil, err
	}
	defer h.revokePermitSlot(scope.scopeID, pSlot)

	res, err := h.driver.BeginSingleTallyKey(uint64(bits), pBegin)
	if err != nil {
		return TallyKeyRef{}, BundleRef{}, nil, err
	}
	if cf, isErr := res.errValue(); isErr {
		return TallyKeyRef{}, BundleRef{}, nil, h.takeCleanFailure(cf)
	}
	kl, ok := res.okValue()
	if !ok {
		return TallyKeyRef{}, BundleRef{}, nil, ErrBackendErrorFallback
	}
	sID, slID, gen, _ := kl.handleMeta()
	tkRef := TallyKeyRef{handleRef{scopeID: sID, slotID: slID, gen: gen, kind: custodyKindTallyKeyLease}}
	var bRef BundleRef
	if pData.outBundle != nil {
		bRef, err = h.RegisterPublicBundle(scope, pData.outBundle)
		if err != nil {
			_ = h.AbortSingleTallyKey(scope, tkRef)
			return TallyKeyRef{}, BundleRef{}, nil, err
		}
	}
	return tkRef, bRef, pData.outBundle, nil
}

// DecryptAndReleaseSingleTally runs decryptTally -> verifyTally -> releaseTally
// through the Fari 4 checked driver, consuming keyLease linearly and recording
// an idempotent public terminal receipt.
func (h *Host) DecryptAndReleaseSingleTally(scope *ScopeRef, keyLease TallyKeyRef, snap SnapshotRef, bundle BundleRef, audience string, op OperationContext) (*PublishedTallyResult, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return nil, ErrScopeNotFound
	}
	if err := validateOpContext(op); err != nil {
		return nil, err
	}
	if raw, hit, err := h.lookupReceipt(scope.scopeID, op, opReleaseTally); err != nil {
		return nil, err
	} else if hit {
		cp := *(raw.(*PublishedTallyResult))
		cp.FromReceipt = true
		return &cp, nil
	}
	if keyLease.scopeID != scope.scopeID || snap.scopeID != scope.scopeID || bundle.scopeID != scope.scopeID {
		return nil, ErrHandleScopeMismatch
	}
	h.mu.Lock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err != nil {
		h.mu.Unlock()
		return nil, err
	}
	if sc.privacy != PrivacyTwoPhaseSealed || !sc.localCustody {
		h.mu.Unlock()
		return nil, ErrPinMismatch
	}
	h.mu.Unlock()
	klH, err := mintTallyKeyLeaseHandle(keyLease.scopeID, keyLease.slotID, keyLease.gen)
	if err != nil {
		return nil, ErrStaleHandle
	}
	snapH, err := mintCustodySnapshotHandle(snap.scopeID, snap.slotID, snap.gen)
	if err != nil {
		return nil, ErrStaleHandle
	}
	bh, err := mintPublicBundleHandle(bundle.scopeID, bundle.slotID, bundle.gen)
	if err != nil {
		return nil, ErrStaleHandle
	}

	pDecrypt, pDecryptSlot, err := h.mintCommitPermit(scope.scopeID, &permitData{op: opDecryptTally, callerID: op.CallerID})
	if err != nil {
		return nil, err
	}
	defer h.revokePermitSlot(scope.scopeID, pDecryptSlot)

	rp, rpSlot, err := h.mintReleasePermit(scope.scopeID, &permitData{op: opReleaseTally, callerID: op.CallerID, audience: audience, opCtx: op})
	if err != nil {
		return nil, err
	}
	defer h.revokePermitSlot(scope.scopeID, rpSlot)

	res, err := h.driver.DecryptAndReleaseSingleTally(klH, snapH, bh, pDecrypt, rp)
	if err != nil {
		return nil, err
	}
	if cf, isErr := res.errValue(); isErr {
		return nil, h.takeCleanFailure(cf)
	}
	pubH, ok := res.okValue()
	if !ok {
		return nil, ErrBackendErrorFallback
	}
	return h.extractPublishedTally(scope.scopeID, pubH)
}

// AbortSingleTallyKey linearly consumes keyLease (revoke, drain, wipe once).
func (h *Host) AbortSingleTallyKey(scope *ScopeRef, keyLease TallyKeyRef) error {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return ErrScopeNotFound
	}
	if keyLease.scopeID != scope.scopeID {
		return ErrHandleScopeMismatch
	}
	klH, err := mintTallyKeyLeaseHandle(keyLease.scopeID, keyLease.slotID, keyLease.gen)
	if err != nil {
		return ErrStaleHandle
	}
	_, err = h.driver.AbortSingleTallyKey(klH)
	return err
}

func (h *Host) extractPublishedTally(scopeID uint64, pubH publishedTally) (*PublishedTallyResult, error) {
	_, pubSlot, _, ok := pubH.handleMeta()
	if !ok {
		return nil, ErrStaleHandle
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	sc := h.scopes[scopeID]
	if sc == nil {
		return nil, ErrScopeNotFound
	}
	sl := sc.slots[pubSlot]
	if sl == nil {
		return nil, ErrStaleHandle
	}
	out := &PublishedTallyResult{Published: sl.resource}
	sl.state = slotConsumed
	sl.resource = nil
	return out, nil
}
