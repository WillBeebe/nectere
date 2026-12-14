package fides

import (
	"bytes"
	"encoding/hex"
	"errors"

	"github.com/WillBeebe/nexum/v3/nex"
)

const attestationDomain = "fides/completeness-attestation/v1"

// AttestationPin is the verifier's independently obtained checkpoint for
// one inventory. Digest commits to the entire signed attestation.
type AttestationPin struct {
	AttestorID string `json:"attestor_id"`
	ScopeHash  string `json:"scope_hash"`
	Revision   uint64 `json:"revision"`
	Digest     string `json:"digest"`
}

// CompletenessAttestation binds an observer's scope and revision to the
// exact base standing replayed from that observer's retained receipts.
type CompletenessAttestation struct {
	Attestor       nex.Public `json:"attestor"`
	SubjectID      string     `json:"subject_id"`
	ScopeHash      string     `json:"scope_hash"`
	Revision       uint64     `json:"revision"`
	ReceiptSetRoot string     `json:"receipt_set_root"`
	Signature      []byte     `json:"signature"`
}

// Pin derives a checkpoint for the issuer to distribute independently.
func (a CompletenessAttestation) Pin() AttestationPin {
	return AttestationPin{a.Attestor.ID(), a.ScopeHash, a.Revision, nex.Hash(a)}
}

func canonicalHash(s string) bool {
	if len(s) != 64 {
		return false
	}
	b, err := hex.DecodeString(s)
	return err == nil && hex.EncodeToString(b) == s
}

func attestationPayload(s Standing, a CompletenessAttestation) any {
	a.Signature = nil
	return struct {
		Standing    Standing                `json:"standing"`
		Attestation CompletenessAttestation `json:"attestation"`
	}{s, a}
}

func signAttestation(s Standing, scopeHash string, revision uint64, attestor nex.Identity) (CompletenessAttestation, error) {
	pub, err := attestor.Public()
	if err != nil || pub.ID() == s.SubjectID || !canonicalHash(scopeHash) || revision == 0 {
		return CompletenessAttestation{}, errors.New("fides: invalid attestation inputs")
	}
	a := CompletenessAttestation{
		Attestor: pub, SubjectID: s.SubjectID, ScopeHash: scopeHash,
		Revision: revision, ReceiptSetRoot: s.ReceiptSetRoot,
	}
	a.Signature = nex.Sign(attestor, attestationDomain, attestationPayload(s, a))
	return a, nil
}

// Verify only against the canonical, pre-attestation standing returned by replay.
func verifyAttestation(s Standing, pin AttestationPin, a CompletenessAttestation, r Receipts) error {
	fail := errors.New("fides: invalid completeness attestation")
	if a.Attestor.Validate() != nil || a.Attestor.ID() == s.SubjectID ||
		!canonicalHash(a.ScopeHash) || a.Revision == 0 || pin != a.Pin() ||
		a.SubjectID != s.SubjectID || a.ReceiptSetRoot != s.ReceiptSetRoot ||
		nex.Verify(a.Attestor, attestationDomain, attestationPayload(s, a), a.Signature) != nil {
		return fail
	}
	// Changing an encryption key changes a Nexum public ID. Compare the
	// signing keys themselves to exclude aliases of every known participant.
	excluded := func(p nex.Public) bool {
		return bytes.Equal(p.Signing, a.Attestor.Signing)
	}
	if r.Plan != nil {
		for _, p := range r.Plan.Spec.Planners {
			if excluded(p) {
				return fail
			}
		}
	}
	for _, h := range r.Handoffs {
		if excluded(h.Task.Authority) {
			return fail
		}
		for _, p := range h.Protocol.Spec.Participants {
			if excluded(p) {
				return fail
			}
		}
	}
	for _, proof := range r.Appeals {
		for _, p := range proof.Accord.Spec.Participants {
			if excluded(p) {
				return fail
			}
		}
	}
	for _, b := range r.Bindings {
		if excluded(b.Principal) || excluded(b.Worker) {
			return fail
		}
	}
	return nil
}

// IssueAttestation replays the independent observer's retained inventory,
// then checks the proposed attestation against the same evidence before
// releasing it. The observer chooses the exact scope and monotone revision.
func IssueAttestation(pins Pins, receipts Receipts, scopeHash string, revision uint64, observer nex.Identity) (CompletenessAttestation, error) {
	if pins.Attestation != nil || receipts.Attestation != nil {
		return CompletenessAttestation{}, errors.New("fides: supply the original inventory to issue a checkpoint")
	}
	s, err := ComputeStanding(pins, receipts)
	if err != nil {
		return CompletenessAttestation{}, err
	}
	a, err := signAttestation(s, scopeHash, revision, observer)
	if err != nil {
		return CompletenessAttestation{}, err
	}
	pin := a.Pin()
	pins.Attestation = &pin
	receipts.Attestation = &a
	if _, err := ComputeStanding(pins, receipts); err != nil {
		return CompletenessAttestation{}, err
	}
	return a, nil
}
