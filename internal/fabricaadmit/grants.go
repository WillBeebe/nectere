package fabricaadmit

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/WillBeebe/fabrica"
)

// request binds scoped worker profiles to the exact spec used for the Nexum
// claim. Direct Fabrica callers verify their job digests before admission.
func (in ReserveInput) request() (fabrica.ReserveRequest, error) {
	if err := in.Lease.validate(); err != nil {
		return fabrica.ReserveRequest{}, err
	}
	if (in.Spec == nil) == (in.Request == nil) {
		return fabrica.ReserveRequest{}, errors.New("fabricaadmit: specify exactly one of Spec or Request")
	}
	reqID := RequestIDForLease(in.Lease)
	if in.Spec != nil {
		spec := in.Spec.Clone()
		req, err := ReserveRequestFromSpec(in.Owner, reqID, spec, in.TTL, in.Priority, in.Preemptible, in.MaxBudget, in.AllowedMachines, in.RequiredLabels)
		if err != nil {
			return fabrica.ReserveRequest{}, err
		}
		if spec.WorkspaceScopes != nil && spec.Digest(spec.Workspace) != in.Lease.GrantDigest {
			return fabrica.ReserveRequest{}, ErrBindingMismatch
		}
		return req, nil
	}
	req := *in.Request
	if cloner, ok := any(req).(interface{ Clone() fabrica.ReserveRequest }); ok {
		req = cloner.Clone()
	}
	if req.RequestID != "" && req.RequestID != reqID {
		return fabrica.ReserveRequest{}, fmt.Errorf("%w: request_id must match deterministic lease digest", fabrica.ErrRequestConflict)
	}
	req.RequestID = reqID
	if req.Owner == "" {
		req.Owner = in.Owner
	}
	return req, nil
}

// Execution grants are optional in capacity-only builds. A strict grant is
// identified by the digest of Fabrica's normalized policy, including deny-all.
func grantsDigest(v any) (string, error) {
	reader, ok := v.(interface{ GrantsJSON() ([]byte, error) })
	if !ok {
		return "", nil
	}
	raw, err := reader.GrantsJSON()
	if err != nil || raw == nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func admittedGrants(req fabrica.ReserveRequest, res fabrica.Reservation) (string, error) {
	want, err := grantsDigest(req)
	if err != nil {
		return "", err
	}
	got, err := grantsDigest(res)
	if err != nil || got != want || res.RequestID != req.RequestID {
		return "", ErrBindingMismatch
	}
	return got, nil
}

func (b LeaseBinding) matches(r fabrica.Reservation) bool {
	digest, err := grantsDigest(r)
	return err == nil && b.GrantsSHA256 == digest && b.ReservationID == r.ID &&
		b.FenceToken == r.FenceToken && b.RequestID == r.RequestID && b.RequestID == RequestIDForLease(b.Lease)
}

func (pl *persistedLedger) replayBinding(s *fabrica.Scheduler, r fabrica.Reservation, ref LeaseRef) (LeaseBinding, error) {
	b, ok := pl.Bindings[r.ID]
	if !ok || b.Lease != ref || !b.matches(r) {
		return LeaseBinding{}, ErrBindingMismatch
	}
	// Fabrica retains terminal reservations for idempotency. Their old unit
	// and device grants must never be returned as runnable credentials.
	if _, err := s.CheckCurrent(r.ID, r.FenceToken); err != nil {
		return LeaseBinding{}, err
	}
	if b.Status != fabrica.StatusActive {
		return LeaseBinding{}, ErrBindingMismatch
	}
	return b, nil
}

// Capacity evidence is also sent to remote peers. Project the public fields
// explicitly to keep host control policies and other tenants' execution
// grants, model call IDs and usage out of replies and transcripts.
func capacityStatus(m fabrica.MachineStatus) fabrica.MachineStatus {
	return fabrica.MachineStatus{
		ID: m.ID, Labels: m.Labels, Cordoned: m.Cordoned,
		CPUMilliTotal: m.CPUMilliTotal, CPUMilliUsed: m.CPUMilliUsed, CPUMilliFree: m.CPUMilliFree,
		MemoryMiBTotal: m.MemoryMiBTotal, MemoryMiBUsed: m.MemoryMiBUsed, MemoryMiBFree: m.MemoryMiBFree,
		Accelerators: m.Accelerators, ActiveReservations: m.ActiveReservations,
	}
}

func capacityVictims(victims []fabrica.Reservation) []fabrica.Reservation {
	for i, r := range victims {
		victims[i] = fabrica.Reservation{
			ID: r.ID, RequestID: r.RequestID, FenceToken: r.FenceToken, GroupID: r.GroupID,
			Owner: r.Owner, MachineID: r.MachineID, CPUMilli: r.CPUMilli, MemoryMiB: r.MemoryMiB,
			Accelerators: r.Accelerators, CreatedAt: r.CreatedAt, ExpiresAt: r.ExpiresAt,
			ReleasedAt: r.ReleasedAt, PreemptedAt: r.PreemptedAt, PreemptedBy: r.PreemptedBy,
			DurationSeconds: r.DurationSeconds, MaxBudget: r.MaxBudget, Priority: r.Priority,
			Preemptible: r.Preemptible, Cost: r.Cost, FinalCost: r.FinalCost, Refunded: r.Refunded,
			Packing: r.Packing, Status: r.Status, Replayed: r.Replayed,
		}
	}
	return victims
}
