package fides

import (
	"bytes"
	"errors"
	"slices"

	"github.com/WillBeebe/nexum/v3/nex"
)

const bindingPrincipalDomain = "fides/binding/principal/v1"
const bindingWorkerDomain = "fides/binding/worker/v1"

// IdentityBinding links an execution key to one durable principal for
// exactly one signed Nexum goal. Each party signs under a distinct domain.
type IdentityBinding struct {
	Principal          nex.Public `json:"principal"`
	Worker             nex.Public `json:"worker"`
	GoalID             string     `json:"goal_id"`
	PrincipalSignature []byte     `json:"principal_signature"`
	WorkerSignature    []byte     `json:"worker_signature"`
}

func (b IdentityBinding) unsigned() IdentityBinding {
	b.PrincipalSignature = nil
	b.WorkerSignature = nil
	return b
}

func (b IdentityBinding) validFields() bool {
	return canonicalHash(b.GoalID) && b.Principal.Validate() == nil && b.Worker.Validate() == nil &&
		!bytes.Equal(b.Principal.Signing, b.Worker.Signing)
}

// ProposeBinding signs the principal's half of a goal-specific link.
func ProposeBinding(principal nex.Identity, worker nex.Public, goalID string) (IdentityBinding, error) {
	p, err := principal.Public()
	if err != nil {
		return IdentityBinding{}, err
	}
	b := IdentityBinding{Principal: p, Worker: worker, GoalID: goalID}
	if !b.validFields() {
		return IdentityBinding{}, errors.New("fides: invalid binding fields")
	}
	b.PrincipalSignature = nex.Sign(principal, bindingPrincipalDomain, b.unsigned())
	return b, nil
}

// AcceptBinding checks the signed proposal before countersigning with the
// named worker key. The caller must approve the principal and goal first.
func AcceptBinding(b IdentityBinding, worker nex.Identity) (IdentityBinding, error) {
	p, err := worker.Public()
	if err != nil || !b.validFields() || p.ID() != b.Worker.ID() || len(b.WorkerSignature) != 0 ||
		nex.Verify(b.Principal, bindingPrincipalDomain, b.unsigned(), b.PrincipalSignature) != nil {
		return IdentityBinding{}, errors.New("fides: invalid binding proposal")
	}
	b.WorkerSignature = nex.Sign(worker, bindingWorkerDomain, b.unsigned())
	return b, nil
}

// VerifyBinding verifies both signatures. Attribution additionally requires
// the verifier's pinned digest and a matching verified handoff.
func VerifyBinding(b IdentityBinding) error {
	if !b.validFields() ||
		nex.Verify(b.Principal, bindingPrincipalDomain, b.unsigned(), b.PrincipalSignature) != nil ||
		nex.Verify(b.Worker, bindingWorkerDomain, b.unsigned(), b.WorkerSignature) != nil {
		return errors.New("fides: invalid binding")
	}
	return nil
}

// Build the entire set of linked signers before counting any handoff.
// A disclosed key from another goal cannot be an independent grader.
func verifyBindings(subject string, hashes []string, bindings []IdentityBinding, handoffs []nex.TaskHandoffV3) (map[HandoffPin]bool, []string, error) {
	fail := func() (map[HandoffPin]bool, []string, error) {
		return nil, nil, errors.New("fides: invalid binding set")
	}
	if len(hashes) != len(bindings) {
		return fail()
	}
	expected := map[string]bool{}
	for _, h := range hashes {
		if expected[h] {
			return fail()
		}
		expected[h] = true
	}
	type link struct{ goal, worker string }
	links := map[link]bool{}
	keys := map[string]bool{}
	workerKeys := map[string]string{}
	var canonical []string
	for _, b := range bindings {
		h := nex.Hash(b)
		if VerifyBinding(b) != nil || b.Principal.ID() != subject || !expected[h] {
			return fail()
		}
		delete(expected, h)
		k := link{b.GoalID, b.Worker.ID()}
		if _, ok := links[k]; ok {
			return fail()
		}
		if id, ok := workerKeys[string(b.Worker.Signing)]; ok && id != b.Worker.ID() {
			return fail()
		}
		workerKeys[string(b.Worker.Signing)] = b.Worker.ID()
		links[k] = false
		keys[string(b.Principal.Signing)] = true
		keys[string(b.Worker.Signing)] = true
		canonical = append(canonical, h)
	}
	pins := map[HandoffPin]bool{}
	for _, h := range handoffs {
		k := link{h.Task.GoalID, h.Result.Lease.WorkerID}
		if _, linked := links[k]; linked {
			links[k] = true
		} else if k.worker != subject {
			continue
		}
		if len(bindings) > 0 {
			if keys[string(h.Task.Authority.Signing)] {
				return fail()
			}
			linked := make(map[string]bool)
			for _, p := range h.Spec.Participants {
				linked[p.ID()] = keys[string(p.Signing)]
			}
			if linked[h.Terminal.AuthorityID] {
				return fail()
			}
			for _, st := range h.Transcript.Stages {
				for _, rev := range st.Reviews {
					if linked[rev.ReviewerID] {
						return fail()
					}
				}
				if st.Speculative != nil {
					if st.Speculative.Winner != nil && linked[st.Speculative.Winner.DeciderID] {
						return fail()
					}
					for _, pr := range st.Speculative.Pruned {
						if linked[pr.DeciderID] {
							return fail()
						}
					}
				}
			}
			for _, tr := range h.Transcript.Transitions {
				if linked[tr.DeciderID] {
					return fail()
				}
			}
		}
		pins[HandoffPin{TaskID: h.Claim.TaskID, ResultHash: nex.Hash(h.Result)}] = true
	}
	for _, used := range links {
		if !used {
			return fail()
		}
	}
	slices.Sort(canonical)
	return pins, canonical, nil
}
