package fides

import (
	"errors"
	"fmt"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Appeal heads are matched independently of input order. Only verified
// terminal appeals over the subject's exact results can affect the standing.
func (s *Standing) observeAppeals(pins []AppealPin, proofs []nex.AppealProof, subject map[HandoffPin]bool) ([]string, error) {
	if len(pins) != len(proofs) {
		return nil, errors.New("fides: require one appeal proof for every appeal pin")
	}
	expected := make(map[string]nex.AppealCase, len(pins))
	disputed := make(map[HandoffPin]bool)
	for _, pin := range pins {
		h := HandoffPin{TaskID: pin.Case.TaskID, ResultHash: pin.Case.ResultHash}
		if !subject[h] {
			return nil, errors.New("fides: appeal does not concern a supplied subject handoff")
		}
		if _, ok := expected[pin.Head]; ok {
			return nil, errors.New("fides: duplicate appeal pin")
		}
		disputed[h] = true
		expected[pin.Head] = pin.Case
	}
	seen := make(map[string]bool)
	var heads []string
	for i, proof := range proofs {
		if proof.Accord.Outcome == nil || proof.Accord.Outcome.Head == "" {
			return nil, errors.New("fides: empty appeal proof")
		}
		head := proof.Accord.Outcome.Head
		c, ok := expected[head]
		if !ok {
			return nil, fmt.Errorf("fides: unexpected or repeated appeal %d", i+1)
		}
		delete(expected, head)
		decision, err := nex.VerifyAppeal(c, proof, head)
		if err != nil {
			return nil, fmt.Errorf("fides: invalid appeal %d", i+1)
		}
		view := decision.Accord
		if seen[view.AccordID] {
			return nil, errors.New("fides: conflicting heads for one appeal")
		}
		seen[view.AccordID] = true
		heads = append(heads, head)
		if len(decision.Dissents) > 0 {
			s.AppealsWithDissent++
		}
		switch view.Phase {
		case nex.AccordPhaseExpired:
			s.AppealsExpired++
		case nex.AccordPhaseDeadlocked:
			s.AppealsDeadlocked++
		case nex.AccordPhaseDecided:
			switch view.Outcome.WinningOptionID {
			case nex.AppealUphold:
				s.AppealsUpheld++
			case nex.AppealReject:
				s.AppealsRejected++
			case nex.AppealRemand:
				s.AppealsRemanded++
			default:
				return nil, errors.New("fides: unknown appeal verdict")
			}
		default:
			return nil, errors.New("fides: expected terminal appeal")
		}
	}
	s.Disputed = uint64(len(disputed))
	return heads, nil
}

// Nexum excludes the original participants. Also exclude a linked worker's
// durable principal and other execution keys disclosed for this subject.
func checkAppealIndependence(pins []AppealPin, bindings []IdentityBinding) error {
	if len(pins) == 0 || len(bindings) == 0 {
		return nil
	}
	linked := make(map[string]bool)
	for _, b := range bindings {
		linked[string(b.Principal.Signing)] = true
		linked[string(b.Worker.Signing)] = true
	}
	for _, p := range pins {
		if linked[string(p.Case.Resolver.Signing)] {
			return errors.New("fides: linked subject cannot resolve its own appeal")
		}
		for _, reviewer := range p.Case.Panel {
			if linked[string(reviewer.Identity.Signing)] {
				return errors.New("fides: linked subject cannot review its own appeal")
			}
		}
	}
	return nil
}
