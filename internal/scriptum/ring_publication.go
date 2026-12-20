package scriptum

import (
	"sync"

	"github.com/WillBeebe/nexum/v3/nex"
)

// PrepareRing verifies the closed round and the independent Nexum review of
// both artifact bodies. The caller must pin the plan, revision and coordinator
// result hash independently and hold the write lease during Materialize.
func PrepareRing(p RingPlan, base, revision string, sub Submission, h nex.TaskHandoffV3, resultHash string) (*Publication, error) {
	view, err := ReplayRing(p, base, revision, sub)
	if err != nil {
		return nil, err
	}
	pins := plan{TaskID: p.TaskID, Generation: p.Generation, Writers: p.Writers}
	if err := verifyApproval(pins, p.Witness.ID(), sub, h, resultHash); err != nil {
		return nil, err
	}
	return &Publication{mu: new(sync.Mutex), landed: new(bool), path: p.Path, base: base, text: view.Text, generation: p.Generation}, nil
}
