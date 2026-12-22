package swarm

import "github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"

// The reservation carries a detached copy for external cleanup. Before applying
// its result we recheck both the held enrollment and the live record identity.
type memberTeardownReservation struct {
	ls       *liveSwarm
	lease    *lifecycle.EnrollmentLease
	observed *MemberRecord
}

func (ls *liveSwarm) reserveMemberTeardownLocked(name string) (*memberTeardownReservation, error) {
	member := ls.aggregate.Member(name)
	lease, err := ls.aggregate.ReserveEnrollment(name, member)
	if err != nil {
		return nil, err
	}
	return &memberTeardownReservation{ls: ls, lease: lease, observed: member}, nil
}

func (r *memberTeardownReservation) matchesLocked() bool {
	if r == nil || !r.ls.aggregate.Hydrated() {
		return false
	}
	member := r.ls.aggregate.Member(r.observed.Name)
	return r.ls.aggregate.MatchesEnrollment(r.lease, member)
}

func (r *memberTeardownReservation) release() {
	if r != nil {
		r.ls.mu.Lock()
		r.ls.aggregate.ReleaseEnrollment(r.lease)
		r.ls.mu.Unlock()
	}
}
