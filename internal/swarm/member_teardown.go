package swarm

import "fmt"

// memberTeardownReservation protects a name/path until all observed-identity
// cleanup completes. Replacements cannot publish while this reservation exists.
type memberTeardownReservation struct {
	ls       *liveSwarm
	name     string
	original *MemberRecord
	observed *MemberRecord
}

func (ls *liveSwarm) reserveMemberTeardownLocked(name string) (*memberTeardownReservation, error) {
	if ls.memberTeardowns[name] != nil {
		return nil, fmt.Errorf("member @%s teardown already in progress", name)
	}
	member := ls.state.Members[name]
	if member == nil {
		return nil, fmt.Errorf("member @%s not found", name)
	}
	if ls.memberTeardowns == nil {
		ls.memberTeardowns = make(map[string]*memberTeardownReservation)
	}
	r := &memberTeardownReservation{ls: ls, name: name, original: member, observed: cloneMember(member)}
	ls.memberTeardowns[name] = r
	return r, nil
}

func (r *memberTeardownReservation) matchesLocked() bool {
	if r == nil || r.ls.state == nil || r.ls.memberTeardowns[r.name] != r {
		return false
	}
	member := r.ls.state.Members[r.name]
	return member == r.original && member.ConversationID == r.observed.ConversationID && member.PublicID == r.observed.PublicID && member.CreatedAt.Equal(r.observed.CreatedAt)
}

func (r *memberTeardownReservation) release() {
	if r == nil {
		return
	}
	r.ls.mu.Lock()
	if r.ls.memberTeardowns[r.name] == r {
		delete(r.ls.memberTeardowns, r.name)
	}
	r.ls.mu.Unlock()
}
