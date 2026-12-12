package swarm

// editMemberFixtureLocked injects fixture state through the explicit load seam.
// Production member edits must use named lifecycle commands. Caller holds ls.mu.
func editMemberFixtureLocked(ls *liveSwarm, name string, edit func(*MemberRecord)) *MemberRecord {
	members := ls.aggregate.Members()
	edit(members[name])
	ls.aggregate.RestoreMembers(members)
	return ls.aggregate.Member(name)
}
