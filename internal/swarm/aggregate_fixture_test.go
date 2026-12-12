package swarm

import "fmt"

// mutateTaskForTest is for deliberate fixture corruption/backdating only. The
// caller holds ls.mu; production code must use a named lifecycle command.
func mutateTaskForTest(ls *liveSwarm, name string, mutate func(*TaskRecord)) *TaskRecord {
	tasks := ls.aggregate.Tasks()
	task := tasks[name]
	if task == nil {
		panic(fmt.Sprintf("test task %q missing from aggregate", name))
	}
	mutate(task)
	ls.aggregate.RestoreTasks(tasks, ls.aggregate.TaskOrder())
	return cloneTask(task)
}

func liveFromSnapshotForTest(ls *liveSwarm, st *SwarmSnapshot) *liveSwarm {
	ls.aggregate.Restore(st)
	return ls
}

func mutateMemberForTest(ls *liveSwarm, name string, mutate func(*MemberRecord)) *MemberRecord {
	members := ls.aggregate.Members()
	member := members[name]
	if member == nil {
		panic(fmt.Sprintf("test member %q missing from aggregate", name))
	}
	mutate(member)
	ls.aggregate.RestoreMembers(members)
	return cloneMember(member)
}

// mutateMetadataForTest changes a detached durable header to simulate a legacy
// or corrupted record. The caller holds the live swarm lock.
func mutateMetadataForTest(ls *liveSwarm, change func(*SwarmSnapshot)) {
	st := ls.aggregate.Metadata()
	change(st)
	ls.aggregate.RestoreMetadata(st)
}
