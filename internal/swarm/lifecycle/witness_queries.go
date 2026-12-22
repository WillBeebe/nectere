package lifecycle

import (
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// MemberIdentitySummary carries detached identity and fork-lineage fields for a
// member without cloning the full MemberRecord.
type MemberIdentitySummary struct {
	Name             string
	Role             string
	PublicID         string
	ConversationID   string
	ForkRootConvID   string
	ForkSourceConvID string
}

// VerifierRef carries detached eligibility and scoring fields for a live
// verifier without cloning its MemberRecord.
type VerifierRef struct {
	Name             string
	PublicID         string
	ConversationID   string
	ForkRootConvID   string
	ForkSourceConvID string
	ModelFamily      string
	ModelLabel       string
	ModelEnum        string
	ModelRequested   string
	ReviewsCompleted int
}

func summarizeMember(m *model.MemberRecord) MemberIdentitySummary {
	return MemberIdentitySummary{
		Name:             m.Name,
		Role:             m.Role,
		PublicID:         m.PublicID,
		ConversationID:   m.ConversationID,
		ForkRootConvID:   m.ForkRootConvID,
		ForkSourceConvID: m.ForkSourceConvID,
	}
}

// LookupMemberIdentity returns detached identity fields for name without cloning.
func (a *Aggregate) LookupMemberIdentity(name string) (MemberIdentitySummary, bool) {
	m, ok := a.members[name]
	if !ok || m == nil {
		return MemberIdentitySummary{}, false
	}
	return summarizeMember(m), true
}

// FindMemberIdentityByConvOrPub searches members by conversation or public ID
// without cloning the member map.
func (a *Aggregate) FindMemberIdentityByConvOrPub(convID, pubID string) (MemberIdentitySummary, bool) {
	if convID == "" && pubID == "" {
		return MemberIdentitySummary{}, false
	}
	for _, m := range a.members {
		if m == nil {
			continue
		}
		if (convID != "" && m.ConversationID == convID) || (pubID != "" && m.PublicID == pubID) {
			return summarizeMember(m), true
		}
	}
	return MemberIdentitySummary{}, false
}

// LiveVerifierRefs returns detached refs for all non-killed verifier members
// other than exclude without cloning MemberRecords.
func (a *Aggregate) LiveVerifierRefs(exclude string) []VerifierRef {
	var out []VerifierRef
	for _, m := range a.members {
		if m == nil || m.Role != model.RoleVerifier || m.State == model.MemberStateKilled || m.Name == exclude || a.EnrollmentReserved(m.Name) {
			continue
		}
		out = append(out, VerifierRef{
			Name:             m.Name,
			PublicID:         m.PublicID,
			ConversationID:   m.ConversationID,
			ForkRootConvID:   m.ForkRootConvID,
			ForkSourceConvID: m.ForkSourceConvID,
			ModelFamily:      m.ModelFamily,
			ModelLabel:       m.ModelLabel,
			ModelEnum:        m.ModelEnum,
			ModelRequested:   m.ModelRequested,
			ReviewsCompleted: m.ReviewsCompleted,
		})
	}
	return out
}

// ForkTaintSet returns the set of conversation IDs transitively linked to convA
// via fork ancestry edges, or nil when convA is empty or has no fork links.
func (a *Aggregate) ForkTaintSet(convA string) map[string]struct{} {
	root := strings.TrimSpace(convA)
	if root == "" || len(a.members) == 0 {
		return nil
	}
	var adj map[string][]string
	link := func(x, y string) {
		if x == "" || y == "" || x == y {
			return
		}
		if adj == nil {
			adj = make(map[string][]string, 16)
		}
		adj[x] = append(adj[x], y)
		adj[y] = append(adj[y], x)
	}
	for _, m := range a.members {
		if m == nil || (m.ForkSourceConvID == "" && m.ForkRootConvID == "") {
			continue
		}
		c := strings.TrimSpace(m.ConversationID)
		src := strings.TrimSpace(m.ForkSourceConvID)
		froot := strings.TrimSpace(m.ForkRootConvID)
		if c != "" {
			link(c, src)
			link(c, froot)
		}
		link(src, froot)
	}
	if len(adj) == 0 || len(adj[root]) == 0 {
		return nil
	}
	visited := map[string]struct{}{root: {}}
	queue := []string{root}
	for head := 0; head < len(queue); head++ {
		for _, nxt := range adj[queue[head]] {
			if _, seen := visited[nxt]; !seen {
				visited[nxt] = struct{}{}
				queue = append(queue, nxt)
			}
		}
	}
	return visited
}

// AreConversationsForkTainted reports whether convA and convB share any
// transitive fork ancestry link without cloning member records.
func (a *Aggregate) AreConversationsForkTainted(convA, convB string) bool {
	ca := strings.TrimSpace(convA)
	cb := strings.TrimSpace(convB)
	if ca == "" || cb == "" {
		return false
	}
	if ca == cb {
		return true
	}
	tainted := a.ForkTaintSet(ca)
	_, ok := tainted[cb]
	return ok
}

// AssigneeAncestorWorkerPubIDs returns the set of parent/ancestor worker public
// IDs referenced by sub-leased tasks assigned to assignee, or nil when none.
func (a *Aggregate) AssigneeAncestorWorkerPubIDs(assignee string) map[string]struct{} {
	if assignee == "" || len(a.tasks) == 0 {
		return nil
	}
	var blocked map[string]struct{}
	for _, t := range a.tasks {
		if t == nil || t.Assignee != assignee || t.Lease == nil || t.Lease.ParentLease == nil {
			continue
		}
		if blocked == nil {
			blocked = make(map[string]struct{}, 1+len(t.Lease.ParentLease.AncestorWorkers))
		}
		if t.Lease.ParentLease.ParentWorkerID != "" {
			blocked[t.Lease.ParentLease.ParentWorkerID] = struct{}{}
		}
		for _, anc := range t.Lease.ParentLease.AncestorWorkers {
			if anc != "" {
				blocked[anc] = struct{}{}
			}
		}
	}
	return blocked
}

// WitnessLoads computes active, reported, pending-reviewed, and provisional
// witness assignment counts for eligible verifier names in O(T + ops) without
// cloning task records.
func (a *Aggregate) WitnessLoads(eligible []string) map[string]int {
	loads := make(map[string]int, len(eligible))
	if len(eligible) == 0 {
		return loads
	}
	allowed := make(map[string]struct{}, len(eligible))
	for _, v := range eligible {
		allowed[v] = struct{}{}
	}
	for _, t := range a.tasks {
		if t == nil {
			continue
		}
		switch t.Status {
		case model.TaskStatusActive, model.TaskStatusReported:
			for _, rw := range t.RequiredWitnesses {
				if _, ok := allowed[rw]; ok {
					loads[rw]++
				}
			}
		case model.TaskStatusReviewed:
			for _, rw := range t.RequiredWitnesses {
				if _, ok := allowed[rw]; !ok {
					continue
				}
				if !slices.ContainsFunc(t.Reviews, func(r model.ReviewRecord) bool { return r.Witness == rw }) {
					loads[rw]++
				}
			}
		}
	}
	for name, op := range a.operations.byTask {
		if task := a.tasks[name]; task != nil && (task.Status == model.TaskStatusActive || task.Status == model.TaskStatusReported || task.Status == model.TaskStatusReviewed) {
			continue
		}
		for _, witness := range op.witnesses {
			if _, ok := allowed[witness]; ok {
				loads[witness]++
			}
		}
	}
	return loads
}

// LiveRoleCounts returns counts of non-killed worker-like and verifier members
// without cloning the member map.
func (a *Aggregate) LiveRoleCounts(isWorkerLike func(string) bool) (workers, verifiers int) {
	for _, m := range a.members {
		if m == nil || m.State == model.MemberStateKilled {
			continue
		}
		if m.Role == model.RoleVerifier {
			verifiers++
		} else if isWorkerLike != nil && isWorkerLike(m.Role) {
			workers++
		}
	}
	return workers, verifiers
}

// HasReportedTask reports whether any task is currently in TaskStatusReported
// without cloning the task map.
func (a *Aggregate) HasReportedTask() bool {
	for _, t := range a.tasks {
		if t != nil && t.Status == model.TaskStatusReported {
			return true
		}
	}
	return false
}

// LiveMemberNames returns names of non-killed members matching onlyRole (when
// non-empty) and excluding excludeName, without cloning member records.
func (a *Aggregate) LiveMemberNames(excludeName, onlyRole string) []string {
	out := make([]string, 0, len(a.members))
	for name, m := range a.members {
		if m == nil || m.Name == excludeName || m.State == model.MemberStateKilled {
			continue
		}
		if onlyRole != "" && m.Role != onlyRole {
			continue
		}
		out = append(out, name)
	}
	return out
}

// CountInFlightReviews counts active, reported, or still-unreviewed tasks
// listing witness in RequiredWitnesses without cloning task records.
func (a *Aggregate) CountInFlightReviews(witness string) int {
	if witness == "" {
		return 0
	}
	cnt := 0
	for _, t := range a.tasks {
		if t != nil && (t.Status == model.TaskStatusActive || t.Status == model.TaskStatusReported || t.Status == model.TaskStatusReviewed) &&
			slices.Contains(t.RequiredWitnesses, witness) &&
			!slices.ContainsFunc(t.Reviews, func(r model.ReviewRecord) bool { return r.Witness == witness }) {
			cnt++
		}
	}
	return cnt
}
