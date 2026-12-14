package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/resources"
	"github.com/WillBeebe/nexum/v3/nex"
)

// buildClaimReworkNotes constructs rework guidance for a claimed task from
// wakeReasonOverride and (on gen > 1) any prior rejection reason / witness
// dissent rationales before claimTaskLocked resets rec.Reviews and rec.ResolutionReason.
func buildClaimReworkNotes(wakeReasonOverride string, nextGen uint64, resolutionReason string, priorReviews []ReviewRecord) string {
	var dissentNotes []string
	if nextGen > 1 {
		for _, rev := range priorReviews {
			if rev.Dissent && strings.TrimSpace(rev.Assessment) != "" {
				dissentNotes = append(dissentNotes, fmt.Sprintf("@%s: %s", rev.Witness, truncateText(strings.TrimSpace(rev.Assessment), maxReworkDissentAssessmentLen)))
			}
		}
	}
	if notes := strings.TrimSpace(wakeReasonOverride); notes != "" {
		if len(dissentNotes) > 0 && !strings.Contains(notes, "Dissent:") {
			notes += " | Dissent: " + strings.Join(dissentNotes, "; ")
		}
		return notes
	}
	if nextGen <= 1 {
		return ""
	}
	var parts []string
	if reason := strings.TrimSpace(resolutionReason); reason != "" {
		parts = append(parts, reason)
	}
	if len(dissentNotes) > 0 {
		parts = append(parts, "Dissent: "+strings.Join(dissentNotes, "; "))
	}
	return strings.Join(parts, " | ")
}

// ClaimTaskRequest claims a generation-fenced TaskLease and commits a ProtocolVersionV2 attempt.
type ClaimTaskRequest struct {
	SwarmID         string   `json:"swarm_id"`
	CallerConvID    string   `json:"caller_conv_id"`
	TaskName        string   `json:"task_name"`
	Assignee        string   `json:"assignee,omitempty"`
	Witness         string   `json:"witness,omitempty"`
	Witnesses       []string `json:"witnesses,omitempty"`
	WitnessStrategy string   `json:"witness_strategy,omitempty"` // least_loaded (default) | cross_family | round_robin | all_verifiers
	WitnessCount    int      `json:"witness_count,omitempty"`    // desired verifier count (default 2 for cross_family, 1 otherwise)
	SuppressWake    bool     `json:"suppress_wake,omitempty"`
	NextReady       bool     `json:"next_ready,omitempty"`
	TaskPrefix      string   `json:"task_prefix,omitempty"`
}

// ClaimTaskResult wraps ClaimTask/ClaimNextReady with explicit queue-empty telemetry.
type ClaimTaskResult struct {
	Task           *TaskRecord `json:"task,omitempty"`
	Claimed        bool        `json:"claimed"`
	QueueEmpty     bool        `json:"queue_empty,omitempty"`
	RemainingReady int         `json:"remaining_ready,omitempty"`
}

// ClaimBatchResult summarizes a batched ClaimTasksBatch call.
type ClaimBatchResult struct {
	Claimed []*TaskRecord `json:"claimed"`
	Errors  []string      `json:"errors,omitempty"`
}

// selectWitnessesLocked resolves required witnesses without letting singular req.Witness
// clobber a multi-witness rec.RequiredWitnesses.
// Precedence: explicit req.Witnesses (+ union req.Witness) -> preserve rec.RequiredWitnesses (+ union req.Witness)
// -> singular req.Witness -> single least-loaded (default) / round_robin / all_verifiers live verifier -> @coordinator.
func (m *Manager) selectWitnessesLocked(ls *liveSwarm, rec *TaskRecord, assignee string, req ClaimTaskRequest) []string {
	var witnessNames []string
	var explicitPlural []string
	for _, w := range req.Witnesses {
		if wn := normalizeMemberName(w); wn != "" && !slices.Contains(explicitPlural, wn) {
			explicitPlural = append(explicitPlural, wn)
		}
	}
	singular := normalizeMemberName(req.Witness)

	switch {
	case len(explicitPlural) > 0:
		witnessNames = explicitPlural
		if singular != "" && !slices.Contains(witnessNames, singular) {
			witnessNames = append(witnessNames, singular)
		}
	case len(rec.RequiredWitnesses) > 0:
		witnessNames = m.resolvePinnedWitnessesLocked(ls, rec, assignee, singular)
	case singular != "":
		witnessNames = []string{singular}
	default:
		assigneeMem := ls.aggregate.Member(assignee)
		var verifiers []string
		for _, mem := range ls.aggregate.Members() {
			if mem.Role == RoleVerifier && mem.State != MemberStateKilled && mem.Name != assignee {
				if !ls.isCrossTreeWitnessDisjointLocked(mem.Name, mem.PublicID, mem.ConversationID, assigneeMem) {
					continue
				}
				verifiers = append(verifiers, mem.Name)
			}
		}
		sort.Strings(verifiers)
		if len(verifiers) == 0 {
			if poolPicked := m.attachLazyPoolVerifiersLocked(ls, assignee, assigneeMem, req); len(poolPicked) > 0 {
				witnessNames = poolPicked
			} else if ls.depth == 0 {
				witnessNames = []string{RoleCoordinator}
			}
		} else {
			strategy := strings.ToLower(strings.TrimSpace(req.WitnessStrategy))
			if strategy == "" {
				strategy = strings.ToLower(strings.TrimSpace(ls.aggregate.DefaultWitnessStrategy()))
			}
			wantCount := req.WitnessCount
			if wantCount <= 0 {
				wantCount = ls.aggregate.DefaultWitnessCount()
			}
			if wantCount <= 0 {
				if strategy == "cross_family" {
					wantCount = 2
				} else {
					wantCount = 1
				}
			}
			if wantCount > len(verifiers) {
				wantCount = len(verifiers)
			}

			computeLoads := func() map[string]int {
				loads := make(map[string]int, len(verifiers))
				for _, t := range ls.aggregate.Tasks() {
					if t == nil {
						continue
					}
					for _, rw := range t.RequiredWitnesses {
						if !slices.Contains(verifiers, rw) {
							continue
						}
						switch t.Status {
						case TaskStatusActive, TaskStatusReported:
							loads[rw]++
						case TaskStatusReviewed:
							if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == rw }) {
								loads[rw]++
							}
						}
					}
				}
				// Include in-flight provisional witness assignments so concurrent claims
				// releasing ls.mu for Nexum I/O remain strictly load-balanced.
				for witness, count := range ls.aggregate.ProvisionalWitnessLoads(ls.aggregate.Tasks(), verifiers) {
					loads[witness] += count
				}
				return loads
			}
			scoreLocalVerifier := func(name string, loads map[string]int) float64 {
				mem := ls.aggregate.Member(name)
				fam := "other"
				revDone := 0
				if mem != nil {
					fam = nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))
					if mem.ReviewsCompleted >= 2 {
						revDone = mem.ReviewsCompleted
					}
				}
				if m != nil && m.latencyTracker != nil {
					return m.latencyTracker.Score(fam, loads[name], revDone)
				}
				return float64(loads[name]+1) * 1000.0 * (1.0 + 0.05*float64(revDone))
			}

			switch strategy {
			case "all_verifiers":
				witnessNames = verifiers
			case "round_robin":
				start := int(ls.witnessRR % uint64(len(verifiers)))
				ls.witnessRR += uint64(wantCount)
				for i := 0; i < wantCount; i++ {
					witnessNames = append(witnessNames, verifiers[(start+i)%len(verifiers)])
				}
			case "cross_family":
				loads := computeLoads()
				byFamily := make(map[string][]string)
				nonAutoVerifiers := make([]string, 0, len(verifiers))
				for _, v := range verifiers {
					mem := ls.aggregate.Member(v)
					fam := ""
					if mem != nil {
						fam = mem.ModelFamily
						if fam == "" {
							fam = inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
						}
					}
					fam = strings.ToLower(strings.TrimSpace(fam))
					if fam == "" {
						fam = "other"
					}
					if fam == "auto" {
						continue
					}
					nonAutoVerifiers = append(nonAutoVerifiers, v)
					byFamily[fam] = append(byFamily[fam], v)
				}
				if len(nonAutoVerifiers) == 0 {
					return nil
				}
				rrOffset := ls.witnessRR
				ls.witnessRR++
				sortWithRR := func(list []string) {
					n := len(list)
					if n <= 1 {
						return
					}
					pos := make(map[string]int, n)
					shift := int(rrOffset % uint64(n))
					for i, v := range list {
						pos[v] = (i - shift + n) % n
					}
					sort.Slice(list, func(i, j int) bool {
						si, sj := scoreLocalVerifier(list[i], loads), scoreLocalVerifier(list[j], loads)
						if si != sj {
							return si < sj
						}
						return pos[list[i]] < pos[list[j]]
					})
				}
				for fam := range byFamily {
					list := byFamily[fam]
					sortWithRR(list)
					byFamily[fam] = list
				}

				anthExhausted := m != nil && m.bucketCtrl != nil && m.bucketCtrl.IsFamilyExhausted("anthropic")
				hasHealthyNonFallbackAnth := false
				for _, v := range byFamily["anthropic"] {
					if vm := ls.aggregate.Member(v); vm != nil && !vm.FallbackFrom3P {
						hasHealthyNonFallbackAnth = true
						break
					}
				}
				allAnthFallback := len(byFamily["anthropic"]) == 0 && slices.ContainsFunc(verifiers, func(v string) bool {
					vm := ls.aggregate.Member(v)
					return vm != nil && vm.FallbackFrom3P
				})

				if anthExhausted || allAnthFallback {
					if ls.aggregate.RequireStrictCrossFamily() && (anthExhausted || !hasHealthyNonFallbackAnth) {
						return nil
					}
					// Checkpoint-diverse selection across available disjoint verifiers:
					// prefer checkpoints distinct from assignee, and for >=2 witnesses prefer distinct checkpoints.
					assigneeCP := ""
					if assigneeMem != nil {
						assigneeCP = InferModelCheckpoint(assigneeMem.ModelLabel, assigneeMem.ModelEnum, assigneeMem.ModelRequested)
					}
					verCP := func(v string) string {
						if vm := ls.aggregate.Member(v); vm != nil {
							return InferModelCheckpoint(vm.ModelLabel, vm.ModelEnum, vm.ModelRequested)
						}
						return ""
					}
					ordered := slices.Clone(nonAutoVerifiers)
					n := len(ordered)
					pos := make(map[string]int, n)
					shift := int(rrOffset % uint64(n))
					for i, v := range ordered {
						pos[v] = (i - shift + n) % n
					}
					sort.Slice(ordered, func(i, j int) bool {
						cpi, cpj := verCP(ordered[i]), verCP(ordered[j])
						diffI := assigneeCP != "" && cpi != "" && cpi != "other" && cpi != assigneeCP
						diffJ := assigneeCP != "" && cpj != "" && cpj != "other" && cpj != assigneeCP
						if diffI != diffJ {
							return diffI
						}
						si, sj := scoreLocalVerifier(ordered[i], loads), scoreLocalVerifier(ordered[j], loads)
						if si != sj {
							return si < sj
						}
						return pos[ordered[i]] < pos[ordered[j]]
					})
					picked := make(map[string]bool, wantCount)
					usedCPs := make(map[string]bool, wantCount)
					// Pass 1: pick distinct checkpoints first (skipping exhausted anthropic if alternatives exist).
					for _, v := range ordered {
						if len(witnessNames) >= wantCount {
							break
						}
						if anthExhausted && slices.Contains(byFamily["anthropic"], v) {
							continue
						}
						cp := verCP(v)
						if cp != "" && cp != "other" && usedCPs[cp] {
							continue
						}
						witnessNames = append(witnessNames, v)
						picked[v] = true
						if cp != "" && cp != "other" {
							usedCPs[cp] = true
						}
					}
					// Pass 2: fill remaining slots from non-exhausted verifiers.
					for _, v := range ordered {
						if len(witnessNames) >= wantCount {
							break
						}
						if picked[v] || (anthExhausted && slices.Contains(byFamily["anthropic"], v)) {
							continue
						}
						witnessNames = append(witnessNames, v)
						picked[v] = true
					}
					// Pass 3: last resort if only anthropic verifiers exist and RequireStrictCrossFamily==false.
					for _, v := range ordered {
						if len(witnessNames) >= wantCount {
							break
						}
						if picked[v] {
							continue
						}
						witnessNames = append(witnessNames, v)
						picked[v] = true
					}
				} else {
					if ls.aggregate.RequireStrictCrossFamily() && !hasHealthyNonFallbackAnth {
						return nil
					}
					// Pass 1: guarantee cross-family representation across concrete families.
					picked := make(map[string]bool, wantCount)
					for _, fam := range []string{"anthropic", "google", "openai", "composer", "other"} {
						if len(witnessNames) >= wantCount {
							break
						}
						if list := byFamily[fam]; len(list) > 0 {
							witnessNames = append(witnessNames, list[0])
							picked[list[0]] = true
						}
					}
					// Pass 2: fill any remaining slots up to wantCount by global lowest latency-weighted score (RR tie-break).
					if len(witnessNames) < wantCount {
						rem := make([]string, 0, len(nonAutoVerifiers))
						for _, v := range nonAutoVerifiers {
							if !picked[v] {
								rem = append(rem, v)
							}
						}
						sortWithRR(rem)
						for _, v := range rem {
							if len(witnessNames) >= wantCount {
								break
							}
							witnessNames = append(witnessNames, v)
						}
					}
				}
			default: // "least_loaded" with latency-weighted EMA + review bloat factor & RR tie-breaker
				loads := computeLoads()
				sorted := slices.Clone(verifiers)
				n := len(sorted)
				shift := 0
				if n > 0 {
					shift = int(ls.witnessRR % uint64(n))
					ls.witnessRR++
				}
				pos := make(map[string]int, n)
				for i, v := range sorted {
					pos[v] = (i - shift + n) % n
				}
				sort.Slice(sorted, func(i, j int) bool {
					si, sj := scoreLocalVerifier(sorted[i], loads), scoreLocalVerifier(sorted[j], loads)
					if si != sj {
						return si < sj
					}
					return pos[sorted[i]] < pos[sorted[j]]
				})
				witnessNames = sorted[:wantCount]
			}
		}
	}
	return witnessNames
}

// resolvePinnedWitnessesLocked preserves live entries in rec.RequiredWitnesses (plus optional
// singular req.Witness) and auto-substitutes any missing or killed pinned witness with a live,
// disjoint verifier (preferring the same ModelFamily and honoring RequireStrictCrossFamily).
// If no valid replacement exists for a dead witness, the dead name is retained so claimTaskLocked
// fails closed rather than silently weakening witness quorum or cross-family SoD.
func (m *Manager) resolvePinnedWitnessesLocked(ls *liveSwarm, rec *TaskRecord, assignee, singular string) []string {
	needsHeal := false
	for _, wn := range rec.RequiredWitnesses {
		wm := ls.aggregate.Member(wn)
		if wm == nil || wm.State == MemberStateKilled {
			needsHeal = true
			break
		}
	}
	if !needsHeal {
		out := slices.Clone(rec.RequiredWitnesses)
		if singular != "" && !slices.Contains(out, singular) {
			out = append(out, singular)
		}
		return out
	}

	out := slices.Clone(rec.RequiredWitnesses)
	used := make(map[string]bool, len(out)+1)
	for _, wn := range out {
		if wm := ls.aggregate.Member(wn); wm != nil && wm.State != MemberStateKilled {
			used[wn] = true
		}
	}
	if singular != "" && !slices.Contains(out, singular) {
		out = append(out, singular)
		if sm := ls.aggregate.Member(singular); sm != nil && sm.State != MemberStateKilled {
			used[singular] = true
		}
	}

	members := ls.aggregate.Members()
	tasks := ls.aggregate.Tasks()
	assigneeMem := members[assignee]
	var verifierNames []string
	for _, mem := range members {
		if mem != nil && mem.Role == RoleVerifier && mem.State != MemberStateKilled {
			verifierNames = append(verifierNames, mem.Name)
		}
	}
	loads := make(map[string]int)
	for _, t := range tasks {
		if t == nil {
			continue
		}
		for _, rw := range t.RequiredWitnesses {
			switch t.Status {
			case TaskStatusActive, TaskStatusReported:
				loads[rw]++
			case TaskStatusReviewed:
				if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == rw }) {
					loads[rw]++
				}
			}
		}
	}
	for rw, count := range ls.aggregate.ProvisionalWitnessLoads(tasks, verifierNames) {
		loads[rw] += count
	}

	strictCF := ls.aggregate.RequireStrictCrossFamily()
	anthExhausted := m != nil && m.bucketCtrl != nil && m.bucketCtrl.IsFamilyExhausted("anthropic")

	pickLocalReplacement := func(deadFam string) string {
		var cands []*MemberRecord
		for _, mem := range members {
			if mem == nil || mem.Role != RoleVerifier || mem.State == MemberStateKilled || mem.Name == assignee || used[mem.Name] {
				continue
			}
			if !ls.isCrossTreeWitnessDisjointLocked(mem.Name, mem.PublicID, mem.ConversationID, assigneeMem) {
				continue
			}
			candFam := memberEffectiveFamily(mem)
			if strictCF && deadFam == "anthropic" {
				if anthExhausted || candFam != "anthropic" || mem.FallbackFrom3P {
					continue
				}
			}
			cands = append(cands, mem)
		}
		if len(cands) == 0 {
			return ""
		}
		sort.Slice(cands, func(i, j int) bool {
			sameI := deadFam != "" && memberEffectiveFamily(cands[i]) == deadFam
			sameJ := deadFam != "" && memberEffectiveFamily(cands[j]) == deadFam
			if sameI != sameJ {
				return sameI
			}
			if cands[i].NeedsRotation != cands[j].NeedsRotation {
				return !cands[i].NeedsRotation
			}
			li, lj := loads[cands[i].Name], loads[cands[j].Name]
			if li != lj {
				return li < lj
			}
			if cands[i].ReviewsCompleted != cands[j].ReviewsCompleted {
				return cands[i].ReviewsCompleted < cands[j].ReviewsCompleted
			}
			return cands[i].Name < cands[j].Name
		})
		return cands[0].Name
	}

	pickPoolReplacement := func(deadFam string) string {
		lin := ls.aggregate.Lineage()
		if lin == nil || ls.treeTracker == nil || lin.VerifierPoolSwarmID == "" {
			return ""
		}
		poolList := ls.treeTracker.ListPoolVerifiers(lin.VerifierPoolSwarmID)
		var eligible []poolVerifierInfo
		for _, pv := range poolList {
			if pv.Name == assignee || used[pv.Name] {
				continue
			}
			if strings.TrimSpace(pv.ForkRootConvID) != "" || strings.TrimSpace(pv.ForkSourceConvID) != "" {
				continue
			}
			if !ls.isCrossTreeWitnessDisjointLocked(pv.Name, pv.PublicID, pv.ConvID, assigneeMem) {
				continue
			}
			pvFam := strings.ToLower(strings.TrimSpace(pv.ModelFamily))
			if pvFam == "" {
				pvFam = inferModelFamily(pv.ModelLabel, pv.ModelEnum, pv.ModelRequested)
			}
			if strictCF && deadFam == "anthropic" {
				if anthExhausted || pvFam != "anthropic" {
					continue
				}
			}
			eligible = append(eligible, pv)
		}
		if len(eligible) == 0 {
			return ""
		}
		sort.Slice(eligible, func(i, j int) bool {
			famI := strings.ToLower(strings.TrimSpace(eligible[i].ModelFamily))
			if famI == "" {
				famI = inferModelFamily(eligible[i].ModelLabel, eligible[i].ModelEnum, eligible[i].ModelRequested)
			}
			famJ := strings.ToLower(strings.TrimSpace(eligible[j].ModelFamily))
			if famJ == "" {
				famJ = inferModelFamily(eligible[j].ModelLabel, eligible[j].ModelEnum, eligible[j].ModelRequested)
			}
			sameI := deadFam != "" && famI == deadFam
			sameJ := deadFam != "" && famJ == deadFam
			if sameI != sameJ {
				return sameI
			}
			rotI := eligible[i].ReviewsCompleted >= VerifierRotationThreshold
			rotJ := eligible[j].ReviewsCompleted >= VerifierRotationThreshold
			if rotI != rotJ {
				return !rotI
			}
			if eligible[i].InFlight != eligible[j].InFlight {
				return eligible[i].InFlight < eligible[j].InFlight
			}
			if eligible[i].ReviewsCompleted != eligible[j].ReviewsCompleted {
				return eligible[i].ReviewsCompleted < eligible[j].ReviewsCompleted
			}
			return eligible[i].Name < eligible[j].Name
		})
		pv := eligible[0]
		now := time.Now().UTC()
		if m != nil {
			now = m.nowForLineage().UTC()
		}
		existing := ls.aggregate.Member(pv.Name)
		if existing == nil || existing.State == MemberStateKilled {
			enrolled, enrollErr := ls.aggregate.EnrollInheritedVerifier(&MemberRecord{
				Name:              pv.Name,
				Role:              RoleVerifier,
				Agent:             "nexum-verifier",
				ConversationID:    pv.ConvID,
				ForkSourceConvID:  pv.ForkSourceConvID,
				ForkRootConvID:    pv.ForkRootConvID,
				PublicID:          pv.PublicID,
				ModelRequested:    pv.ModelRequested,
				ModelEnum:         pv.ModelEnum,
				ModelLabel:        pv.ModelLabel,
				ModelFamily:       pv.ModelFamily,
				CostTier:          pv.CostTier,
				Transport:         nonEmpty(pv.Transport, TransportLocal),
				ComlinkPeer:       pv.ComlinkPeer,
				ComlinkCallID:     pv.ComlinkCallID,
				PermissionPolicy:  ls.aggregate.PermissionPolicy(),
				WorkspaceMode:     WorkspaceInherit,
				State:             MemberStateWaiting,
				WakeMode:          WakeModeMentions,
				WaitingExplicit:   true,
				KickoffDelivered:  true,
				Inherited:         true,
				ReviewsCompleted:  pv.ReviewsCompleted,
				NeedsRotation:     pv.ReviewsCompleted >= VerifierRotationThreshold,
				LastReadSeq:       ls.aggregate.BoardSeq(),
				LastSeenPromptSeq: ls.aggregate.BoardSeq(),
				CreatedAt:         now,
				LastActiveAt:      now,
			}, now)
			if enrollErr != nil {
				return ""
			}
			members[pv.Name] = enrolled
			ls.dirtySet.MarkMember(pv.Name)
			ls.treeTracker.RegisterExistingMember(ls.swarmID, pv.ConvID)
			ls.queueConvMembershipAddLocked(pv.ConvID, ConvMembership{
				SwarmID:        ls.swarmID,
				MemberName:     pv.Name,
				Role:           RoleVerifier,
				Depth:          ls.depth,
				ParentSwarmID:  lin.ParentSwarmID,
				ParentTaskName: lin.ParentTaskName,
			})
		}
		return pv.Name
	}

	for i := 0; i < len(rec.RequiredWitnesses); i++ {
		wn := out[i]
		wm := members[wn]
		if wm != nil && wm.State != MemberStateKilled {
			continue
		}
		deadFam := memberEffectiveFamily(wm)
		rep := pickLocalReplacement(deadFam)
		if rep == "" {
			rep = pickPoolReplacement(deadFam)
		}
		if rep != "" {
			out[i] = rep
			used[rep] = true
			loads[rep]++
		}
	}
	return out
}

func (ls *liveSwarm) acquireTaskOpLocked(taskName string, inheritedTok uint64) (uint64, bool, error) {
	return ls.aggregate.AcquireTaskOperation(taskName, inheritedTok)
}

func (ls *liveSwarm) releaseTaskOpLocked(taskName string, tok uint64, owned bool) {
	ls.aggregate.ReleaseTaskOperation(taskName, tok, owned)
}

func (ls *liveSwarm) buildPathLeaseReqLocked(rec *TaskRecord, assignee string) pathLeaseRequest {
	rootID := ls.aggregate.SwarmID()
	var anc []TaskRef
	if ls.aggregate.Lineage() != nil {
		if ls.aggregate.Lineage().RootSwarmID != "" {
			rootID = ls.aggregate.Lineage().RootSwarmID
		}
		anc = slices.Clone(ls.aggregate.Lineage().AncestorTasks)
	}
	return pathLeaseRequest{
		RootSwarmID:   rootID,
		SwarmID:       ls.aggregate.SwarmID(),
		AncestorTasks: anc,
		TaskName:      rec.Name,
		Assignee:      assignee,
		OwnedPaths:    rec.OwnedPaths,
		ReadPaths:     rec.ReadPaths,
	}
}

// memberBypassesLocalPathIndex reports whether mem executes in an isolated filesystem
// (local git worktree or remote Comlink host) and does not contend on the shared checkout pathIndex.
func memberBypassesLocalPathIndex(mem *MemberRecord) bool {
	if mem == nil {
		return false
	}
	return mem.WorkspaceMode == WorkspaceWorktree || mem.Transport == TransportComlink
}

// memberUsesLocalAIMDQuota reports whether mem consumes local-host AIMD quotaCtrl/bucketCtrl
// concurrency windows (false for remote Comlink workers executed on peer hosts).
func memberUsesLocalAIMDQuota(mem *MemberRecord) bool {
	if mem == nil {
		return false
	}
	return mem.Transport != TransportComlink && IsDispatchableWorkerRole(mem.Role)
}

func (m *Manager) findOwnedPathConflictForMemberLocked(ls *liveSwarm, candidate *TaskRecord, assignee *MemberRecord, assigneeWorkspaceMode string) *pathConflict {
	if memberBypassesLocalPathIndex(assignee) {
		return nil
	}
	return m.findOwnedPathConflictLocked(ls, candidate, assigneeWorkspaceMode)
}

// findOwnedPathConflictLocked delegates O(P*depth) shared-filesystem path conflict detection
// to Manager's leaf-locked lineage-aware pathLeaseIndex prefix trie, preserving conflict.SwarmID.
// Isolated git worktree workers never conflict with shared-filesystem path leases.
func (m *Manager) findOwnedPathConflictLocked(ls *liveSwarm, candidate *TaskRecord, assigneeWorkspaceMode string) *pathConflict {
	if candidate == nil || assigneeWorkspaceMode == WorkspaceWorktree {
		return nil
	}
	if len(candidate.OwnedPaths) == 0 && len(candidate.ReadPaths) == 0 {
		return nil
	}
	if m == nil || m.pathIndex == nil {
		return nil
	}
	c, err := m.pathIndex.CheckConflict(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(candidate, ""))
	if err != nil {
		return &pathConflict{
			SwarmID:  ls.aggregate.SwarmID(),
			TaskName: candidate.Name,
			Path:     err.Error(),
		}
	}
	return c
}

func normalizeAgentArchetype(agent string) string {
	return strings.ToLower(strings.TrimSpace(agent))
}

func normalizeCapabilityTags(tags []string) []string {
	if len(tags) == 0 {
		return nil
	}
	out := make([]string, 0, len(tags))
	for _, raw := range tags {
		t := strings.ToLower(strings.TrimSpace(raw))
		if t != "" && !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func isZeroTokenExecMember(mem *MemberRecord) bool {
	if mem == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(mem.Transport), TransportExec) {
		return true
	}
	return EffectiveQuotaClass(mem.QuotaClass, mem.Role) == QuotaClassZeroToken || isStyle3ExecutableAgent(mem.Agent)
}

// memberMatchesTaskRequirements enforces P0-7 specialist task-hijack prevention
// and Style #3 TransportExec/zero_token auto-dispatch isolation:
// a member must satisfy t.RequiredAgent (if non-empty) and possess every tag in
// t.CapabilityTags (if non-empty); Style #3 TransportExec/zero_token members NEVER
// match untagged LLM tasks (only matching when RequiredAgent, CapabilityTags, or
// mem.TaskPrefix explicitly target them).
func memberMatchesTaskRequirements(mem *MemberRecord, t *TaskRecord) bool {
	if t == nil {
		return false
	}
	reqAgent := normalizeAgentArchetype(t.RequiredAgent)
	if reqAgent != "" {
		if mem == nil || normalizeAgentArchetype(mem.Agent) != reqAgent {
			return false
		}
	}
	hasCapTags := false
	if len(t.CapabilityTags) > 0 {
		for _, reqTag := range t.CapabilityTags {
			normReq := strings.ToLower(strings.TrimSpace(reqTag))
			if normReq == "" {
				continue
			}
			hasCapTags = true
			if mem == nil || len(mem.CapabilityTags) == 0 || !slices.ContainsFunc(mem.CapabilityTags, func(have string) bool {
				return strings.EqualFold(strings.TrimSpace(have), normReq)
			}) {
				return false
			}
		}
	}
	if isZeroTokenExecMember(mem) {
		prefixMatched := mem.TaskPrefix != "" && strings.HasPrefix(t.Name, mem.TaskPrefix)
		if reqAgent == "" && !hasCapTags && !prefixMatched {
			return false
		}
	}
	return true
}

func taskRequirementMismatchErr(mem *MemberRecord, t *TaskRecord) error {
	if t == nil {
		return nil
	}
	reqAgent := normalizeAgentArchetype(t.RequiredAgent)
	if reqAgent != "" {
		haveAgent := ""
		memName := ""
		if mem != nil {
			haveAgent = normalizeAgentArchetype(mem.Agent)
			memName = mem.Name
		}
		if haveAgent != reqAgent {
			return fmt.Errorf("task %q requires agent %q (assignee @%s has agent %q)", t.Name, t.RequiredAgent, memName, haveAgent)
		}
	}
	if len(t.CapabilityTags) > 0 && !memberMatchesTaskRequirements(mem, t) {
		memName := ""
		var have []string
		if mem != nil {
			memName = mem.Name
			have = mem.CapabilityTags
		}
		return fmt.Errorf("task %q requires capability_tags %v (assignee @%s has %v)", t.Name, t.CapabilityTags, memName, have)
	}
	return nil
}

// findNextReadyTaskLocked returns the first TaskStatusUnclaimed task matching optional prefix
// whose deps, AccordGate dependencies, shared-filesystem OwnedPaths leases, RequiredAgent /
// CapabilityTags requirements, and optional CostTier rank requirements (when assigneeRank > 0
// and task.CostTier != "") are strictly satisfied.
func (m *Manager) findNextReadyTaskLocked(ls *liveSwarm, prefix, assigneeWorkspaceMode string, assigneeRank int, assigneeMem *MemberRecord) (*TaskRecord, int) {
	if ls == nil || !ls.aggregate.Hydrated() || ls.aggregate.Paused() {
		return nil, 0
	}
	cleanPrefix := sanitizeName(prefix)
	var now time.Time
	var allLiveWorkerPrefixes []string
	stealEnabled := ls.aggregate.AllowPrefixStealAfterSec() > 0
	if stealEnabled {
		if m != nil {
			now = m.nowForLineage().UTC()
		} else {
			now = time.Now().UTC()
		}
		for _, other := range ls.aggregate.Members() {
			if other != nil && IsDispatchableWorkerRole(other.Role) && other.State != MemberStateKilled && other.TaskPrefix != "" {
				if !slices.Contains(allLiveWorkerPrefixes, other.TaskPrefix) {
					allLiveWorkerPrefixes = append(allLiveWorkerPrefixes, other.TaskPrefix)
				}
			}
		}
	}

	var first *TaskRecord
	var firstStolen *TaskRecord
	readyCount := 0
	stolenCount := 0
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || !t.PlanRegistered {
			continue
		}
		if t.Status != TaskStatusUnclaimed {
			continue
		}
		if ls.aggregate.TaskOperationToken(t.Name) != 0 {
			continue
		}
		if !ls.taskDepsAndGatesReadyLocked(t) {
			continue
		}
		if m.findOwnedPathConflictForMemberLocked(ls, t, assigneeMem, assigneeWorkspaceMode) != nil {
			if m != nil && m.pathIndex != nil {
				m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(t, ""))
			}
			continue
		}
		if !memberMatchesTaskRequirements(assigneeMem, t) {
			continue
		}
		if normTier := NormalizeCostTier(t.CostTier); normTier != "" && assigneeRank > 0 {
			if reqRank := CostTierRank(normTier); reqRank > 0 && assigneeRank < reqRank {
				continue
			}
		}
		if cleanPrefix != "" {
			if !strings.HasPrefix(tn, cleanPrefix) {
				if stealEnabled && m.isPrefixTaskStealableLocked(ls, t, now) {
					stolenCount++
					if firstStolen == nil {
						firstStolen = t
					}
				}
				continue
			}
		} else if stealEnabled && len(allLiveWorkerPrefixes) > 0 {
			ownPfx := ""
			if assigneeMem != nil {
				ownPfx = assigneeMem.TaskPrefix
			}
			matchesOwn := ownPfx != "" && strings.HasPrefix(tn, ownPfx)
			hasDedicated := false
			for _, pfx := range allLiveWorkerPrefixes {
				if strings.HasPrefix(tn, pfx) {
					hasDedicated = true
					break
				}
			}
			if (ownPfx != "" && !matchesOwn) || (ownPfx == "" && hasDedicated) {
				if m.isPrefixTaskStealableLocked(ls, t, now) {
					stolenCount++
					if firstStolen == nil {
						firstStolen = t
					}
				}
				continue
			}
		}
		readyCount++
		if first == nil {
			first = t
		}
	}
	if first != nil {
		return first, readyCount + stolenCount
	}
	if firstStolen != nil {
		return firstStolen, stolenCount
	}
	return nil, 0
}

func (m *Manager) claimTaskLocked(ls *liveSwarm, caller string, req ClaimTaskRequest, deferPersist bool, wakeReasonOverride string, inheritedOpTok uint64, leaseAlreadyHeld bool) (*TaskRecord, *wakeRequest, error) {
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return nil, nil, fmt.Errorf("swarm %q is not active", ls.swarmID)
	}
	if ls.aggregate.Paused() {
		return nil, nil, fmt.Errorf("swarm %q is paused; resume before claiming tasks", ls.aggregate.SwarmID())
	}
	assignee := normalizeMemberName(req.Assignee)
	if assignee == "" {
		assignee = caller
	}
	callerRec := ls.aggregate.Member(caller)
	if callerRec == nil {
		return nil, nil, fmt.Errorf("caller @%s not found", caller)
	}
	assigneeMem, ok := ls.aggregate.LookupMember(assignee)
	if !ok || assigneeMem.State == MemberStateKilled {
		return nil, nil, fmt.Errorf("assignee @%s is not an active member", assignee)
	}
	assigneeWSMode := assigneeMem.WorkspaceMode
	if assigneeWSMode == "" {
		assigneeWSMode = WorkspaceInherit
	}
	assigneeTransport := assigneeMem.Transport
	assigneeConvID := assigneeMem.ConversationID
	assigneeModelEnum := assigneeMem.ModelEnum

	var rec *TaskRecord
	var taskName string

	if req.NextReady && strings.TrimSpace(req.TaskName) == "" {
		cand, _ := m.findNextReadyTaskLocked(ls, req.TaskPrefix, assigneeWSMode, memberCostRank(assigneeMem), assigneeMem)
		if cand == nil {
			return nil, nil, ErrQueueEmpty
		}
		rec = cand
		taskName = cand.Name
	} else {
		taskName = sanitizeName(req.TaskName)
		rec, ok = ls.aggregate.LookupTask(taskName)
		if !ok {
			return nil, nil, fmt.Errorf("task %q not found", req.TaskName)
		}
		if rec.Status == TaskStatusWaitingHold {
			return nil, nil, fmt.Errorf("task %q is on hold (waiting_hold); resume before claiming", taskName)
		}
		if IsTaskTerminalStatus(rec.Status) {
			return nil, nil, fmt.Errorf("cannot claim task %q in terminal status %q", taskName, rec.Status)
		}
		if !rec.PlanRegistered {
			if err := m.tryRegisterTaskInPlanLocked(ls, rec); err != nil {
				return nil, nil, err
			}
			if !rec.PlanRegistered {
				return nil, nil, fmt.Errorf("task %q is blocked waiting on upstream dependencies", taskName)
			}
		}
		if rec.Status == TaskStatusWaitingDeps {
			pinned, readyDeps, pinErr := ls.resolvePinnedDepsLocked(rec)
			if pinErr != nil {
				return nil, nil, pinErr
			}
			if !readyDeps {
				return nil, nil, fmt.Errorf("task %q is blocked waiting on upstream dependencies", taskName)
			}
			next, _, readinessErr := ls.aggregate.RefreshTaskReadiness(taskName, lifecycle.VersionOf(rec), 0, pinned, true, true, false, time.Now().UTC())
			if readinessErr != nil {
				return nil, nil, readinessErr
			}
			rec = next
		}
		if rec.Status == TaskStatusWaitingGate || rec.Status == TaskStatusBlocked {
			gReady, gMismatch := ls.evaluateGateDepsLocked(rec)
			if !gReady {
				if gMismatch {
					next, _, readinessErr := ls.aggregate.RefreshTaskReadiness(taskName, lifecycle.VersionOf(rec), 0, rec.PinnedDeps, true, false, true, time.Now().UTC())
					if readinessErr != nil {
						return nil, nil, readinessErr
					}
					rec = next
					return nil, nil, fmt.Errorf("task %q is blocked by AccordGate outcome mismatch", taskName)
				}
				return nil, nil, fmt.Errorf("task %q is waiting for AccordGate resolution", taskName)
			}
			next, _, readinessErr := ls.aggregate.RefreshTaskReadiness(taskName, lifecycle.VersionOf(rec), 0, rec.PinnedDeps, true, true, false, time.Now().UTC())
			if readinessErr != nil {
				return nil, nil, readinessErr
			}
			rec = next
		}
	}

	if assignee != caller && callerRec.Role != RoleCoordinator && callerRec.Role != RolePlanner {
		return nil, nil, fmt.Errorf("only coordinator or planner can assign task %q to @%s", taskName, assignee)
	}
	if err := taskRequirementMismatchErr(assigneeMem, rec); err != nil {
		return nil, nil, err
	}
	if memberUsesLocalAIMDQuota(assigneeMem) {
		if m == nil || m.dynamicModel == nil || !m.dynamicModel.hasApplicablePreparedStartLocked(ls, caller, taskName, assignee) {
			m.maybeAnnealEligibleWorkerLocked(ls, assigneeMem, taskName, annealMinRank(rec.CostTier))
		}
		if _, available := m.ensureCodexClaimRouteLocked(ls, assigneeMem, taskName); !available {
			return nil, nil, fmt.Errorf("task %q deferred: Codex model or effort %q is unavailable for @%s", taskName, assigneeMem.ModelEnum, assignee)
		}
		assigneeModelEnum = assigneeMem.ModelEnum
	}
	if (strings.TrimSpace(req.Witness) != "" || len(req.Witnesses) > 0) &&
		!MemberCanAssignWitnesses(callerRec) {
		// Permit non-coordinators without PermitAssignWitnesses ONLY when echoing the exact
		// coordinator-pinned rec.RequiredWitnesses (never allowing workers, planners, or
		// attenuated sub-roles to choose, add, remove, or substitute witnesses).
		var requestedWits []string
		for _, w := range req.Witnesses {
			if wn := normalizeMemberName(w); wn != "" && !slices.Contains(requestedWits, wn) {
				requestedWits = append(requestedWits, wn)
			}
		}
		if wn := normalizeMemberName(req.Witness); wn != "" && !slices.Contains(requestedWits, wn) {
			requestedWits = append(requestedWits, wn)
		}
		sort.Strings(requestedWits)
		pinnedWits := slices.Clone(rec.RequiredWitnesses)
		sort.Strings(pinnedWits)
		if len(pinnedWits) == 0 || !slices.Equal(requestedWits, pinnedWits) {
			return nil, nil, fmt.Errorf("nexum independence violation: only coordinator (or member with %s permission) may set or override required_witnesses on task %q (caller=@%s role=%s)", PermitAssignWitnesses, taskName, caller, callerRec.Role)
		}
	}
	if ls.treeTracker != nil {
		var ut *UsageTracker
		if m != nil {
			ut = m.usageTracker
		}
		if exceeded, reason := ls.treeTracker.IsBudgetExceeded(ls.swarmID, ut); exceeded {
			return nil, nil, fmt.Errorf("tree budget exceeded: %s", reason)
		}
	}

	// Acquire per-task inFlightOp token (inheriting caller's token on synchronous AutoReclaim).
	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, inheritedOpTok)
	if opErr != nil {
		return nil, nil, opErr
	}
	defer ls.releaseTaskOpLocked(taskName, opTok, opOwned)

	// Fail-closed PathEnvelope and child WorkspaceInherit non-empty OwnedPaths validation.
	var pathEnvelope []string
	if ls.aggregate.Lineage() != nil {
		pathEnvelope = ls.aggregate.Lineage().PathEnvelope
	}
	if _, _, pErr := ValidateTaskPathsAgainstEnvelope(
		rec.Name, rec.OwnedPaths, rec.ReadPaths, rec.ReadOnly, ls.depth, pathEnvelope, assigneeWSMode, true,
	); pErr != nil {
		return nil, nil, pErr
	}

	if assignee == RoleCoordinator {
		return nil, nil, errors.New("nexum independence violation: @coordinator is task owner/decider and cannot be the task worker; spawn a named worker")
	}

	// Reserve exact generation/operation references in the existing tree→host order.
	resourceScope := resources.Scope{SwarmID: ls.swarmID, TaskName: taskName, Generation: rec.Generation + 1, Operation: opTok}
	var rootResources *resources.RootResources
	var localResources *resources.HostActive
	if ls.treeTracker != nil {
		rootResources = ls.treeTracker.RootResources
	}
	maxLoc := 0
	if isLocalActiveConvEligible(assigneeConvID, assigneeTransport) && m != nil {
		localResources = m.localActive
		maxLoc = m.maxLocalActiveLimit()
	}
	executionReservation, admissionErr := resources.ReserveExecution(resourceScope, assigneeConvID, rootResources, localResources, maxLoc)
	if admissionErr != nil {
		var blocked *resources.AdmissionError
		if errors.As(admissionErr, &blocked) && blocked.Stage == resources.AdmissionTree {
			return nil, nil, fmt.Errorf("tree concurrent active limit reached (%d/%d); task %q deferred until capacity frees", ls.treeTracker.ConcurrentActiveCount(), ls.treeTracker.ConcurrentActiveLimit(), taskName)
		}
		return nil, nil, fmt.Errorf("local active conversation cap reached (%d/%d, %s); task %q queued until local slot frees", localResources.Count(), maxLoc, EnvMaxLocalActive, taskName)
	}
	rollbackExecSlots := executionReservation.Release

	origPinnedWitnesses := slices.Clone(rec.RequiredWitnesses)
	witnessNames := m.selectWitnessesLocked(ls, rec, assignee, req)
	if len(witnessNames) == 0 {
		rollbackExecSlots()
		return nil, nil, fmt.Errorf("nexum independence violation: no eligible independent witness available for task %q (depth=%d)", taskName, ls.depth)
	}
	for _, wn := range witnessNames {
		if ls.depth > 0 && wn == RoleCoordinator {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("nexum independence violation: child swarm @coordinator cannot witness task %q (depth=%d)", taskName, ls.depth)
		}
		if wn == assignee {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("nexum independence violation: worker @%s cannot witness its own task %q", assignee, taskName)
		}
		wm, exists := ls.aggregate.LookupMember(wn)
		if !exists || wm.State == MemberStateKilled {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("witness @%s is not an active swarm member", wn)
		}
		if wm.Role == RolePlanner || IsAttenuatedSubRole(wm.Role) {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("nexum independence violation: %s @%s cannot witness task %q", wm.Role, wn, taskName)
		}
		if !ls.isCrossTreeWitnessDisjointLocked(wn, wm.PublicID, wm.ConversationID, assigneeMem) {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("nexum independence violation: witness @%s overlaps worker, fork lineage, or ancestor identity on task %q", wn, taskName)
		}
	}
	if err := ls.aggregate.SetTaskWitnesses(taskName, opTok, witnessNames); err != nil {
		rollbackExecSlots()
		return nil, nil, err
	}
	defer ls.aggregate.ClearTaskWitnesses(taskName, opTok)

	// Reserve provisional path lease in leaf-locked pathLeaseIndex before releasing ls.mu for I/O.
	provisionalLeaseHeld := leaseAlreadyHeld
	rollbackLeaseOnErr := func() {
		rollbackExecSlots()
		if provisionalLeaseHeld && m != nil && m.pathIndex != nil {
			m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), taskName)
			if leaseAlreadyHeld {
				m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
			}
			provisionalLeaseHeld = false
		}
	}
	bypassLocalPathIndex := memberBypassesLocalPathIndex(assigneeMem)
	if !leaseAlreadyHeld && !bypassLocalPathIndex && (len(rec.OwnedPaths) > 0 || len(rec.ReadPaths) > 0) && m != nil && m.pathIndex != nil {
		conflict, pErr := m.pathIndex.TryAcquire(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(rec, assignee))
		if pErr != nil {
			rollbackExecSlots()
			return nil, nil, pErr
		}
		if conflict != nil {
			rollbackExecSlots()
			return nil, nil, m.formatPathConflictErrorLocked(ls, conflict)
		}
		provisionalLeaseHeld = true
	}

	coordPub, ok, err := ls.vault.PublicKey(RoleCoordinator)
	if err != nil || !ok {
		rollbackLeaseOnErr()
		return nil, nil, errors.New("coordinator identity missing")
	}
	workerPub, ok, err := ls.vault.PublicKey(assignee)
	if err != nil || !ok {
		rollbackLeaseOnErr()
		return nil, nil, fmt.Errorf("worker @%s identity missing", assignee)
	}

	claimParentLease, claimEnvelope, subLeaseErr := buildTaskSubLeaseForClaim(ls.aggregate.Metadata(), rec)
	if subLeaseErr != nil {
		rollbackLeaseOnErr()
		return nil, nil, subLeaseErr
	}

	type actorPair struct {
		name  string
		vault *KeyVault
		pub   nex.Public
	}
	participants := []nex.Public{coordPub, workerPub}
	admitActors := []actorPair{
		{RoleCoordinator, ls.vault, coordPub},
		{assignee, ls.vault, workerPub},
	}
	var subleaseDeciderPub nex.Public
	if claimParentLease != nil {
		_, dPub, dErr := ls.vault.EnsureIdentity(subleaseDeciderVaultKey)
		if dErr != nil {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("ensure sublease decider identity: %w", dErr)
		}
		subleaseDeciderPub = dPub
		participants = append(participants, dPub)
		admitActors = append(admitActors, actorPair{subleaseDeciderVaultKey, ls.vault, dPub})
	}
	type witnessRoleMeta struct {
		name  string
		pubID string
	}
	var witnessMeta []witnessRoleMeta
	var reqWitnessPubIDs []string
	for _, wn := range witnessNames {
		wVault := ls.memberVaultLocked(wn)
		if wVault == nil {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("witness @%s keyvault missing", wn)
		}
		wPub, ok, err := wVault.PublicKey(wn)
		if err != nil || !ok {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("witness @%s identity missing", wn)
		}
		reqWitnessPubIDs = append(reqWitnessPubIDs, wPub.ID())
		witnessMeta = append(witnessMeta, witnessRoleMeta{name: wn, pubID: wPub.ID()})
		if wn != RoleCoordinator {
			participants = append(participants, wPub)
			admitActors = append(admitActors, actorPair{wn, wVault, wPub})
		}
	}

	effectiveDissentPolicy := rec.DissentPolicy
	if effectiveDissentPolicy == "" {
		effectiveDissentPolicy = "block"
	}
	if !rec.DissentPolicyExplicit && effectiveDissentPolicy == "block" && len(reqWitnessPubIDs) >= 2 {
		effectiveDissentPolicy = "block_fast"
	}

	var preResolvedDeps []nex.TaskDependency
	hasPendingDeps := len(rec.PendingDeps) > 0
	if hasPendingDeps {
		pinned, depsReady, pinErr := ls.resolvePinnedDepsLocked(rec)
		if pinErr != nil {
			rollbackLeaseOnErr()
			return nil, nil, pinErr
		}
		if !depsReady {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("task %q is blocked waiting on upstream dependencies", taskName)
		}
		preResolvedDeps = pinned
	}

	h := ls.aggregate.Height()
	if h < 2 {
		h = 2
	}
	ls.aggregate.AdvanceCommitmentHeight(h + 1)
	expectedGen := rec.Generation
	nextGen := expectedGen + 1
	workBy := h + 10000
	returnBy := h + 20000
	leaseUntil := h + 25000

	goalID := ls.aggregate.NexumGoalID()
	taskID := rec.TaskID
	vault := ls.vault
	claimInput := lifecycle.ClaimCommit{
		TaskName: taskName, GoalID: goalID, TaskID: taskID, Expected: lifecycle.VersionOf(rec),
		Height: h, WorkBy: workBy, ReturnBy: returnBy, LeaseUntil: leaseUntil,
		TokenLimit: defaultProtocolTokenResourceLimit, Coordinator: coordPub, Worker: workerPub,
		SubleaseDecider: subleaseDeciderPub, Participants: slices.Clone(participants),
		RequiredWitnessIDs: slices.Clone(reqWitnessPubIDs), DissentPolicy: effectiveDissentPolicy,
		ResolvedDependencies: slices.Clone(preResolvedDeps), ParentLease: claimParentLease, Envelope: claimEnvelope,
	}
	claimSigners := make(map[string]commitment.Signer, len(admitActors))
	for _, actor := range admitActors {
		claimInput.AdmitActors = append(claimInput.AdmitActors, lifecycle.ClaimActor{Name: actor.name, Public: actor.pub})
		claimSigners[actor.name] = memberSigner{actor.vault, actor.name}
	}
	for _, witness := range witnessMeta {
		claimInput.Witnesses = append(claimInput.Witnesses, lifecycle.ClaimWitness{Name: witness.name, PublicID: witness.pubID})
	}

	rootID := ls.swarmID
	if ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().RootSwarmID != "" {
		rootID = ls.aggregate.Lineage().RootSwarmID
	}
	checkpoint := claimCheckpoint{Version: 1, Caller: caller,
		Member: lifecycle.MemberIdentity{Name: assignee, ConversationID: assigneeConvID, PublicID: assigneeMem.PublicID, CreatedAt: assigneeMem.CreatedAt},
		Commit: claimInput, Witnesses: slices.Clone(witnessNames), Transport: assigneeTransport, BypassLocalPaths: bypassLocalPathIndex, SuppressWake: req.SuppressWake}
	journal := m.operationJournal
	if journal != nil {
		if err := ls.persistDurableProjectionLocked(); err != nil {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("persist claim preconditions: %w", err)
		}
	}
	// The reservation and provisional path lease protect the detached command
	// while its intent, protocol receipt, and recovery checkpoint are persisted.
	ls.mu.Unlock()

	var claimReceipt lifecycle.ClaimReceipt
	claimOperation, ioErr := beginJournaledClaim(journal, ls.swarmID, rootID, checkpoint)
	if ioErr == nil {
		stores, _, releaseStores, sErr := ls.residency.Acquire()
		if sErr != nil {
			ioErr = fmt.Errorf("acquire swarm stores for claim %q: %w", taskName, sErr)
		} else {
			claimReceipt, ioErr = (commitment.ClaimAdapter{Stores: stores, Signers: claimSigners, Claims: vault}).CommitClaim(claimInput)
			if ioErr == nil && claimOperation != nil {
				ioErr = commitment.VerifyClaimReceipt(stores, vault, claimInput, claimReceipt)
				if ioErr == nil {
					ioErr = claimOperation.saveReceipt(claimReceipt)
				}
			}
			releaseStores()
		}
	}
	lease, head := claimReceipt.Lease, claimReceipt.ProtocolHead

	// Re-acquire ls.mu and re-verify active swarm + (Generation, ProtocolHead, Status) before committing in-memory state.
	ls.mu.Lock()
	failClaim := func(cause error) (*TaskRecord, *wakeRequest, error) {
		if claimOperation != nil {
			return nil, nil, m.retainClaimLocked(ls, claimOperation, opTok, executionReservation, cause)
		}
		rollbackLeaseOnErr()
		return nil, nil, cause
	}
	if ioErr != nil {
		return failClaim(ioErr)
	}
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return failClaim(fmt.Errorf("swarm %q is no longer active during claim of %q", ls.swarmID, taskName))
	}
	rec = ls.aggregate.Task(taskName)
	if !claimInput.Expected.Matches(rec) {
		return failClaim(fmt.Errorf("task %q state changed concurrently during claim", taskName))
	}
	if claimOperation != nil && !checkpoint.Member.MatchesEnrollment(ls.aggregate.Member(assignee)) {
		return failClaim(fmt.Errorf("claim assignee identity changed during commitment"))
	}
	if bypassLocalPathIndex && m != nil && m.pathIndex != nil && (len(rec.OwnedPaths) > 0 || len(rec.ReadPaths) > 0) {
		m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), taskName)
	}

	now := time.Now().UTC()
	if claimOperation != nil {
		now = claimOperation.saved.ProjectedAt
	}
	if m != nil && m.dynamicModel != nil {
		m.dynamicModel.applyPreparedTaskStartLocked(ls, caller, ClaimTaskRequest{
			SwarmID:  ls.aggregate.SwarmID(),
			TaskName: taskName,
			Assignee: assignee,
		})
	}
	if curMem := ls.aggregate.Member(assignee); curMem != nil {
		assigneeModelEnum = nonEmpty(curMem.ModelEnum, assigneeModelEnum)
	}
	reworkNotes := buildClaimReworkNotes(wakeReasonOverride, nextGen, rec.ResolutionReason, rec.Reviews)
	claimResult, transitionErr := ls.aggregate.CommitClaim(taskName, opTok, lifecycle.ClaimTransition{
		Expected: claimInput.Expected, Assignee: assignee, Witnesses: witnessNames,
		DissentPolicy: effectiveDissentPolicy, Height: h, WorkBy: workBy, ReturnBy: returnBy,
		Receipt: claimReceipt, Now: now,
	})
	if transitionErr != nil {
		return failClaim(transitionErr)
	}
	rec = claimResult.Task
	if ls.readyDispatchErr != nil {
		delete(ls.readyDispatchErr, taskName)
	}
	m.taskResources.SetExecution(resourceScope, executionReservation)

	ls.aggregate.Touch(now)
	ls.syncTaskSubscriptionsOnClaimLocked(rec, assignee, witnessNames)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	if ls.treeTracker != nil {
		tier := rec.CostTier
		if tier == "" {
			if curMem := ls.aggregate.Member(assignee); curMem != nil {
				tier = curMem.CostTier
			}
		}
		ls.treeTracker.RecordWeightedUnit(ls.swarmID, tier)
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, now)
	}
	if m != nil && m.dynamicModel != nil {
		m.dynamicModel.onTaskClaimedLocked(ls, rec, ls.aggregate.Member(assignee))
	}

	claimBoardMeta := map[string]string{
		"generation": fmt.Sprintf("%d", nextGen), "protocol_id": shortStr(lease.ProtocolID, 16), "witnesses": strings.Join(witnessNames, ","),
	}
	if claimOperation != nil {
		claimBoardMeta["operation_id"] = claimOperation.record.OperationID
	}
	if len(origPinnedWitnesses) > 0 && len(origPinnedWitnesses) <= len(witnessNames) {
		var healedPairs []string
		for i, oldW := range origPinnedWitnesses {
			if newW := witnessNames[i]; oldW != newW {
				healedPairs = append(healedPairs, oldW+"->"+newW)
			}
		}
		if len(healedPairs) > 0 {
			claimBoardMeta["healed_witnesses"] = strings.Join(healedPairs, ",")
		}
	}
	entry, boardErr := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "task_claimed",
		Author:   caller,
		Mentions: []string{assignee},
		TaskName: taskName,
		Text:     fmt.Sprintf("Leased task %q (gen %d) to @%s (witness: @%s)", taskName, nextGen, assignee, strings.Join(witnessNames, ", @")),
		Head:     head,
		Meta:     claimBoardMeta,
	})
	if assigneeTransport == TransportComlink {
		peer := assigneeMem.ComlinkPeer
		if curMem, activityErr := ls.aggregate.RecordClaimActivity(lifecycle.ObserveEnrollment(assigneeMem), taskName, lifecycle.VersionOf(rec), now); activityErr == nil {
			ls.dirtySet.MarkMember(assignee)
			if curMem.ComlinkPeer != "" {
				peer = curMem.ComlinkPeer
			}
		}
		if m != nil {
			m.recordRemotePeerTaskSlot(ls.swarmID, taskName, peer)
		}
	} else if m != nil {
		m.releaseRemotePeerTaskSlot(ls.swarmID, taskName)
	}
	if err := ls.finishJournaledClaimLocked(claimOperation, boardErr); err != nil {
		return failClaim(err)
	}
	if !deferPersist && claimOperation == nil {
		m.scheduleDirtyFlushLocked(ls)
	}
	if provisionalLeaseHeld && m != nil {
		m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
	}

	var wake *wakeRequest
	if assigneeTransport == TransportComlink {
		if m != nil {
			if disp := m.getFederationDispatcher(); disp != nil {
				if curMem := ls.aggregate.Member(assignee); curMem != nil {
					memCp := cloneMember(curMem)
					taskCp := cloneTask(rec)
					witsCp := slices.Clone(witnessNames)
					sid := ls.aggregate.SwarmID()
					m.dispatchRemote(ls, taskCp, memCp, false, func(ctx context.Context) error {
						if rdisp, ok := disp.(RemoteTaskReworkDispatcher); ok {
							return rdisp.DispatchRemoteTaskWithNotes(ctx, sid, memCp, taskCp, witsCp, reworkNotes)
						}
						return disp.DispatchRemoteTask(ctx, sid, memCp, taskCp, witsCp)
					})
				}
			}
		}
	} else if caller != assignee && !req.SuppressWake {
		reason := wakeReasonOverride
		if reason == "" {
			reason = fmt.Sprintf("leased task %q (gen %d)", taskName, nextGen)
		}
		actionPrompt := fmt.Sprintf("- Task %q (gen=%d, witness=@%s) leased to you. Purpose: %s | Criteria: %s",
			taskName, nextGen, strings.Join(witnessNames, ",@"), truncateWakeTaskText(rec.Purpose, maxWakeTaskTextLen), truncateWakeTaskText(rec.AcceptanceCriteria, maxWakeTaskTextLen))
		if len(rec.OwnedPaths) > 0 {
			actionPrompt += fmt.Sprintf(" | Owned paths: %s", strings.Join(rec.OwnedPaths, ", "))
		}
		if ctxNote := ls.formatContextRefsSnippetLocked(rec); ctxNote != "" {
			actionPrompt += " | " + ctxNote
		}
		if wakeReasonOverride != "" {
			actionPrompt += fmt.Sprintf(" | Rework notes: %s", truncateWakeTaskText(wakeReasonOverride, maxWakeTaskTextLen))
		}
		actionPrompt += fmt.Sprintf(" -> submit via `nex_work_report(swarm_id=%q, task_name=%q, content=\"...\", summary=\"...\", park=true)`.", ls.aggregate.SwarmID(), taskName)
		actionPrompt += rec.VerificationInstructions()
		wake = &wakeRequest{
			swarmID:      ls.aggregate.SwarmID(),
			memberName:   assignee,
			convID:       assigneeConvID,
			modelEnum:    assigneeModelEnum,
			seq:          entry.Seq,
			reason:       reason,
			actionPrompt: actionPrompt,
			urgent:       wakeReasonOverride != "",
			commitment:   true,
		}
	}
	return cloneTask(rec), wake, nil
}

// ClaimTask executes CoordinationStore.Claim with ExpectedGeneration CAS and commits ProtocolV2
// via a single ProtocolStore.Transact. Supports NextReady work-stealing, multi-witness preservation,
// least_loaded/round_robin/all_verifiers witness selection, and SuppressWake.
func (m *Manager) ClaimTask(req ClaimTaskRequest) (*TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	m.refreshCodexRouting()
	if m.dynamicModel != nil {
		m.dynamicModel.prepareClaimTask(ls, caller, req)
	}
	ls.mu.Lock()
	claimReq := req
	if claimReq.NextReady && strings.TrimSpace(claimReq.TaskName) == "" {
		assignee := normalizeMemberName(claimReq.Assignee)
		if assignee == "" {
			assignee = caller
		}
		var tried1, tried2 string
		for attempt := 0; attempt < 3; attempt++ {
			if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
				break
			}
			am := ls.aggregate.Member(assignee)
			if am == nil || am.State == MemberStateKilled {
				break
			}
			cand, _ := m.findNextReadyTaskLocked(ls, claimReq.TaskPrefix, nonEmpty(am.WorkspaceMode, WorkspaceInherit), memberCostRank(am), am)
			if cand == nil {
				break
			}
			if m.dynamicModel != nil && cand.Name != tried1 && cand.Name != tried2 &&
				m.dynamicModel.needsStartEvalLocked(ls, cand, am) &&
				!m.dynamicModel.hasPreparedStartLocked(ls.aggregate.SwarmID(), cand.Name, assignee, cand.Generation) {
				if tried1 == "" {
					tried1 = cand.Name
				} else {
					tried2 = cand.Name
				}
				evalSwarmID := ls.aggregate.SwarmID()
				candName := cand.Name
				ls.mu.Unlock()
				_, _ = m.dynamicModel.EvaluateTaskStart(context.Background(), evalSwarmID, candName, assignee)
				ls.mu.Lock()
				continue
			}
			claimReq.TaskName = cand.Name
			claimReq.NextReady = false
			break
		}
	}
	cp, wake, err := m.claimTaskLocked(ls, caller, claimReq, false, "", 0, false)
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if err != nil {
		return nil, err
	}
	m.scheduleActiveConvsSync()
	if wake != nil {
		m.waker.ScheduleEvent(*wake)
	}
	m.RecordMCPActivity(req.CallerConvID)
	return cp, nil
}

// ClaimNextReady dynamically claims the next ready TaskStatusUnclaimed task (strictly skipping
// waiting_deps, waiting_gate, blocked, unsatisfied GateDeps, tasks whose CostTier exceeds
// memberCostRank, and buckets blocked by freeze/verifier-reserve), returning Claimed=false, QueueEmpty=true cleanly when empty.
func (m *Manager) ClaimNextReady(req ClaimTaskRequest) (*ClaimTaskResult, error) {
	req.NextReady = true
	req.TaskName = ""
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	m.refreshCodexRouting()
	ls.mu.Lock()
	if ls.aggregate.Paused() {
		ls.mu.Unlock()
		return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
	}
	if pauseWakes, pausedNow := m.maybeTriggerAutoPauseLocked(ls, false); pausedNow {
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		m.scheduleActiveConvsSync()
		for _, wk := range pauseWakes {
			m.waker.ScheduleEvent(wk)
		}
		return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
	}
	assignee := normalizeMemberName(req.Assignee)
	if assignee == "" {
		assignee = caller
	}
	am := ls.aggregate.Member(assignee)
	wsMode := WorkspaceInherit
	myRank := 0
	if am != nil {
		if am.WorkspaceMode != "" {
			wsMode = am.WorkspaceMode
		}
		myRank = memberCostRank(am)
	}
	cand, readyTotal := m.findNextReadyTaskLocked(ls, req.TaskPrefix, wsMode, myRank, am)
	if cand == nil {
		ls.mu.Unlock()
		return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
	}

	const maxStartEvalAttempts = 3
	var tried1, tried2 string
	for attempt := 0; m.dynamicModel != nil && attempt < maxStartEvalAttempts; attempt++ {
		if cand.Name == tried1 || cand.Name == tried2 {
			break
		}
		if !m.dynamicModel.needsStartEvalLocked(ls, cand, am) {
			break
		}
		if m.dynamicModel.hasPreparedStartLocked(ls.aggregate.SwarmID(), cand.Name, assignee, cand.Generation) {
			break
		}
		if tried1 == "" {
			tried1 = cand.Name
		} else {
			tried2 = cand.Name
		}
		evalSwarmID := ls.aggregate.SwarmID()
		candName := cand.Name
		ls.mu.Unlock()
		_, _ = m.dynamicModel.EvaluateTaskStart(context.Background(), evalSwarmID, candName, assignee)
		ls.mu.Lock()
		if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
			ls.mu.Unlock()
			return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
		}
		am = ls.aggregate.Member(assignee)
		if am == nil || am.State == MemberStateKilled || ls.memberHasActiveTaskLeaseLocked(am.Name, "") {
			ls.mu.Unlock()
			return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
		}
		wsMode = nonEmpty(am.WorkspaceMode, WorkspaceInherit)
		myRank = memberCostRank(am)
		cand, readyTotal = m.findNextReadyTaskLocked(ls, req.TaskPrefix, wsMode, myRank, am)
		if cand == nil {
			ls.mu.Unlock()
			return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
		}
	}

	quotaReservation, switched, blocked := m.acquireStartQuotaForDispatchLocked(ls, am, cand.Name, annealMinRank(cand.CostTier), false)
	if blocked {
		ls.mu.Unlock()
		return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: readyTotal}, nil
	}

	quotaGeneration := cand.Generation + 1
	claimReq := req
	claimReq.TaskName = cand.Name
	claimReq.NextReady = false
	cp, wake, err := m.claimTaskLocked(ls, caller, claimReq, false, "", 0, false)
	eff := ls.takePostUnlockEffectsLocked()
	if err != nil {
		if errors.Is(err, ErrClaimOutcomeUnknown) {
			m.taskResources.SetQuota(resources.Scope{SwarmID: ls.swarmID, TaskName: cand.Name, Generation: quotaGeneration}, quotaReservation)
		} else {
			quotaReservation.Release(false)
		}
		if errors.Is(err, ErrQueueEmpty) {
			ls.mu.Unlock()
			m.runPostUnlockEffects(eff)
			return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
		}
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		return nil, err
	}
	if quotaReservation != nil {
		m.taskResources.SetQuota(resources.Scope{SwarmID: ls.swarmID, TaskName: cp.Name, Generation: cp.Generation}, quotaReservation)
	}
	if am = ls.aggregate.Member(assignee); am != nil {
		if !switched && am.HorizontalSwitches != 0 && memberUsesLocalAIMDQuota(am) {
			if next, rErr := ls.aggregate.ResetMemberHorizontalSwitches(lifecycle.ObserveMemberModel(am)); rErr == nil {
				*am = *next
			}
			ls.dirtySet.MarkMember(am.Name)
		}
		if am.WorkspaceMode != "" {
			wsMode = am.WorkspaceMode
		}
		myRank = memberCostRank(am)
	}
	_, remaining := m.findNextReadyTaskLocked(ls, req.TaskPrefix, wsMode, myRank, am)
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)

	m.scheduleActiveConvsSync()
	if wake != nil {
		m.waker.ScheduleEvent(*wake)
	}
	m.RecordMCPActivity(req.CallerConvID)
	return &ClaimTaskResult{
		Task:           cp,
		Claimed:        true,
		QueueEmpty:     false,
		RemainingReady: remaining,
	}, nil
}

// ClaimTasksBatch claims multiple tasks in one batched pass with a single state flush.
func (m *Manager) ClaimTasksBatch(swarmID, callerConvID string, reqs []ClaimTaskRequest) (*ClaimBatchResult, error) {
	if len(reqs) == 0 {
		return nil, errors.New("at least one claim request is required")
	}
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	res := &ClaimBatchResult{Claimed: make([]*TaskRecord, 0, len(reqs))}
	var wakes []wakeRequest

	m.refreshCodexRouting()
	if m.dynamicModel != nil {
		for _, r := range reqs {
			m.dynamicModel.prepareClaimTask(ls, caller, r)
		}
	}
	ls.mu.Lock()
	for _, r := range reqs {
		claimReq := r
		if m.dynamicModel != nil {
			if claimReq.NextReady && strings.TrimSpace(claimReq.TaskName) == "" {
				assignee := normalizeMemberName(claimReq.Assignee)
				if assignee == "" {
					assignee = caller
				}
				if am := ls.aggregate.Member(assignee); am != nil {
					if cand, _ := m.findNextReadyTaskLocked(ls, claimReq.TaskPrefix, nonEmpty(am.WorkspaceMode, WorkspaceInherit), memberCostRank(am), am); cand != nil {
						claimReq.TaskName = cand.Name
						claimReq.NextReady = false
					}
				}
			}
		}
		cp, wk, cErr := m.claimTaskLocked(ls, caller, claimReq, true, "", 0, false)
		if cErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", nonEmpty(r.TaskName, "next_ready"), cErr))
			continue
		}
		res.Claimed = append(res.Claimed, cp)
		if wk != nil {
			wakes = append(wakes, *wk)
		}
	}
	if len(res.Claimed) > 0 {
		m.scheduleDirtyFlushLocked(ls)
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)

	if len(res.Claimed) > 0 {
		m.scheduleActiveConvsSync()
	}
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	m.RecordMCPActivity(callerConvID)
	return res, nil
}
