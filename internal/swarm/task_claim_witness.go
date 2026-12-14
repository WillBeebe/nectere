package swarm

import (
	"slices"
	"sort"
	"strings"
	"time"
)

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
