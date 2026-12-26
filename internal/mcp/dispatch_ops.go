package mcp

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/discovery"
	"github.com/WillBeebe/nectere/v2/internal/nodesched"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func (e *Executor) dispatchVerifyRun(ctx context.Context, explicitSwarmID, callerConvID string, args map[string]any) (any, string, error) {
	if e.BuildBroker == nil {
		return nil, "", errors.New("build broker unavailable on this daemon")
	}
	if err := swarm.CheckForgedVerifyAuthorityArgs(args); err != nil {
		return nil, "", err
	}
	if e.Swarms != nil && strings.TrimSpace(callerConvID) != "" {
		e.Swarms.RecordMCPActivity(callerConvID)
	}

	argv := strSliceArg(args, "argv")
	if len(argv) == 0 {
		return nil, "", errors.New("argv is required (non-empty array of command tokens)")
	}

	var envMap map[string]string
	if rawEnv, ok := args["env"].(map[string]any); ok && len(rawEnv) > 0 {
		envMap = make(map[string]string, len(rawEnv))
		for k, v := range rawEnv {
			if s, ok := v.(string); ok {
				envMap[k] = s
			} else if v != nil {
				envMap[k] = fmt.Sprint(v)
			}
		}
	} else if rawEnvStr, ok := args["env"].(map[string]string); ok && len(rawEnvStr) > 0 {
		envMap = make(map[string]string, len(rawEnvStr))
		for k, v := range rawEnvStr {
			envMap[k] = v
		}
	}

	var timeout time.Duration
	if sec := intArg(args, "timeout_seconds"); sec > 0 {
		timeout = time.Duration(sec) * time.Second
	}

	var boundedValidity time.Duration
	if rawBV := strings.TrimSpace(strArg(args, "bounded_validity")); rawBV != "" {
		d, pErr := time.ParseDuration(rawBV)
		if pErr != nil || d < 0 {
			return nil, "", fmt.Errorf("invalid bounded_validity duration %q", rawBV)
		}
		boundedValidity = d
	} else if sec := intArg(args, "bounded_validity_seconds"); sec > 0 {
		boundedValidity = time.Duration(sec) * time.Second
	} else if ms := intArg(args, "bounded_validity_ms"); ms > 0 {
		boundedValidity = time.Duration(ms) * time.Millisecond
	}

	explicitSID := strings.TrimSpace(explicitSwarmID)
	resolvedSwarmID := explicitSID
	callerID := strings.TrimSpace(callerConvID)
	reqScope := strings.TrimSpace(strArg(args, "scope"))
	reqPrincipal := strings.TrimSpace(strArg(args, "principal"))
	effectiveScope := reqScope
	effectivePrincipal := reqPrincipal
	runCtx := ctx
	if vc, hasVC := buildbroker.VerifiedCallerFromContext(runCtx); hasVC && resolvedSwarmID == "" && strings.TrimSpace(vc.SwarmID) != "" {
		resolvedSwarmID = strings.TrimSpace(vc.SwarmID)
	}

	if _, hasVC := buildbroker.VerifiedCallerFromContext(runCtx); !hasVC && callerID != "" {
		findMemberInSnap := func(snap *swarm.SwarmSnapshot) (name, role string, killed, ok bool) {
			if snap == nil {
				return "", "", false, false
			}
			if snap.CoordinatorConvID == callerID {
				return swarm.RoleCoordinator, swarm.RoleCoordinator, false, true
			}
			for _, mem := range snap.Members {
				if mem != nil && mem.ConversationID == callerID {
					return mem.Name, mem.Role, mem.State == swarm.MemberStateKilled, true
				}
			}
			return "", "", false, false
		}
		isAncestorCoord := func(snap *swarm.SwarmSnapshot) bool {
			if e.Swarms == nil || snap == nil {
				return false
			}
			seen := make(map[string]bool)
			cur := snap
			for cur != nil && cur.Lineage != nil && strings.TrimSpace(cur.Lineage.ParentSwarmID) != "" {
				pid := strings.TrimSpace(cur.Lineage.ParentSwarmID)
				if seen[pid] {
					break
				}
				seen[pid] = true
				psnap, ok := e.Swarms.GetSwarm(pid)
				if !ok || psnap == nil {
					break
				}
				if psnap.CoordinatorConvID == callerID {
					return true
				}
				cur = psnap
			}
			return false
		}
		bindSwarmMember := func(sid, memberName, memberRole string, killed bool) error {
			if killed {
				return fmt.Errorf("%w: member %q is not active in swarm %q", buildbroker.ErrUnauthorized, memberName, sid)
			}
			verifiedPrincipal := fmt.Sprintf("member:%s/%s", sid, memberName)
			if reqScope != "" && reqScope != sid && reqScope != "swarm:"+sid {
				return fmt.Errorf("%w: scope %q does not match verified swarm %q", buildbroker.ErrUnauthorized, reqScope, sid)
			}
			if reqPrincipal != "" && reqPrincipal != memberName && reqPrincipal != verifiedPrincipal {
				return fmt.Errorf("%w: principal %q does not match verified member %q", buildbroker.ErrUnauthorized, reqPrincipal, memberName)
			}
			if effectiveScope == "" {
				effectiveScope = sid
			}
			resolvedSwarmID = sid
			effectivePrincipal = verifiedPrincipal
			runCtx = buildbroker.WithVerifiedCaller(runCtx, buildbroker.VerifiedCaller{
				Principal:    verifiedPrincipal,
				SwarmID:      sid,
				MemberName:   memberName,
				Role:         memberRole,
				RequireScope: true,
			})
			return nil
		}

		if explicitSID != "" {
			if e.Swarms == nil {
				return nil, "", fmt.Errorf("%w: swarm %q unavailable", buildbroker.ErrUnauthorized, explicitSID)
			}
			snap, ok := e.Swarms.GetSwarm(explicitSID)
			if !ok || snap == nil {
				return nil, "", fmt.Errorf("%w: swarm %q not found or caller not enrolled", buildbroker.ErrUnauthorized, explicitSID)
			}
			memberName, memberRole, killed, found := findMemberInSnap(snap)
			if !found && isAncestorCoord(snap) {
				memberName, memberRole, killed, found = swarm.RoleCoordinator, swarm.RoleCoordinator, false, true
			}
			if !found {
				return nil, "", fmt.Errorf("%w: caller is not an enrolled member of swarm %q", buildbroker.ErrUnauthorized, explicitSID)
			}
			if err := bindSwarmMember(explicitSID, memberName, memberRole, killed); err != nil {
				return nil, "", err
			}
		} else {
			type matchedMember struct {
				sid    string
				name   string
				role   string
				killed bool
				active bool
			}
			var memberMatches []matchedMember
			var coordMatches []matchedMember
			if e.Swarms != nil {
				// Use ListActiveSwarms first so active callers never hydrate cold historical DBs (N2).
				collectMatchesFromSnaps := func(snaps []*swarm.SwarmSnapshot) {
					for _, snap := range snaps {
						if snap == nil {
							continue
						}
						if name, role, killed, found := findMemberInSnap(snap); found {
							m := matchedMember{
								sid:    snap.SwarmID,
								name:   name,
								role:   role,
								killed: killed,
								active: snap.Status == swarm.SwarmStatusActive,
							}
							if role == swarm.RoleCoordinator {
								coordMatches = append(coordMatches, m)
							} else {
								memberMatches = append(memberMatches, m)
							}
						}
					}
				}
				collectMatchesFromSnaps(e.Swarms.ListActiveSwarms())
				if len(memberMatches) == 0 && len(coordMatches) == 0 {
					if sidHint, ok := e.Swarms.SwarmIDForConversation(callerID); ok && sidHint != "" {
						if snap, sOK := e.Swarms.GetSwarm(sidHint); sOK && snap != nil {
							collectMatchesFromSnaps([]*swarm.SwarmSnapshot{snap})
						}
					}
				}
			}
			switch {
			case len(memberMatches) > 0:
				chosen := memberMatches[0]
				for _, m := range memberMatches {
					if m.active && !m.killed && (reqScope == m.sid || reqScope == "swarm:"+m.sid) {
						chosen = m
						break
					}
					if m.active && !m.killed && (!chosen.active || chosen.killed) {
						chosen = m
					}
				}
				if err := bindSwarmMember(chosen.sid, chosen.name, chosen.role, chosen.killed); err != nil {
					return nil, "", err
				}
			case len(coordMatches) > 0:
				chosen := coordMatches[0]
				matchedReq := false
				for _, m := range coordMatches {
					if reqScope != "" && (reqScope == m.sid || reqScope == "swarm:"+m.sid) {
						chosen = m
						matchedReq = true
						break
					}
					if m.active && !chosen.active {
						chosen = m
					}
				}
				if reqScope != "" && !matchedReq {
					return nil, "", fmt.Errorf("%w: scope %q does not match any swarm coordinated by caller", buildbroker.ErrUnauthorized, reqScope)
				}
				if err := bindSwarmMember(chosen.sid, chosen.name, chosen.role, chosen.killed); err != nil {
					return nil, "", err
				}
			default:
				// Genuine solo non-swarm conversation: never promote to wildcard IsOperator.
				// Scope is restricted strictly to the caller's own conversation principal.
				convPrincipal := "conv:" + callerID
				if reqPrincipal != "" && reqPrincipal != convPrincipal {
					return nil, "", fmt.Errorf("%w: principal %q does not match verified solo conversation %q", buildbroker.ErrUnauthorized, reqPrincipal, convPrincipal)
				}
				if reqScope != "" && reqScope != convPrincipal {
					return nil, "", fmt.Errorf("%w: solo conversation cannot access external scope %q", buildbroker.ErrUnauthorized, reqScope)
				}
				effectivePrincipal = convPrincipal
				if effectiveScope == "" && buildbroker.RunClass(strArg(args, "run_class")) != buildbroker.RunClassUnclassified {
					effectiveScope = convPrincipal
				}
				runCtx = buildbroker.WithVerifiedCaller(runCtx, buildbroker.VerifiedCaller{
					Principal:  convPrincipal,
					IsOperator: false,
				})
			}
		}
	}

	wsDir := normalizeVerifyWorkspaceDir(strArg(args, "workspace_dir"))
	if wsDir == "" && e.Swarms != nil {
		wsDir = e.inferVerifyWorkspaceDir(resolvedSwarmID, callerConvID)
	}

	var callerMeta map[string]string
	if e.Swarms != nil {
		authSwarmID := strings.TrimSpace(explicitSwarmID)
		if authSwarmID == "" {
			authSwarmID = resolvedSwarmID
		}
		authRes, authErr := e.Swarms.ResolveVerifyAuthority(swarm.VerifyAuthorityRequest{
			CallerConvID:    callerConvID,
			ExplicitSwarmID: authSwarmID,
			TaskName:        strArg(args, "task_name"),
			WorkspaceDir:    wsDir,
		})
		if authErr != nil {
			if authRes.HardDeny || e.Swarms.TurnLoop() != nil {
				return nil, "", authErr
			}
			callerMeta = swarm.DeniedVerifyCallerMeta()
		} else if authRes.Authorized {
			callerMeta = authRes.CallerMeta
			if resolvedSwarmID == "" && authRes.SwarmID != "" {
				resolvedSwarmID = authRes.SwarmID
			}
		}
	}
	if wsDir == "" {
		return nil, "", errors.New("workspace_dir is required (or pass swarm_id with an active workspace)")
	}

	// Security: never forward untrusted caller-supplied tree_sha256 or pkg_closure_hash;
	// BuildBroker always computes workspace tree and package closure digests server-side.
	req := buildbroker.RunRequest{
		WorkspaceDir:       wsDir,
		WorkspaceKey:       strArg(args, "workspace_key"),
		BaseCommitSHA:      strArg(args, "base_commit_sha"),
		Argv:               argv,
		Env:                envMap,
		Timeout:            timeout,
		BypassCache:        boolArg(args, "bypass_cache"),
		CallerMeta:         callerMeta,
		RunClass:           buildbroker.RunClass(strArg(args, "run_class")),
		RepetitionID:       strArg(args, "repetition_id"),
		Scope:              effectiveScope,
		Principal:          effectivePrincipal,
		PolicyDigest:       strArg(args, "policy_digest"),
		TrustedRunners:     strSliceArg(args, "trusted_runners"),
		SiblingModuleRoots: strSliceArg(args, "sibling_module_roots"),
		GeneratedInputs:    strSliceArg(args, "generated_inputs"),
		EmbeddedInputs:     strSliceArg(args, "embedded_inputs"),
		BoundedValidity:    boundedValidity,
		AllowBoundedReuse:  boolArg(args, "allow_bounded_reuse"),
		MutableInputs:      boolArg(args, "mutable_inputs"),
		OutputRelPath:      strArg(args, "output_rel_path"),
	}
	res, err := e.BuildBroker.Run(runCtx, req)
	if err != nil {
		return nil, "", err
	}
	if e.Swarms != nil && res.Receipt.ExitCode == 0 {
		notifySwarmID := strings.TrimSpace(explicitSwarmID)
		if notifySwarmID == "" {
			notifySwarmID = resolvedSwarmID
		}
		e.Swarms.NotifyVerifyRunReceipt(notifySwarmID, wsDir, argv, res.Receipt)
	}

	pubHex := hex.EncodeToString(e.BuildBroker.PublicKey())
	out := map[string]any{
		"receipt":               res.Receipt,
		"cache_key":             res.CacheKey,
		"manifest_cache_key":    res.ManifestCacheKey,
		"flight_key":            res.FlightKey,
		"input_manifest_sha256": res.InputManifestSHA256,
		"run_class":             res.RunClass,
		"repetition_id":         res.RepetitionID,
		"scope":                 res.Scope,
		"reusable":              res.Reusable,
		"cache_hit":             res.CacheHit,
		"coalesced":             res.Coalesced,
		"shared":                res.Shared,
		"shared_count":          res.SharedCount,
		"capacity":              res.Capacity,
		"effective_cap":         res.EffectiveCap,
		"broker_public_key":     pubHex,
	}
	sigHex := hex.EncodeToString(res.Receipt.Signature)
	statusTag := "PASS"
	if res.Receipt.ExitCode != 0 {
		statusTag = fmt.Sprintf("EXIT_%d", res.Receipt.ExitCode)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "BuildBroker [%s]: `%s` (exit=%d, duration=%dms, cache_hit=%t, coalesced=%t, cap=%d)\n",
		statusTag, strings.Join(res.Receipt.CommandArgv, " "), res.Receipt.ExitCode, res.Receipt.DurationMs,
		res.CacheHit, res.Coalesced, res.EffectiveCap)
	fmt.Fprintf(&b, "- **Receipt:** runner=`%s` tree=`%.12s` stdout=`%.12s` sig=`%.16s` pub=`%.16s`",
		res.Receipt.RunnerID, res.Receipt.TreeSHA256, res.Receipt.StdoutSHA256, sigHex, pubHex)
	if tail := strings.TrimSpace(res.Receipt.StdoutTail); tail != "" {
		b.WriteString("\n\n```\n")
		b.WriteString(tail)
		b.WriteString("\n```")
	}
	return out, b.String(), nil
}

func normalizeVerifyWorkspaceDir(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(s, "file://") {
		if u, err := url.Parse(s); err == nil && u.Path != "" {
			return u.Path
		}
		return strings.TrimPrefix(s, "file://")
	}
	return s
}

func (e *Executor) inferVerifyWorkspaceDir(explicitSwarmID, callerConvID string) string {
	inspectSwarm := func(sid string) string {
		snap, ok := e.Swarms.GetSwarm(sid)
		if !ok || snap == nil || snap.Status != swarm.SwarmStatusActive {
			return ""
		}
		if callerConvID != "" {
			var enrolled *swarm.MemberRecord
			for _, mem := range snap.Members {
				if mem != nil && mem.ConversationID == callerConvID {
					enrolled = mem
					break
				}
			}
			if enrolled == nil || enrolled.State == swarm.MemberStateKilled {
				return ""
			}
			if enrolled.Worktree != nil && strings.TrimSpace(enrolled.Worktree.Path) != "" {
				return normalizeVerifyWorkspaceDir(enrolled.Worktree.Path)
			}
		}
		for _, uri := range snap.WorkspaceURIs {
			if p := normalizeVerifyWorkspaceDir(uri); p != "" {
				return p
			}
		}
		return ""
	}
	if explicitSwarmID != "" {
		return inspectSwarm(explicitSwarmID)
	}
	if callerConvID != "" {
		mems := e.Swarms.MembershipsForConversation(callerConvID)
		for i := len(mems) - 1; i >= 0; i-- {
			if p := inspectSwarm(mems[i].SwarmID); p != "" {
				return p
			}
		}
	}
	return ""
}

func (e *Executor) dispatchProofExport(swarmID string, args map[string]any) (any, string, error) {
	var req swarm.V3ExportProofsRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	v3Bundle, err := e.Swarms.ExportSwarmProofsWithV3(req)
	if err != nil {
		return nil, "", err
	}
	if _, prefsErr := e.applyInlineUIPrefsPatch(args); prefsErr != nil {
		return nil, "", prefsErr
	}
	txt := fmt.Sprintf("Exported Nexum v3.1.0 offline-verifiable proofs for `%s` (all_verified=%t, task_handoffs=%d, accord_bundles=%d, streaming=%d, causal_sod_verified=%t, epoch_chain_verified=%t, epoch_height=%d).",
		v3Bundle.SwarmID, v3Bundle.AllVerified, len(v3Bundle.TaskHandoffs), len(v3Bundle.AccordBundles),
		len(v3Bundle.StreamingWorkReports), v3Bundle.CausalSoDVerified, v3Bundle.EpochChainVerified, v3Bundle.EpochHeight)
	return v3Bundle, txt, nil
}

func formatBytesCompact(n uint64) string {
	if n == 0 {
		return "0B"
	}
	const gib = 1 << 30
	const mib = 1 << 20
	if n >= 10*gib {
		return fmt.Sprintf("%dG", (n+gib/2)/gib)
	}
	if n >= gib {
		return fmt.Sprintf("%.1fG", float64(n)/float64(gib))
	}
	if n >= mib {
		return fmt.Sprintf("%dM", (n+mib/2)/mib)
	}
	return fmt.Sprintf("%dK", (n+512)/1024)
}

func localSlotTelemetryFromSnapshot(snap swarm.FederationPeersSnapshot) (localActive, localMax, localFree int) {
	v := reflect.ValueOf(snap)
	if f := v.FieldByName("LocalMaxWorkers"); f.IsValid() && f.Kind() == reflect.Int {
		localMax = int(f.Int())
	}
	if f := v.FieldByName("LocalActiveWorkers"); f.IsValid() && f.Kind() == reflect.Int {
		localActive = int(f.Int())
	}
	if f := v.FieldByName("LocalFreeSlots"); f.IsValid() && f.Kind() == reflect.Int {
		localFree = int(f.Int())
	}
	return localActive, localMax, localFree
}

func (e *Executor) dispatchFederationPeers(ctx context.Context, args map[string]any) (any, string, error) {
	q := swarm.FederationPeerQuery{
		TargetFamily:           strArg(args, "target_family"),
		TargetBucket:           strArg(args, "target_bucket"),
		PreferredRole:          strArg(args, "preferred_role"),
		PreferredHostKind:      normalizeHostKindArg(strArg(args, "preferred_host_kind")),
		RequiredHostKind:       normalizeHostKindArg(strArg(args, "required_host_kind")),
		RequireGitRef:          boolArg(args, "require_git_ref"),
		RequireOnline:          boolArg(args, "require_online"),
		RequireVerifiedProfile: boolArg(args, "require_verified_profile"),
		MinFreeSlots:           intArg(args, "min_free_slots"),
		IncludeOffline:         boolArg(args, "include_offline"),
		RefreshProfiles:        boolArg(args, "refresh_profiles"),
		Limit:                  intArg(args, "limit"),
		NodeSelector:           strings.TrimSpace(strArg(args, "node_selector")),
		Tolerations:            strings.TrimSpace(strArg(args, "tolerations")),
		ShowLabels:             boolArg(args, "show_labels"),
	}
	if err := nodesched.ValidatePlacement(q.NodeSelector, "", q.Tolerations); err != nil {
		return nil, "", err
	}
	forumEnabled := boolArg(args, "forum")
	var forumInput []byte
	requestedLimit := q.Limit
	if forumEnabled {
		if q.RefreshProfiles {
			return nil, "", errors.New("forum filtering cannot refresh profiles")
		}
		configPath := strings.TrimSpace(os.Getenv("NECTERE_FORUM_INPUT"))
		if configPath == "" {
			return nil, "", errors.New("forum filtering requires NECTERE_FORUM_INPUT")
		}
		var readErr error
		forumInput, readErr = os.ReadFile(configPath)
		if readErr != nil {
			return nil, "", fmt.Errorf("read NECTERE_FORUM_INPUT: %w", readErr)
		}
		q.RequireOnline = true
		q.IncludeOffline = false
		if q.MinFreeSlots < 1 {
			q.MinFreeSlots = 1
		}
		q.RefreshProfiles = false
		q.Limit = 256 // directory's maximum snapshot size; filter before caller limit
	}
	if staleSec := intArg(args, "max_staleness_sec"); staleSec > 0 {
		q.MaxStaleness = time.Duration(staleSec) * time.Second
	}
	snap, err := e.Swarms.ListFederationPeers(ctx, q)
	if err != nil {
		return nil, "", err
	}
	if forumEnabled {
		if len(snap.Peers) >= 256 {
			return nil, "", errors.New("forum filtering: peer snapshot reached the 256-peer directory limit; complete ranking is unavailable")
		}
		live := make(map[string]bool, len(snap.Peers))
		byNumber := make(map[string]swarm.FederationPeerInfo, len(snap.Peers))
		for _, peer := range snap.Peers {
			if peer.Eligible && peer.Online && peer.FreeSlots > 0 {
				live[peer.PeerNumber] = true
				byNumber[peer.PeerNumber] = peer
			}
		}
		numbers, filterErr := discovery.LiveCandidates(forumInput, live, time.Now())
		if filterErr != nil {
			return nil, "", fmt.Errorf("forum filtering: %w", filterErr)
		}
		if requestedLimit <= 0 {
			requestedLimit = 50
		}
		if requestedLimit > 256 {
			requestedLimit = 256
		}
		filtered := make([]swarm.FederationPeerInfo, 0, len(numbers))
		for _, number := range numbers {
			if peer, ok := byNumber[number]; ok {
				filtered = append(filtered, peer)
				if len(filtered) == requestedLimit {
					break
				}
			}
		}
		snap.Peers = filtered
		snap.Count = len(filtered)
		snap.EligibleCount = len(filtered)
	}
	if _, prefsErr := e.applyInlineUIPrefsPatch(args); prefsErr != nil {
		return nil, "", prefsErr
	}
	effPolicy := strings.TrimSpace(e.Swarms.DefaultPlacementPolicy())
	var b strings.Builder
	if !snap.Configured {
		b.WriteString("Comlink federation bridge is not configured on this daemon (0 peers).")
		if effPolicy != "" {
			fmt.Fprintf(&b, " mesh_placement_policy=%s", effPolicy)
		}
		return snap, b.String(), nil
	}
	switch snap.BridgeState {
	case "connecting", "reconnecting", "unavailable":
		switch snap.BridgeState {
		case "connecting":
			b.WriteString("Comlink federation bridge is connecting.")
		case "reconnecting":
			b.WriteString("Comlink federation bridge is reconnecting")
			var parts []string
			if snap.ReconnectAttempt > 0 {
				parts = append(parts, fmt.Sprintf("attempt %d", snap.ReconnectAttempt))
			}
			if lastErr := strings.TrimSpace(snap.LastError); lastErr != "" {
				parts = append(parts, "last error: "+lastErr)
			}
			if nextRetry := strings.TrimSpace(snap.NextRetryAt); nextRetry != "" {
				parts = append(parts, "next_retry_at="+nextRetry)
			}
			if len(parts) > 0 {
				fmt.Fprintf(&b, " (%s)", strings.Join(parts, ", "))
			}
			b.WriteString(".")
		case "unavailable":
			b.WriteString("Comlink federation bridge is unavailable")
			if lastErr := strings.TrimSpace(snap.LastError); lastErr != "" {
				fmt.Fprintf(&b, " (last error: %s)", lastErr)
			}
			b.WriteString(".")
		}
		if effPolicy != "" {
			fmt.Fprintf(&b, " mesh_placement_policy=%s", effPolicy)
		}
		if len(snap.Peers) == 0 {
			return snap, b.String(), nil
		}
		b.WriteString("\n")
	}
	remoteFree, remoteMax := 0, 0
	for _, p := range snap.Peers {
		remoteFree += p.FreeSlots
		remoteMax += p.MaxLocalWorkers
	}
	fmt.Fprintf(&b, "Comlink Federation Peers: %d/%d eligible (%d total) | remote_free=%d/%d",
		snap.EligibleCount, snap.Count, snap.Count, remoteFree, remoteMax)
	if localActive, localMax, localFree := localSlotTelemetryFromSnapshot(snap); localMax > 0 {
		fmt.Fprintf(&b, " local_free=%d/%d (%d busy)", localFree, localMax, localActive)
	}
	fmt.Fprintf(&b, " max_calls=%d dual_lane=%v outcomes_v1=%v",
		snap.MaxCalls, snap.DualLaneEnabled, snap.OutcomesNegotiated)
	if snap.HostLabel != "" {
		fmt.Fprintf(&b, " host_label=%q", snap.HostLabel)
	}
	if snap.SelfNumber != "" {
		shortSelf := snap.SelfNumber
		if len(shortSelf) > 16 {
			shortSelf = shortSelf[:16]
		}
		fmt.Fprintf(&b, " self=%s", shortSelf)
	}
	if effPolicy != "" {
		fmt.Fprintf(&b, " mesh_placement_policy=%s", effPolicy)
	}
	b.WriteString("\n")
	for _, p := range snap.Peers {
		shortID := strings.TrimSpace(p.PeerShortID)
		if shortID == "" {
			shortID = strings.TrimSpace(p.PeerNumber)
			if len(shortID) > 16 {
				shortID = shortID[:16]
			}
		}
		hostLabel := strings.TrimSpace(p.HostLabel)
		if hostLabel != "" {
			fmt.Fprintf(&b, "- %s (`%s`)", hostLabel, shortID)
		} else {
			fmt.Fprintf(&b, "- `%s`", shortID)
		}

		status := "ineligible"
		if p.Eligible {
			status = "eligible"
		} else if p.IneligibleReason != "" {
			status = "ineligible:" + p.IneligibleReason
		}
		fmt.Fprintf(&b, " state=%s (%s)", p.State, status)
		if !p.Eligible && p.IneligibleReason != "" {
			fmt.Fprintf(&b, " ineligible_reason=%s", p.IneligibleReason)
		}
		fmt.Fprintf(&b, " score=%d free_slots=%d/%d role=%s",
			p.Score, p.FreeSlots, p.MaxLocalWorkers, nonEmpty(p.RoleHint, "general"))

		if p.CPUCores > 0 || p.CPUIdlePct > 0 {
			if p.CPUCores > 0 {
				fmt.Fprintf(&b, " cpu=%dc", p.CPUCores)
			}
			fmt.Fprintf(&b, " idle=%d%%", p.CPUIdlePct)
		}
		if p.Load1mMilli > 0 {
			fmt.Fprintf(&b, " load=%.2f", float64(p.Load1mMilli)/1000.0)
		}
		if p.CPUPressureSomeAvg10Milli > 0 {
			fmt.Fprintf(&b, " psi=%.1f%%", float64(p.CPUPressureSomeAvg10Milli)/1000.0)
		}
		if p.MemAvailBytes > 0 || p.MemTotalBytes > 0 || p.SwapUsedBytes > 0 {
			if p.MemTotalBytes > 0 {
				fmt.Fprintf(&b, " ram=%s/%s", formatBytesCompact(p.MemAvailBytes), formatBytesCompact(p.MemTotalBytes))
			} else {
				fmt.Fprintf(&b, " ram=%s", formatBytesCompact(p.MemAvailBytes))
			}
			fmt.Fprintf(&b, " swap=%s", formatBytesCompact(p.SwapUsedBytes))
		}
		if p.DiskFreeBytes > 0 {
			fmt.Fprintf(&b, " disk=%s", formatBytesCompact(p.DiskFreeBytes))
		}
		if p.InboundMax > 0 || p.InboundActive > 0 {
			fmt.Fprintf(&b, " exec=%d/%d", p.InboundActive, p.InboundMax)
		}

		fmt.Fprintf(&b, " dual_lane_ready=%t dual_lane_active=%t accepts_self=%t",
			p.DualLaneReady, p.DualLaneActive, p.AcceptsSelf)
		if p.AllowedParent {
			b.WriteString(" allowed_parent=true")
		}
		if p.GoCacheWarm {
			b.WriteString(" gocache=warm")
		}
		if len(p.WarmRepoFingerprints) > 0 {
			fmt.Fprintf(&b, " warm_repos=%d", len(p.WarmRepoFingerprints))
		}
		if len(p.AvailableTools) > 0 {
			fmt.Fprintf(&b, " tools=[%s]", strings.Join(p.AvailableTools, ","))
		}
		if p.ProfileName != "" {
			fmt.Fprintf(&b, " profile=%q(verified=%v)", p.ProfileName, p.ProfileVerified)
		}
		if p.SupportsGitRefRemote {
			b.WriteString(" git_ref=true")
		}
		if p.RTTMs > 0 {
			fmt.Fprintf(&b, " rtt=%dms", p.RTTMs)
		}
		if len(p.NodeLabels) > 0 {
			pairs := make([]string, 0, len(p.NodeLabels))
			for k, v := range p.NodeLabels {
				pairs = append(pairs, k+"="+v)
			}
			sort.Strings(pairs)
			fmt.Fprintf(&b, " labels=[%s]", strings.Join(pairs, ","))
		}
		if len(p.NodeTaints) > 0 {
			fmt.Fprintf(&b, " taints=[%s]", strings.Join(p.NodeTaints, ","))
		}
		b.WriteString("\n")
	}
	return snap, b.String(), nil
}

func (e *Executor) dispatchExternalEffect(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	if strings.TrimSpace(callerConvID) == "" {
		return nil, "", errors.New("caller_conv_id is required for nex_external_effect")
	}
	dryRun := boolArg(args, "dry_run")
	namespace := strArg(args, "namespace")
	effectType := strArg(args, "effect_type")
	effectiveNS := nonEmpty(namespace, effectType)
	effectID := strArg(args, "effect_id")
	accordGateID := strArg(args, "accord_gate_id")
	accordID := strArg(args, "accord_id")
	accordHead := strArg(args, "accord_head")
	winningOpt := strArg(args, "winning_option_id")
	winningCommit := strArg(args, "winning_commitment")
	idempotencyKey := strArg(args, "idempotency_key")
	target := strArg(args, "target")
	taskName := strArg(args, "task_name")
	evidence := strArg(args, "evidence")
	phaseFilter := strArg(args, "phase")

	action := strings.ToLower(strings.TrimSpace(strArg(args, "action")))
	if action == "" {
		if dryRun {
			action = swarm.EffectActionIntend
		} else if effectiveNS != "" || accordID != "" || winningCommit != "" || effectID != "" {
			action = swarm.EffectActionApply
		} else {
			return nil, "", errors.New("nex_external_effect requires action (intend | apply | status | list | reconcile)")
		}
	}

	var payloadRaw json.RawMessage
	if rawPayload, ok := args["payload"]; ok && rawPayload != nil {
		if s, isStr := rawPayload.(string); isStr {
			trimmed := strings.TrimSpace(s)
			if trimmed != "" {
				if json.Valid([]byte(trimmed)) {
					payloadRaw = json.RawMessage(trimmed)
				} else {
					b, err := json.Marshal(trimmed)
					if err != nil {
						return nil, "", err
					}
					payloadRaw = json.RawMessage(b)
				}
			}
		} else {
			b, err := json.Marshal(rawPayload)
			if err != nil {
				return nil, "", err
			}
			payloadRaw = json.RawMessage(b)
		}
	}

	enqueueReq := swarm.EnqueueExternalEffectRequest{
		SwarmID:           swarmID,
		CallerConvID:      callerConvID,
		EffectID:          effectID,
		Namespace:         effectiveNS,
		Action:            nonEmpty(effectType, action),
		AccordGateID:      accordGateID,
		AccordID:          accordID,
		AccordHead:        accordHead,
		WinningOptionID:   winningOpt,
		WinningCommitment: winningCommit,
		TaskName:          taskName,
		IdempotencyKey:    idempotencyKey,
		EffectType:        effectType,
		Target:            target,
		Payload:           payloadRaw,
		Evidence:          evidence,
		DryRun:            dryRun,
	}

	switch action {
	case swarm.EffectActionIntend:
		rec, err := e.Swarms.EnqueueExternalEffect(ctx, enqueueReq)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Intended external effect `%s` (namespace=`%s`, phase=`%s`, digest=`%s`, dry_run=`%t`).",
			rec.EffectID, rec.Namespace, rec.Phase, shortReceiptHash(rec.Digest), rec.DryRun)
		return rec, txt, nil

	case swarm.EffectActionApply:
		hasSpecExtras := len(payloadRaw) > 0 || accordGateID != "" || accordID != "" || idempotencyKey != "" || target != "" || evidence != ""
		if effectID != "" && !hasSpecExtras {
			existing, gErr := e.Swarms.GetExternalEffect(swarmID, callerConvID, effectID)
			if gErr == nil && existing != nil {
				if dryRun {
					txt := fmt.Sprintf("Dry-run external effect `%s` (namespace=`%s`, phase=`%s`, digest=`%s`).",
						existing.EffectID, existing.Namespace, existing.Phase, shortReceiptHash(existing.Digest))
					return existing, txt, nil
				}
				rec, err := e.Swarms.ApplyExternalEffect(ctx, swarm.ApplyExternalEffectRequest{
					SwarmID:      swarmID,
					CallerConvID: callerConvID,
					EffectID:     effectID,
					Namespace:    effectiveNS,
				})
				if err != nil {
					return rec, "", err
				}
				txt := fmt.Sprintf("Applied external effect `%s` (namespace=`%s`, phase=`%s`, attempts=%d, fence_gen=%d, receipt=`%s`).",
					rec.EffectID, rec.Namespace, rec.Phase, rec.Attempts, rec.FenceGeneration, shortReceiptHash(rec.ReceiptHash))
				return rec, txt, nil
			}
			if errors.Is(gErr, swarm.ErrExternalEffectUnauthorized) || effectiveNS == "" {
				return nil, "", gErr
			}
		}
		intended, err := e.Swarms.EnqueueExternalEffect(ctx, enqueueReq)
		if err != nil {
			return nil, "", err
		}
		if dryRun {
			txt := fmt.Sprintf("Dry-run external effect `%s` (namespace=`%s`, phase=`%s`, digest=`%s`).",
				intended.EffectID, intended.Namespace, intended.Phase, shortReceiptHash(intended.Digest))
			return intended, txt, nil
		}
		rec, err := e.Swarms.ApplyExternalEffect(ctx, swarm.ApplyExternalEffectRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			EffectID:     intended.EffectID,
			Namespace:    intended.Namespace,
		})
		if err != nil {
			return rec, "", err
		}
		txt := fmt.Sprintf("Applied external effect `%s` (namespace=`%s`, phase=`%s`, attempts=%d, fence_gen=%d, receipt=`%s`).",
			rec.EffectID, rec.Namespace, rec.Phase, rec.Attempts, rec.FenceGeneration, shortReceiptHash(rec.ReceiptHash))
		return rec, txt, nil

	case swarm.EffectActionStatus:
		if effectID == "" && idempotencyKey != "" && effectiveNS != "" {
			effectID = swarm.DeriveExternalEffectID(effectiveNS, "", idempotencyKey, "", target, "")
		}
		if effectID == "" {
			return nil, "", errors.New("effect_id is required for nex_external_effect action=\"status\"")
		}
		rec, err := e.Swarms.GetExternalEffect(swarmID, callerConvID, effectID)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("External effect `%s`: phase=`%s` (adapter=`%s`, namespace=`%s`, attempts=%d, confirmed=`%t`, fence_gen=%d, digest=`%s`)",
			rec.EffectID, rec.Phase, rec.AdapterPhase, rec.Namespace, rec.Attempts, rec.Confirmed, rec.FenceGeneration, shortReceiptHash(rec.Digest))
		if rec.QuarantineReason != "" {
			txt += fmt.Sprintf(" [quarantined: %s]", rec.QuarantineReason)
		}
		return rec, txt, nil

	case swarm.EffectActionList:
		recs, err := e.Swarms.ListExternalEffects(swarmID, callerConvID, effectiveNS, phaseFilter)
		if err != nil {
			return nil, "", err
		}
		var b strings.Builder
		fmt.Fprintf(&b, "External effects for `%s` (**%d** record(s)):\n", swarmID, len(recs))
		for _, r := range recs {
			fmt.Fprintf(&b, "- `%s` [%s] phase=`%s` attempts=%d confirmed=%t fence_gen=%d digest=`%s`",
				r.EffectID, r.Namespace, r.Phase, r.Attempts, r.Confirmed, r.FenceGeneration, shortReceiptHash(r.Digest))
			if r.QuarantineReason != "" {
				fmt.Fprintf(&b, " (quarantined: %s)", r.QuarantineReason)
			}
			b.WriteString("\n")
		}
		return map[string]any{"count": len(recs), "effects": recs}, b.String(), nil

	case swarm.EffectActionReconcile:
		reconcileNS := nonEmpty(effectiveNS, "*")
		if _, err := e.Swarms.AuthorizeExternalEffectCaller(swarmID, callerConvID, swarm.EffectActionReconcile, reconcileNS); err != nil {
			return nil, "", err
		}
		var (
			rep *swarm.ReconcileEffectsReport
			err error
		)
		if effectiveNS != "" {
			rep, err = e.Swarms.ReconcilePendingEffectsForNamespace(ctx, swarmID, effectiveNS)
		} else {
			rep, err = e.Swarms.ReconcilePendingEffects(ctx, swarmID)
		}
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Reconciled pending effects for `%s` (fence_gen=%d, checked=%d, confirmed=%d, replayed=%d, quarantined=%d).",
			rep.SwarmID, rep.FenceGeneration, rep.Checked, rep.Confirmed, rep.Replayed, rep.Quarantined)
		return rep, txt, nil

	default:
		return nil, "", fmt.Errorf("unsupported nex_external_effect action %q (want intend, apply, status, list, or reconcile)", action)
	}
}

func (e *Executor) dispatchBudgetTransfer(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	var req swarm.BudgetTransferRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	res, err := e.Swarms.BudgetTransfer(req)
	if err != nil {
		return nil, "", err
	}
	var txt string
	if res.Receipt != nil {
		txt = fmt.Sprintf("ChargeLedger `%s`: %d tokens `%s` -> `%s` (seq=%d, child_grants=%d/%d, conservation=%t, signed=%t, hash=`%.12s`, state_root=`%.12s`).",
			res.Action, res.Receipt.Amount, res.Receipt.FromScope, res.Receipt.ToScope,
			res.Seq, res.ChildGrantsTotal, res.RootMaxTokens, res.ConservationOK, res.Receipt.Signed,
			res.Receipt.Hash, res.StateRoot)
	} else {
		txt = fmt.Sprintf("ChargeLedger `status` (root=`%s`, max=%d, child_grants=%d, seq=%d, conservation=%t, receipt_chain=%t, state_root=`%.12s`).",
			res.RootSwarmID, res.RootMaxTokens, res.ChildGrantsTotal, res.Seq,
			res.ConservationOK, res.ReceiptChainOK, res.StateRoot)
	}
	return res, txt, nil
}

func (e *Executor) dispatchSteer(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	var req swarm.SteerRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	res, err := e.Swarms.Steer(req)
	if err != nil {
		return nil, "", err
	}
	var txt string
	switch res.Action {
	case "set":
		d := res.Directive.Signed.Directive
		txt = fmt.Sprintf("Signed steering directive `%s` (L%d op=%s epoch=%d pri=%d, payload=`%.12s`, L0=`%.12s`).",
			d.DirectiveID, d.Layer, d.Op, d.Epoch, d.Priority, d.PayloadSHA256, res.ConstitutionalL0Hash)
		if summary := formatSteerTelemetrySummary(res.Telemetry); summary != "" {
			txt += "\n" + summary
		}
	case "revoke":
		d := res.Directive.Signed.Directive
		txt = fmt.Sprintf("Revoked steering directive `%s` (L%d epoch=%d, L0=`%.12s`).",
			d.DirectiveID, d.Layer, d.Epoch, res.ConstitutionalL0Hash)
	case "compose":
		txt = fmt.Sprintf("Composed steering context stack: **%d** active layer(s), eff=`%.12s`, L0=`%.12s`.",
			len(res.Layers), res.EffectiveContextHash, res.ConstitutionalL0Hash)
		if summary := formatSteerTelemetrySummary(res.Telemetry); summary != "" {
			txt += "\n" + summary
		}
		if res.RenderedContext != "" {
			txt += "\n" + res.RenderedContext
		}
	default:
		txt = fmt.Sprintf("Steering directives for `%s`: **%d** persisted (epoch=%d, L0=`%.12s`).",
			res.SwarmID, len(res.Directives), res.SteeringEpoch, res.ConstitutionalL0Hash)
	}
	for _, w := range res.Warnings {
		txt += "\n[STEERING WARNING] " + w
	}
	return res, txt, nil
}

func formatSteerTelemetrySummary(tel *swarm.SteerTelemetry) string {
	if tel == nil {
		return ""
	}
	var layerParts []string
	for _, ls := range tel.LayerStats {
		part := fmt.Sprintf("L%d:%d(%dB)", ls.Layer, ls.DirectiveCount, ls.Bytes)
		if ls.ShadowedCount > 0 {
			part += fmt.Sprintf("[shadowed=%d]", ls.ShadowedCount)
		}
		layerParts = append(layerParts, part)
	}
	layerText := "none"
	if len(layerParts) > 0 {
		layerText = strings.Join(layerParts, ",")
	}
	return fmt.Sprintf("Telemetry: composed=%d/%d active=%d shadowed=%d (pri>=100:%d) bytes=%d/%d layers=[%s]",
		tel.ComposedDirectives, tel.MatchedDirectives, tel.ActiveDirectives, tel.ShadowedCount, tel.HighPriorityShadowed,
		tel.RenderedBytes, tel.SoftByteBudget, layerText)
}

func (e *Executor) dispatchDecisionEval(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	if e == nil || e.Swarms == nil {
		return nil, "", errors.New("swarm manager unavailable")
	}
	var req swarm.DecisionEvalRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	prompt := strings.TrimSpace(strArg(args, "prompt"))
	ctxText := strings.TrimSpace(strArg(args, "context"))
	if swarmID == "" && callerConvID != "" {
		if resolved, err := e.Swarms.ResolveTargetSwarm(callerConvID, "", "nex_decision_eval", "", req.TaskName, ""); err == nil {
			swarmID = resolved
		}
	}
	req.SwarmID = nonEmpty(strings.TrimSpace(req.SwarmID), swarmID)
	combinedInput := nonEmpty(prompt, strings.TrimSpace(req.Input))
	if ctxText != "" {
		if combinedInput == "" {
			combinedInput = ctxText
		} else {
			combinedInput += "\n\ncontext:\n" + ctxText
		}
	}
	req.Input = combinedInput

	if req.Spec == nil && len(req.Questions) == 0 && combinedInput != "" {
		hookLow := strings.ToLower(strings.TrimSpace(req.Hook))
		switch hookLow {
		case decisions.HookCostRouter:
			spec := decisions.BuildCostRouterPrompt(decisions.CostRouterInput{
				TaskName:       req.TaskName,
				Purpose:        nonEmpty(prompt, combinedInput),
				ContextSummary: ctxText,
			})
			if req.Model != "" {
				spec.Request.Model = req.Model
			}
			req.Spec = &spec
		case decisions.HookDAGReflex:
			spec := decisions.BuildDAGReflexPrompt(decisions.DAGReflexInput{
				RunID:        req.SwarmID,
				NodeID:       req.TaskName,
				NodeName:     req.TaskName,
				ErrorMessage: nonEmpty(prompt, combinedInput),
				TaskSummary:  ctxText,
			})
			if req.Model != "" {
				spec.Request.Model = req.Model
			}
			req.Spec = &spec
		case decisions.HookDissentTriage:
			spec := decisions.BuildDissentTriagePrompt(decisions.DissentTriageInput{
				SwarmID:       req.SwarmID,
				TaskName:      req.TaskName,
				Assessment:    nonEmpty(prompt, combinedInput),
				ReportSummary: ctxText,
			})
			if req.Model != "" {
				spec.Request.Model = req.Model
			}
			req.Spec = &spec
		default:
			instr := nonEmpty(prompt, "Evaluate this decision request.")
			req.Questions = map[string]decisions.Question{
				"decision": {
					Instructions: []decisions.Content{decisions.NewTextContent(instr)},
					Noul: &decisions.NoulQuestion{
						Criteria: &decisions.NoulCriteria{
							TrueDescription:  "Yes / approve / actionable given the prompt and context.",
							FalseDescription: "No / reject / non-actionable given the prompt and context.",
						},
					},
				},
			}
			if req.PrimaryQID == "" {
				req.PrimaryQID = "decision"
			}
		}
	}

	res, err := e.Swarms.EvaluateDecision(ctx, req)
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Decision eval `hook=%s` source=`%s` ok=`%t`", nonEmpty(res.Hook, req.Hook), res.Source, res.OK)
	if res.PredictedLabel != "" {
		txt += fmt.Sprintf(" prediction=`%s` (conf=%.2f)", res.PredictedLabel, res.Confidence)
	}
	if res.Peer != "" {
		txt += fmt.Sprintf(" peer=`%s`", res.Peer)
	}
	if res.Error != "" {
		txt += fmt.Sprintf(" note=%q", res.Error)
	}
	return res, txt, nil
}
