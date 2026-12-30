package comlinkbridge

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"reflect"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func (h *InboundDaemonHandler) launchAsync(fn func(context.Context)) {
	if h == nil || fn == nil {
		return
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	ctx := h.execCtx
	if ctx == nil {
		ctx = context.Background()
	}
	h.execWG.Add(1)
	h.mu.Unlock()

	go func() {
		defer h.execWG.Done()
		fn(ctx)
	}()
}

// collectActiveSwarmStats summarizes active swarms without deep-cloning
// completed/cancelled swarms. It short-circuits BEFORE ListSwarmSummaries() using an
// atomic Manager.MutationSeq() + TTL cache (0 B/op on hit), falling back to a SwarmCounts()
// + TTL pre-check before touching ListSwarmSummaries() or GetSwarm().
func (h *InboundDaemonHandler) collectActiveSwarmStats() (activeSwarms int, activeWorkers int, allConvs []string, workspaceDirs []string) {
	if h == nil || h.swarms == nil {
		return 0, 0, nil, nil
	}
	now := h.clock()
	var (
		hasMutSeq bool
		mutSeq    uint64
	)
	if mp, ok := any(h.swarms).(swarmMutationSeqProvider); ok {
		hasMutSeq = true
		mutSeq = mp.MutationSeq()
		h.mu.Lock()
		if h.activeStatsCache.hasMutationSeq &&
			h.activeStatsCache.mutationSeq == mutSeq &&
			!h.activeStatsCache.capturedAt.IsZero() &&
			now.Sub(h.activeStatsCache.capturedAt) < activeSwarmStatsCacheTTL {
			cached := h.activeStatsCache
			h.mu.Unlock()
			return cached.activeCount, cached.activeWorkers, cached.allConvs, cached.workspaceDirs
		}
		h.mu.Unlock()
	}

	counts := h.swarms.SwarmCounts()
	if counts.Active == 0 {
		h.mu.Lock()
		h.activeStatsCache = activeSwarmStatsCache{
			hasMutationSeq: hasMutSeq,
			mutationSeq:    mutSeq,
			counts:         counts,
			capturedAt:     now,
		}
		h.mu.Unlock()
		return 0, 0, nil, nil
	}
	if !hasMutSeq {
		h.mu.Lock()
		if !h.activeStatsCache.hasMutationSeq &&
			h.activeStatsCache.counts == counts &&
			!h.activeStatsCache.capturedAt.IsZero() &&
			now.Sub(h.activeStatsCache.capturedAt) < activeSwarmStatsCacheTTL {
			cached := h.activeStatsCache
			h.mu.Unlock()
			return cached.activeCount, cached.activeWorkers, cached.allConvs, cached.workspaceDirs
		}
		h.mu.Unlock()
	}

	summaries := h.swarms.ListSwarmSummaries()
	activeIDs := make([]string, 0, counts.Active)
	hasher := fnv.New64a()
	var buf [8]byte
	for _, sum := range summaries {
		if sum.Status != swarm.SwarmStatusActive {
			continue
		}
		activeIDs = append(activeIDs, sum.SwarmID)
		_, _ = hasher.Write([]byte(sum.SwarmID))
		_, _ = hasher.Write([]byte{0})
		binary.LittleEndian.PutUint64(buf[:], sum.BoardSeq)
		_, _ = hasher.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(sum.MemberCount))
		_, _ = hasher.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(sum.ActiveMembers))
		_, _ = hasher.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(sum.UpdatedAt.UnixNano()))
		_, _ = hasher.Write(buf[:])
	}
	if len(activeIDs) == 0 {
		return 0, 0, nil, nil
	}
	fp := hasher.Sum64()

	h.mu.Lock()
	if h.activeStatsCache.fingerprint == fp &&
		h.activeStatsCache.activeCount == len(activeIDs) &&
		!h.activeStatsCache.capturedAt.IsZero() &&
		now.Sub(h.activeStatsCache.capturedAt) < activeSwarmStatsCacheTTL {
		h.activeStatsCache.hasMutationSeq = hasMutSeq
		h.activeStatsCache.mutationSeq = mutSeq
		h.activeStatsCache.counts = counts
		cached := h.activeStatsCache
		h.mu.Unlock()
		return cached.activeCount, cached.activeWorkers, cached.allConvs, cached.workspaceDirs
	}
	h.mu.Unlock()

	seenConv := make(map[string]struct{})
	seenDir := make(map[string]struct{})
	for _, sid := range activeIDs {
		snap, ok := h.swarms.GetSwarm(sid)
		if !ok || snap == nil || snap.Status != swarm.SwarmStatusActive {
			continue
		}
		activeSwarms++
		for _, u := range snap.WorkspaceURIs {
			if p := workspaceURIToLocalPath(u); p != "" {
				if _, ok := seenDir[p]; !ok {
					seenDir[p] = struct{}{}
					workspaceDirs = append(workspaceDirs, p)
				}
			}
		}
		for _, mem := range snap.Members {
			if mem == nil || mem.State == swarm.MemberStateKilled {
				continue
			}
			if mem.Transport != swarm.TransportComlink && mem.Role == swarm.RoleWorker && mem.State == swarm.MemberStateWorking {
				activeWorkers++
			}
			if mem.ConversationID != "" && !strings.HasPrefix(mem.ConversationID, "comlink:") {
				if _, ok := seenConv[mem.ConversationID]; !ok {
					seenConv[mem.ConversationID] = struct{}{}
					allConvs = append(allConvs, mem.ConversationID)
				}
			}
		}
	}

	h.mu.Lock()
	h.activeStatsCache = activeSwarmStatsCache{
		hasMutationSeq: hasMutSeq,
		mutationSeq:    mutSeq,
		counts:         counts,
		fingerprint:    fp,
		activeCount:    activeSwarms,
		activeWorkers:  activeWorkers,
		allConvs:       allConvs,
		workspaceDirs:  workspaceDirs,
		capturedAt:     now,
	}
	h.mu.Unlock()
	return activeSwarms, activeWorkers, allConvs, workspaceDirs
}

// LocalCapacity computes live daemon HostCapacity from OS telemetry (5s TTL),
// *swarm.Manager BucketQuotaController / ModelsSnapshot, and inbound execSem occupancy.
func (h *InboundDaemonHandler) LocalCapacity() HostCapacity {
	maxLocal := swarm.MaxLocalActiveFromEnv()
	rssBytes := readProcessTotalMemBytes()

	hostLabel := ""
	dualLaneReady := comlinkDualLaneFromEnv()
	acceptsSelf := false
	if h != nil && h.fed != nil {
		// hostLabel, dualLane, and hasAllowedParents are lock-free on FederationBridge,
		// so reading them directly never acquires f.mu inside LocalCapacity().
		hostLabel = strings.TrimSpace(h.fed.hostLabel)
		dualLaneReady = dualLaneReady || h.fed.dualLane
		acceptsSelf = h.fed.hasAllowedParents.Load()
	}
	if hostLabel == "" {
		hostLabel = DefaultHostLabel()
	}

	var knownFPs []string
	var extraDirs []string
	activeSwarms := 0
	activeWorkers := 0
	inboundActive := 0
	var allConvs []string
	if h != nil {
		h.mu.Lock()
		inboundActive = len(h.inFlightExecs)
		if n := len(h.activeRuns); n > inboundActive {
			inboundActive = n
		}
		for fp, dir := range h.repoDirCache {
			if strings.TrimSpace(fp) != "" {
				knownFPs = append(knownFPs, fp)
			}
			if strings.TrimSpace(dir) != "" {
				extraDirs = append(extraDirs, dir)
			}
		}
		h.mu.Unlock()
		if n := len(h.execSem); n > inboundActive {
			inboundActive = n
		}
		if n := h.totalPeerActive(); n > inboundActive {
			inboundActive = n
		}
		if defaultDir := strings.TrimSpace(h.opts.DefaultGitDir); defaultDir != "" {
			extraDirs = append(extraDirs, defaultDir)
		}
		if readyFPs, readyDirs := h.managedBootstrapReadyHints(); len(readyFPs) > 0 {
			knownFPs = append(knownFPs, readyFPs...)
			extraDirs = append(extraDirs, readyDirs...)
		}
		var activeDirs []string
		activeSwarms, activeWorkers, allConvs, activeDirs = h.collectActiveSwarmStats()
		activeWorkers += inboundActive
		if len(activeDirs) > 0 {
			if len(extraDirs) == 0 {
				extraDirs = activeDirs
			} else if len(extraDirs) == 1 && len(activeDirs) == 1 && extraDirs[0] == activeDirs[0] {
				// already present, avoid allocating a 2-element duplicate slice
			} else {
				extraDirs = append(extraDirs, activeDirs...)
			}
		}
	}

	var metricsSnap HostMetricsSnapshot
	if h != nil && h.hostMetrics != nil {
		h.hostMetrics.SetRepoHints(knownFPs, extraDirs)
		metricsSnap = h.hostMetrics.CollectFast(h.launchAsync)
	} else {
		metricsSnap = NewHostMetricsCollector(HostMetricsOptions{
			DiskPath:               strings.TrimSpace(h.opts.DefaultGitDir),
			DefaultGitDir:          strings.TrimSpace(h.opts.DefaultGitDir),
			ExtraRepoDirs:          extraDirs,
			PermissionPolicy:       strings.TrimSpace(h.opts.PermissionPolicy),
			DisableDefaultRepoScan: true,
			NowFn:                  h.clock,
		}).CollectFast(nil)
	}

	freeSlots := maxLocal - activeWorkers
	if freeSlots < 0 {
		freeSlots = 0
	}
	roleHint := strings.TrimSpace(os.Getenv(EnvHostRoleHint))
	if h != nil && strings.TrimSpace(h.opts.RoleHint) != "" {
		roleHint = strings.TrimSpace(h.opts.RoleHint)
	}
	capInfo := HostCapacity{
		MaxLocalWorkers:           maxLocal,
		ActiveSwarms:              activeSwarms,
		ActiveWorkers:             activeWorkers,
		FreeSlots:                 freeSlots,
		RSSBytes:                  rssBytes,
		WakeP95Ms:                 estimateDurationHistP95Ms(telemetry.Default().Wake.Snapshot().WakeToStep),
		RoleHint:                  roleHint,
		HostLabel:                 hostLabel,
		AcceptsSelf:               acceptsSelf,
		DualLaneReady:             dualLaneReady,
		NexumVersion:              NexumProtocolVersion,
		AgreementProtocol:         ComlinkAgreementV3,
		Capabilities:              DefaultFederationCapabilities(),
		CPUCores:                  metricsSnap.CPUCores,
		Load1mMilli:               metricsSnap.Load1mMilli,
		CPUIdlePct:                metricsSnap.CPUIdlePct,
		CPUPressureSomeAvg10Milli: metricsSnap.CPUPressureSomeAvg10Milli,
		MemTotalBytes:             metricsSnap.MemTotalBytes,
		MemAvailBytes:             metricsSnap.MemAvailBytes,
		SwapUsedBytes:             metricsSnap.SwapUsedBytes,
		DiskFreeBytes:             metricsSnap.DiskFreeBytes,
		InboundActive:             inboundActive,
		InboundMax:                cap(h.execSem),
		WarmRepoFingerprints:      metricsSnap.WarmRepoFingerprints,
		WarmReposComplete:         metricsSnap.WarmReposComplete,
		SupportsColdRepoBootstrap: h != nil && h.coldBootstrapEnabled(),
		GoCacheWarm:               metricsSnap.GoCacheWarm,
		AvailableTools:            metricsSnap.AvailableTools,
		UpdatedAt:                 time.Now().UTC(),
	}
	capInfo.Labels, capInfo.Taints = localNodeSelfConfig()
	if checked, authOK, authExp, authCheckedAt := h.runLocalAuthProbe(); checked {
		capInfo.AuthOK = authOK
		capInfo.AuthCheckedAt = authCheckedAt
		capInfo.AuthExpiresAt = authExp
	}
	if h != nil && h.fed != nil && h.fed.PacketMeshFetcher() != nil && !capabilitySliceContains(capInfo.Capabilities, ComlinkCapPacketMesh) {
		capInfo.Capabilities = append(capInfo.Capabilities, ComlinkCapPacketMesh)
	}
	if h != nil && h.fed != nil && h.fed.SupportsBinaryDataChannel() && !capabilitySliceContains(capInfo.Capabilities, ComlinkCapDataChannelV2) {
		capInfo.Capabilities = append(capInfo.Capabilities, ComlinkCapDataChannelV2)
	}
	var decRunner *decisions.ShadowRunner
	if h != nil {
		if h.fed != nil {
			decRunner = h.fed.DecisionsRunner()
		}
		if decRunner == nil && h.swarms != nil {
			decRunner = h.swarms.DecisionsRunner()
		}
	}
	if isHealthyDecisionsRunner(decRunner) && !capabilitySliceContains(capInfo.Capabilities, CapabilityDecisionsAPI) {
		capInfo.Capabilities = append(capInfo.Capabilities, CapabilityDecisionsAPI)
	}
	if h != nil && h.fed != nil && h.fed.HasFabricaComputeOwner() && !capabilitySliceContains(capInfo.Capabilities, CapabilityFabricaCompute) {
		capInfo.Capabilities = append(capInfo.Capabilities, CapabilityFabricaCompute)
	}
	if gitRemote := nonEmptyString(strings.TrimSpace(h.gitRemote), strings.TrimSpace(h.opts.GitRemote)); gitRemote != "" && IsGitRefRemoteHealthy(gitRemote) {
		capInfo.SupportsGitRefRemote = true
	}
	if h.swarms == nil {
		capInfo.HostKinds = localHostKinds(h.opts.LS, nil)
		return capInfo
	}

	var famPct map[string]int
	if bc := h.swarms.BucketController(); bc != nil {
		var bucketPct map[string]int
		bucketPct, famPct = bc.AdvertisedBucketQuotas()
		if len(bucketPct) > 0 {
			capInfo.BucketQuotaPct = bucketPct
		}
		models := bc.ModelsSnapshot()
		if len(models) > 0 {
			seenModels := make(map[string]struct{}, len(models))
			enabledModels := make([]string, 0, len(models))
			for _, m := range models {
				if m.Disabled {
					continue
				}
				id := strings.TrimSpace(m.ModelEnum)
				if id == "" {
					id = strings.TrimSpace(m.Label)
				}
				if id == "" {
					continue
				}
				if _, ok := seenModels[id]; !ok {
					seenModels[id] = struct{}{}
					enabledModels = append(enabledModels, id)
					if len(enabledModels) >= 32 {
						break
					}
				}
			}
			if len(enabledModels) > 0 {
				capInfo.Models = enabledModels
			}
		} else if h.opts.LS != nil {
			h.maybeWarmModelCatalogAsync()
		}
	}

	capInfo.HostKinds = localHostKinds(h.opts.LS, capInfo.Models)
	if qc := h.swarms.QuotaController(); qc != nil {
		for _, fam := range []string{"google", "anthropic", "openai", "composer"} {
			_, exists := famPct[fam]
			if qc.IsFrozen(fam) {
				if famPct == nil {
					famPct = make(map[string]int, 2)
				}
				famPct[fam] = 0
				continue
			}
			if !exists && qc.Window(fam) > 0 {
				advertise := fam == "google" || fam == "anthropic" ||
					(fam == "openai" && (sliceContainsFold(capInfo.HostKinds, "codex") || sliceContainsFold(capInfo.HostKinds, "opencode") || sliceContainsFold(capInfo.HostKinds, "openai")))
				if advertise {
					if famPct == nil {
						famPct = make(map[string]int, 2)
					}
					famPct[fam] = 100
				}
			}
		}
	}
	if len(famPct) > 0 {
		capInfo.FamilyQuotaPct = famPct
	}

	capInfo.ActiveSwarms = activeSwarms
	capInfo.ActiveWorkers = activeWorkers
	if activeWorkers < maxLocal {
		capInfo.FreeSlots = maxLocal - activeWorkers
	} else {
		capInfo.FreeSlots = 0
	}
	if ut := h.swarms.UsageTracker(); ut != nil && len(allConvs) > 0 {
		if total := ut.TotalTokensForConvs(allConvs); total > 0 {
			capInfo.TokenUsage = map[string]uint64{"total": total}
		}
	}
	return capInfo
}

func localHostKinds(ls lsclient.API, modelIDs []string) []string {
	var kinds []string
	addKind := func(raw string) {
		k := strings.ToLower(strings.TrimSpace(raw))
		if k == "" || sliceContainsFold(kinds, k) {
			return
		}
		kinds = append(kinds, k)
	}
	if ls != nil {
		v := reflect.ValueOf(ls)
		if v.IsValid() && !(v.Kind() == reflect.Ptr && v.IsNil()) {
			if fn := v.MethodByName("DriverMeta"); fn.IsValid() && fn.Type().NumIn() == 0 && fn.Type().NumOut() >= 1 {
				out := fn.Call(nil)
				if len(out) > 0 && out[0].IsValid() {
					meta := out[0]
					if meta.Kind() == reflect.Ptr && !meta.IsNil() {
						meta = meta.Elem()
					}
					if meta.Kind() == reflect.Struct {
						if nf := meta.FieldByName("Name"); nf.IsValid() && nf.Kind() == reflect.String {
							addKind(nf.String())
						}
						caps := meta.FieldByName("Capabilities")
						if caps.IsValid() && caps.Kind() == reflect.Struct {
							if mpField := caps.FieldByName("ModelProfile"); mpField.IsValid() && mpField.Kind() == reflect.String {
								addKind(mpField.String())
							}
						}
					}
				}
			}
		}
	}
	if len(kinds) == 0 && len(modelIDs) > 0 {
		hasPlaceholder := false
		hasOpenCode := false
		hasCursor := false
		hasCodex := false
		nonEmptyCount := 0
		claudeCount := 0
		for _, raw := range modelIDs {
			id := strings.TrimSpace(raw)
			if id == "" || strings.EqualFold(id, "auto") {
				continue
			}
			nonEmptyCount++
			up := strings.ToUpper(id)
			if strings.Contains(up, "MODEL_PLACEHOLDER_") || strings.Contains(up, "MODEL_CLAUDE_") {
				hasPlaceholder = true
			}
			if swarm.IsOpenCodeModelID(id) {
				hasOpenCode = true
			}
			if swarm.IsClaudeModelID(id) {
				claudeCount++
			}
			if swarm.IsCursorModelID(id) {
				hasCursor = true
			}
			if swarm.IsCodexModelID(id) {
				hasCodex = true
			}
		}
		if !hasPlaceholder && nonEmptyCount > 0 {
			switch {
			case hasOpenCode:
				addKind("opencode")
			case claudeCount == nonEmptyCount:
				addKind("claude")
			case hasCursor:
				addKind("cursor")
			case hasCodex:
				addKind("codex")
			}
		}
	}
	return kinds
}

func (h *InboundDaemonHandler) maybeWarmModelCatalogAsync() {
	if h == nil || h.swarms == nil || h.opts.LS == nil {
		return
	}
	now := h.clock()
	h.mu.Lock()
	if h.closed || h.modelWarmInFlight || (!h.lastModelWarmAt.IsZero() && now.Sub(h.lastModelWarmAt) < 60*time.Second) {
		h.mu.Unlock()
		return
	}
	h.modelWarmInFlight = true
	h.lastModelWarmAt = now
	parentCtx := h.execCtx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	h.execWG.Add(1)
	h.mu.Unlock()

	go func() {
		defer h.execWG.Done()
		defer func() {
			h.mu.Lock()
			h.modelWarmInFlight = false
			h.mu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(parentCtx, 10*time.Second)
		defer cancel()
		_, _ = h.swarms.EnrichedModels(ctx)
	}()
}

func (h *InboundDaemonHandler) requireAllowedParent(meta InboundMessageContext) error {
	if h.fed != nil {
		if !h.fed.IsAllowedParent(meta.PeerNumber, meta.PeerPubID) {
			return fmt.Errorf("%w: peer %.16s", ErrPeerNotAllowed, meta.PeerNumber)
		}
		return nil
	}
	return fmt.Errorf("%w: no federation bridge allowlist", ErrPeerNotAllowed)
}

func (h *InboundDaemonHandler) requireWorkspacePeer(meta InboundMessageContext) error {
	if meta.ProtoVersion != ComlinkProtoV2 {
		return ErrRemoteParentUnsupported
	}
	if h.fed != nil {
		if !h.fed.IsWorkspacePeer(meta.PeerNumber, meta.PeerPubID) {
			return fmt.Errorf("%w: peer %.16s", ErrWorkspacePeerNotAllowed, meta.PeerNumber)
		}
		return nil
	}
	return fmt.Errorf("%w: no federation bridge workspace peer allowlist", ErrWorkspacePeerNotAllowed)
}

// HandleWorkspaceAnnounce ingests a full remote workspace peer snapshot authorized
// strictly by NECTERE_COMLINK_WORKSPACE_PEERS (disjoint from allowedParents).
func (h *InboundDaemonHandler) HandleWorkspaceAnnounce(_ context.Context, meta InboundMessageContext, announce swarm.RemoteWorkspaceAnnounce) bool {
	if h == nil || h.swarms == nil {
		return false
	}
	if err := h.requireWorkspacePeer(meta); err != nil {
		return false
	}
	return h.swarms.IngestRemoteWorkspaceAnnounce(meta.PeerNumber, meta.PeerPubID, announce)
}

// HandleWorkspaceLeaseDelta ingests an incremental monotonic remote lease delta
// authorized strictly by NECTERE_COMLINK_WORKSPACE_PEERS.
func (h *InboundDaemonHandler) HandleWorkspaceLeaseDelta(_ context.Context, meta InboundMessageContext, delta swarm.RemoteWorkspaceLeaseDelta) bool {
	if h == nil || h.swarms == nil {
		return false
	}
	if err := h.requireWorkspacePeer(meta); err != nil {
		return false
	}
	return h.swarms.IngestRemoteWorkspaceLeaseDelta(meta.PeerNumber, meta.PeerPubID, delta)
}

// HandleWorkspaceMessage ingests a signed cross-host workspace message authorized
// strictly by NECTERE_COMLINK_WORKSPACE_PEERS. For intent=="handoff" carrying a
// validated commit_sha on a matching local repo, branch/SHA are surfaced directly
// while leaving code pull strictly opt-in (never mutating local checkouts).
func (h *InboundDaemonHandler) HandleWorkspaceMessage(ctx context.Context, meta InboundMessageContext, ev swarm.WorkspaceEvent) error {
	if h == nil || h.swarms == nil {
		return errors.New("comlinkbridge: swarm manager unavailable")
	}
	if err := h.requireWorkspacePeer(meta); err != nil {
		return err
	}
	sha := strings.TrimSpace(ev.CommitSHA)
	if ev.Intent == "handoff" && sha != "" && ValidateGitSHA(sha) == nil && h.hasLocalRepoFingerprint(ctx, ev.RepoFingerprint) {
		branch := strings.TrimSpace(ev.Branch)
		if branch == "" {
			branch = "(detached)"
		}
		if !strings.Contains(ev.Body, sha) {
			handoffNote := fmt.Sprintf("[handoff branch=%s commit=%s; code pull is opt-in via repo_sync_probe/ApplyCodeSync]", branch, sha)
			if strings.TrimSpace(ev.Body) == "" {
				ev.Body = handoffNote
			} else {
				ev.Body = strings.TrimSpace(ev.Body) + " " + handoffNote
			}
		}
	}
	return h.swarms.IngestRemoteWorkspaceMessage(meta.PeerNumber, meta.PeerPubID, ev)
}

// HandleWorkspaceBlackboard ingests a signed cross-host workspace note authorized
// strictly by NECTERE_COMLINK_WORKSPACE_PEERS.
func (h *InboundDaemonHandler) HandleWorkspaceBlackboard(_ context.Context, meta InboundMessageContext, ev swarm.WorkspaceEvent) error {
	if h == nil || h.swarms == nil {
		return errors.New("comlinkbridge: swarm manager unavailable")
	}
	if err := h.requireWorkspacePeer(meta); err != nil {
		return err
	}
	return h.swarms.IngestRemoteWorkspaceBlackboard(meta.PeerNumber, meta.PeerPubID, ev)
}

// HandleWorkspacePeerOnline exports local workspace announcements and transmits them
// to peerNumber (or broadcasts to all online workspace peers when peerNumber=="").
// When mode=="digest" (periodic announce tick), current unmodified repositories are
// batched per approved peer into bounded map-valued workspace_digest frames while
// fresh or changed repositories stay intact as full workspace_announce frames.
func (h *InboundDaemonHandler) HandleWorkspacePeerOnline(ctx context.Context, peerNumber, mode string) {
	if h == nil || h.swarms == nil || h.fed == nil {
		return
	}
	if peerNumber == "" && !h.fed.HasOnlineWorkspacePeers() {
		return
	}
	announces := h.swarms.ExportLocalWorkspaceAnnounces()
	if peerNumber == "" && mode == "digest" {
		_ = h.fed.BroadcastWorkspaceDigestsIfChanged(ctx, announces)
		return
	}
	for _, ann := range announces {
		if peerNumber != "" {
			_ = h.fed.SendWorkspaceAnnounceToPeer(ctx, peerNumber, ann)
		} else {
			_ = h.fed.BroadcastWorkspaceAnnounce(ctx, ann)
		}
	}
}

// HandleWorkspacePeerOffline clears remote workspace projections belonging to peerNumber.
func (h *InboundDaemonHandler) HandleWorkspacePeerOffline(peerNumber string) {
	if h == nil || h.swarms == nil {
		return
	}
	h.swarms.ClearRemoteWorkspacePeer(peerNumber)
}

func (h *InboundDaemonHandler) hasLocalRepoFingerprint(ctx context.Context, repoFP string) bool {
	if h == nil || h.swarms == nil || strings.TrimSpace(repoFP) == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	reports, err := h.swarms.ListActiveWorkspaces(ctx)
	if err != nil {
		return false
	}
	for _, rep := range reports {
		if rep != nil && rep.RepoFingerprint == repoFP {
			return true
		}
	}
	return false
}
