package swarm

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/meshbalance"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/modelpack"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
)

func e2eSHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// TestContinuityMeshE2E_ThreeLayerF32Lifecycle exercises Pillar 1 end-to-end:
// Layer 1 embedded bootstrap + builtin kill-switch, Layer 2 modelpack lockfile
// verification, schedgen overlay merge, and SHA-256 mismatch rejection, and
// Layer 3 signed runtime override loading, symlink/tamper/expiry rejection, and
// clean embedded fallback. Intentionally omits t.Parallel due to t.Setenv.
func TestContinuityMeshE2E_ThreeLayerF32Lifecycle(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	meshbalance.ResetActiveModel()

	// Isolate ambient runtime override environment variables.
	for _, envKey := range []string{
		overlay.EnvModelDir,
		overlay.EnvModelPins,
		overlay.EnvModelPinSHA256,
		overlay.EnvOverlayPath,
		overlay.EnvModelTapers,
		"NECTERE_COGITO_TRUST_PUBKEY",
		"NECTERE_COGITO_TRUST_KEY_ID",
		"NECTERE_COGITO_OVERLAY_PIN_SHA256",
	} {
		t.Setenv(envKey, "")
	}

	ctx := context.Background()
	mgr, _, _ := newTurnLoopTestManager(t, 4)

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	noErr(t, err, "GenerateKey")
	now := time.Now().UTC().Unix() - 120
	const keyID = "e2e-mesh-key"

	validDir := filepath.Join(t.TempDir(), "valid-models")
	noErr(t, os.MkdirAll(validDir, 0o755), "mkdir validDir")
	wantOverrideSHA := writeSignedMeshBalanceOverlay(t, validDir, priv, keyID, now, now+3600)

	// Layer 1: missing override directory falls back cleanly to embedded bootstrap.
	emptyDir := filepath.Join(t.TempDir(), "missing-models")
	t.Setenv(overlay.EnvModelDir, emptyDir)
	baseInfo, err := mgr.ReloadMeshBalanceRuntime("",
		overlay.WithTrustedKey(keyID, pub),
		overlay.WithNowUnix(now+60),
	)
	noErr(t, err, "ReloadMeshBalanceRuntime(missing dir)")
	wantTrue(t, !baseInfo.Status.UsingOverride && baseInfo.Status.Verified, "missing dir must use verified embedded bootstrap")
	wantEq(t, baseInfo.Status.Source, overlay.SourceEmbeddedPinned, "layer 1 source")
	wantEq(t, baseInfo.Status.FallbackReason, "not_found", "layer 1 fallback reason")
	activeBase := ActiveMeshRuntimeStatus()
	wantTrue(t, !activeBase.Status.UsingOverride && activeBase.Status.SHA256 != "", "active runtime reports embedded sha256")

	// Layer 1 kill-switch: NECTERE_MODEL_DIR=builtin ignores a valid signed directory.
	// Explicit-dir reload rejects the requested override while env-based reload succeeds on embedded.
	t.Setenv(overlay.EnvModelDir, "builtin")
	rawKill, ovKillSt, ovKillErr := overlay.LoadF32ModelFromDir(validDir, meshbalance.ModelFilename,
		overlay.WithTrustedKey(keyID, pub),
		overlay.WithNowUnix(now+60),
	)
	noErr(t, ovKillErr, "LoadF32ModelFromDir(builtin kill-switch)")
	wantTrue(t, rawKill == nil && !ovKillSt.UsingOverride && ovKillSt.Verified, "overlay kill-switch returns no override bytes")
	wantEq(t, ovKillSt.FallbackReason, "forced_builtin", "overlay kill-switch fallback reason")

	killExplicitInfo, killExplicitErr := mgr.ReloadMeshBalanceRuntime(validDir,
		overlay.WithTrustedKey(keyID, pub),
		overlay.WithNowUnix(now+60),
	)
	wantTrue(t, killExplicitErr != nil, "explicit-dir reload fails closed under builtin kill-switch")
	wantTrue(t, !killExplicitInfo.Status.UsingOverride && killExplicitInfo.Status.Verified, "builtin kill-switch must ignore signed override dir")
	wantEq(t, killExplicitInfo.Status.FallbackReason, "forced_builtin", "explicit-dir kill-switch fallback reason")

	killEnvInfo, err := mgr.ReloadMeshBalanceRuntime("",
		overlay.WithTrustedKey(keyID, pub),
		overlay.WithNowUnix(now+60),
	)
	noErr(t, err, "ReloadMeshBalanceRuntime(env builtin kill-switch)")
	wantTrue(t, !killEnvInfo.Status.UsingOverride && killEnvInfo.Status.Verified, "env reload uses embedded under builtin kill-switch")
	wantEq(t, killEnvInfo.Status.FallbackReason, "forced_builtin", "env kill-switch fallback reason")

	// Layer 2: real repository models.lock.json parses and matches checked-in bootstrap weights.
	repoRootReal := filepath.Join("..", "..")
	realLock, err := modelpack.LoadLockfile(filepath.Join(repoRootReal, "models.lock.json"))
	noErr(t, err, "LoadLockfile(real models.lock.json)")
	wantEq(t, realLock.SchemaVersion, modelpack.SchemaVersion, "real lockfile schema version")
	wantEq(t, len(realLock.Models), 16, "real lockfile entry count")
	noErr(t, modelpack.VerifyBootstrap(repoRootReal, realLock), "VerifyBootstrap(real models.lock.json)")

	// Layer 2: resolve locked entry from cache + bootstrap entry, merged with simulated schedgen overlay.
	tmpRepo := t.TempDir()
	cacheDir := filepath.Join(tmpRepo, "dist", ".cache", "models")
	noErr(t, os.MkdirAll(filepath.Join(tmpRepo, "internal", "cogitamus"), 0o755), "mkdir cogitamus")
	noErr(t, os.MkdirAll(filepath.Join(tmpRepo, "internal", "mcp", "schedgen"), 0o755), "mkdir schedgen")
	noErr(t, os.MkdirAll(cacheDir, 0o755), "mkdir cacheDir")

	bootOnlyBytes := []byte("nectere-bootstrap-only-weights-v1")
	bootBaseBytes := []byte("nectere-bootstrap-base-weights-v1")
	cachedBytes := []byte("nectere-trained-cached-weights-v2-abcdef")
	bootOnlySHA := e2eSHA256Hex(bootOnlyBytes)
	bootBaseSHA := e2eSHA256Hex(bootBaseBytes)
	cachedSHA := e2eSHA256Hex(cachedBytes)

	noErr(t, os.WriteFile(filepath.Join(tmpRepo, "internal", "cogitamus", "boot.f32"), bootOnlyBytes, 0o644), "write boot.f32")
	noErr(t, os.WriteFile(filepath.Join(tmpRepo, "internal", "cogitamus", "trained.f32"), bootBaseBytes, 0o644), "write trained.f32")
	schedGenTarget := filepath.Join(tmpRepo, "internal", "mcp", "schedgen", "descriptions_gen.go")
	noErr(t, os.WriteFile(schedGenTarget, []byte("package mcp\n"), 0o644), "write schedgen target")

	cachedPath := filepath.Join(cacheDir, cachedSHA+".f32")
	noErr(t, os.WriteFile(cachedPath, cachedBytes, 0o644), "write cached .f32")

	baseOverlayPath := filepath.Join(tmpRepo, "internal", "mcp", "schedgen", "overlay.json")
	baseOverlayRaw, err := json.Marshal(modelpack.GoOverlay{
		Replace: map[string]string{
			"internal/mcp/descriptions_gen.go": "internal/mcp/schedgen/descriptions_gen.go",
		},
	})
	noErr(t, err, "marshal base overlay")
	noErr(t, os.WriteFile(baseOverlayPath, baseOverlayRaw, 0o644), "write base overlay")

	tmpLock := modelpack.Lockfile{
		SchemaVersion: modelpack.SchemaVersion,
		Models: []modelpack.Entry{
			{
				EmbedPath:       "internal/cogitamus/boot.f32",
				SHA256:          bootOnlySHA,
				Bytes:           int64(len(bootOnlyBytes)),
				ModelVersion:    "bootstrap-v1",
				BootstrapSHA256: bootOnlySHA,
			},
			{
				EmbedPath:       "internal/cogitamus/trained.f32",
				SHA256:          cachedSHA,
				Bytes:           int64(len(cachedBytes)),
				ModelVersion:    "e2e-v2",
				BootstrapSHA256: bootBaseSHA,
			},
		},
	}
	tmpLockPath := filepath.Join(tmpRepo, "models.lock.json")
	tmpLockRaw, err := json.Marshal(tmpLock)
	noErr(t, err, "marshal tmp lockfile")
	noErr(t, os.WriteFile(tmpLockPath, tmpLockRaw, 0o644), "write tmp lockfile")

	loadedTmpLock, err := modelpack.LoadLockfile(tmpLockPath)
	noErr(t, err, "LoadLockfile(tmp)")
	outOverlayPath := filepath.Join(cacheDir, "overlay.json")
	resolved, err := modelpack.Resolve(ctx, loadedTmpLock, modelpack.ResolveOptions{
		RepoRoot:        tmpRepo,
		CacheDir:        cacheDir,
		BaseOverlayPath: baseOverlayPath,
		OutOverlayPath:  outOverlayPath,
		Offline:         true,
	})
	noErr(t, err, "modelpack.Resolve(cached)")
	wantEq(t, len(resolved.Entries), 2, "resolved entry count")
	wantEq(t, resolved.Entries[0].Source, modelpack.SourceBootstrap, "boot entry source")
	wantEq(t, resolved.Entries[1].Source, modelpack.SourceCache, "cached entry source")

	mergedRaw, err := os.ReadFile(outOverlayPath)
	noErr(t, err, "read merged overlay")
	var merged modelpack.GoOverlay
	noErr(t, json.Unmarshal(mergedRaw, &merged), "unmarshal merged overlay")
	wantTrue(t, merged.Replace["internal/mcp/descriptions_gen.go"] != "", "merged overlay preserves schedgen entry")
	wantTrue(t, strings.HasSuffix(merged.Replace["internal/cogitamus/trained.f32"], cachedSHA+".f32"), "merged overlay maps trained.f32 to cache")
	wantTrue(t, merged.Replace["internal/cogitamus/boot.f32"] == "", "bootstrap-identical entry does not override itself")

	// Offline resolution without cache falls back cleanly to verified Layer 1 bootstrap.
	noErr(t, os.Remove(cachedPath), "remove cached file for offline fallback")
	fbRes, err := modelpack.Resolve(ctx, loadedTmpLock, modelpack.ResolveOptions{
		RepoRoot:        tmpRepo,
		CacheDir:        cacheDir,
		BaseOverlayPath: baseOverlayPath,
		OutOverlayPath:  outOverlayPath,
		Offline:         true,
	})
	noErr(t, err, "modelpack.Resolve(offline fallback)")
	wantEq(t, fbRes.Entries[1].Source, modelpack.SourceBootstrapFallback, "offline fallback source")

	// Tampered cached artifact (same byte length, altered byte) must fail with ErrChecksumMismatch.
	tamperedCache := slices.Clone(cachedBytes)
	tamperedCache[0] ^= 0xff
	noErr(t, os.WriteFile(cachedPath, tamperedCache, 0o644), "write tampered cache file")
	if _, err := modelpack.Resolve(ctx, loadedTmpLock, modelpack.ResolveOptions{
		RepoRoot:             tmpRepo,
		CacheDir:             cacheDir,
		BaseOverlayPath:      baseOverlayPath,
		Offline:              true,
		AllowOfflineFallback: true,
	}); !errors.Is(err, modelpack.ErrChecksumMismatch) {
		t.Fatalf("expected modelpack.ErrChecksumMismatch, got %v", err)
	}

	// Layer 3: valid signed runtime override via $NECTERE_MODEL_DIR loads and activates.
	t.Setenv(overlay.EnvModelDir, validDir)
	loadedInfo, err := mgr.ReloadMeshBalanceRuntime("",
		overlay.WithTrustedKey(keyID, pub),
		overlay.WithNowUnix(now+60),
	)
	noErr(t, err, "ReloadMeshBalanceRuntime(valid override)")
	wantTrue(t, loadedInfo.Status.UsingOverride && loadedInfo.Status.Signed && loadedInfo.Status.Verified, "valid signed override active")
	wantEq(t, loadedInfo.Status.SHA256, wantOverrideSHA, "override sha256 matches signed blob")

	// Symlinked model directory is rejected and falls back cleanly to embedded bootstrap.
	symDirLink := filepath.Join(t.TempDir(), "models-link")
	noErr(t, os.Symlink(validDir, symDirLink), "symlink model dir")
	symDirInfo, symDirErr := mgr.ReloadMeshBalanceRuntime(symDirLink,
		overlay.WithTrustedKey(keyID, pub),
		overlay.WithNowUnix(now+60),
	)
	wantTrue(t, symDirErr != nil, "symlinked model dir must fail closed")
	wantTrue(t, !symDirInfo.Status.UsingOverride, "symlinked model dir reverts to embedded")
	wantEq(t, symDirInfo.Status.FallbackReason, "symlink_rejected", "symlink dir reason")

	// Symlinked .f32 blob inside a real directory is rejected and falls back cleanly.
	symFileDir := filepath.Join(t.TempDir(), "sym-file-models")
	noErr(t, os.MkdirAll(symFileDir, 0o755), "mkdir symFileDir")
	manifestBytes, err := os.ReadFile(filepath.Join(validDir, overlay.F32ManifestFileName))
	noErr(t, err, "read manifest")
	noErr(t, os.WriteFile(filepath.Join(symFileDir, overlay.F32ManifestFileName), manifestBytes, 0o644), "copy manifest")
	noErr(t, os.Symlink(filepath.Join(validDir, meshbalance.ModelFilename), filepath.Join(symFileDir, meshbalance.ModelFilename)), "symlink model file")
	symFileInfo, symFileErr := mgr.ReloadMeshBalanceRuntime(symFileDir,
		overlay.WithTrustedKey(keyID, pub),
		overlay.WithNowUnix(now+60),
	)
	wantTrue(t, symFileErr != nil, "symlinked model file must fail closed")
	wantTrue(t, !symFileInfo.Status.UsingOverride, "symlinked model file reverts to embedded")
	wantEq(t, symFileInfo.Status.FallbackReason, "symlink_rejected", "symlink file reason")

	// Re-activate valid override, then verify tampered blob reverts cleanly to embedded.
	_, err = mgr.ReloadMeshBalanceRuntime(validDir,
		overlay.WithTrustedKey(keyID, pub),
		overlay.WithNowUnix(now+60),
	)
	noErr(t, err, "reactivate valid override")
	tamperDir := filepath.Join(t.TempDir(), "tamper-models")
	noErr(t, os.MkdirAll(tamperDir, 0o755), "mkdir tamperDir")
	_ = writeSignedMeshBalanceOverlay(t, tamperDir, priv, keyID, now, now+3600)
	tamperPath := filepath.Join(tamperDir, meshbalance.ModelFilename)
	rawBlob, err := os.ReadFile(tamperPath)
	noErr(t, err, "read tamper blob")
	rawBlob[len(rawBlob)-1] ^= 0xff
	noErr(t, os.WriteFile(tamperPath, rawBlob, 0o644), "write tampered blob")

	tamperInfo, tamperErr := mgr.ReloadMeshBalanceRuntime(tamperDir,
		overlay.WithTrustedKey(keyID, pub),
		overlay.WithNowUnix(now+60),
	)
	wantTrue(t, tamperErr != nil, "tampered .f32 blob must fail closed")
	wantTrue(t, !tamperInfo.Status.UsingOverride, "tampered .f32 blob reverts to embedded")
	wantTrue(t, !ActiveMeshRuntimeStatus().Status.UsingOverride, "active mesh status reverts to embedded after tamper")

	// Expired manifest is rejected even with a valid signature.
	expInfo, expErr := mgr.ReloadMeshBalanceRuntime(validDir,
		overlay.WithTrustedKey(keyID, pub),
		overlay.WithNowUnix(now+7200),
	)
	wantTrue(t, expErr != nil, "expired manifest must fail closed")
	wantTrue(t, !expInfo.Status.UsingOverride, "expired manifest reverts to embedded")

	// Switching $NECTERE_MODEL_DIR to builtin after activation restores embedded bootstrap cleanly.
	_, err = mgr.ReloadMeshBalanceRuntime(validDir,
		overlay.WithTrustedKey(keyID, pub),
		overlay.WithNowUnix(now+60),
	)
	noErr(t, err, "reactivate before builtin restore")
	t.Setenv(overlay.EnvModelDir, "builtin")
	restoredInfo, err := mgr.ReloadMeshBalanceRuntime("",
		overlay.WithTrustedKey(keyID, pub),
		overlay.WithNowUnix(now+60),
	)
	noErr(t, err, "restore builtin")
	wantTrue(t, !restoredInfo.Status.UsingOverride, "builtin restores embedded bootstrap")
	wantEq(t, restoredInfo.Status.FallbackReason, "forced_builtin", "builtin restore reason")
}

// TestContinuityMeshE2E_MemoriaHandoffChainingAndWaitFor exercises Pillar 2:
// durable SwarmHandoffRecord closeout, Fari 5 follow-up classification,
// chaining ready follow-ups while keeping blocked follow-ups parked, verified
// multi-repo merge pipeline against temp git repos, and wait_for_swarm_ids
// fan-in auto-resume plus cycle rejection.
func TestContinuityMeshE2E_MemoriaHandoffChainingAndWaitFor(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not found in PATH")
	}

	h := newTestHarness(t)

	// Part A: close out upstream swarm with unresolved question, mixed follow-ups, and repo receipt.
	fUp := h.initSwarm("coord-e2e-p2", "p2-upstream", "Publish handoff and merge verified tasks")
	fUp.spawn("w1", RoleWorker, "auto")
	fUp.spawn("rv", RoleVerifier, "auto")
	fUp.task("t_repo_a", "Update pkg/a", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/a/**"} })
	fUp.task("t_repo_b", "Update pkg/b", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/b/**"} })
	fUp.claim("t_repo_a", "w1")
	fUp.complete("t_repo_a", "w1", "rv", "repo A verified")
	fUp.claim("t_repo_b", "w1")
	fUp.complete("t_repo_b", "w1", "rv", "repo B verified")

	h.mgr.recordAttention(fUp.id, AttentionEvent{
		ID:             "q-ring",
		MemberName:     "w1",
		ConversationID: fUp.conv("w1"),
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Select rollout ring?",
		Questions:      []lsclient.AskQuestionEntry{{Question: "Select rollout ring?"}},
		Pending:        true,
		Timestamp:      time.Now().UTC(),
	})
	noErr(t, h.mgr.RegisterSwarmFollowUps(fUp.id, []memoria.HandoffFollowUp{
		{
			FollowUpID:  "fu-immediate",
			Title:       "Refresh docs",
			GoalPurpose: "Update release notes independently of rollout ring",
			OwnedPaths:  []string{"docs/**"},
			AutoChain:   true,
			Priority:    2,
		},
		{
			FollowUpID:         "fu-blocked",
			Title:              "Roll out release",
			GoalPurpose:        "Promote build to the chosen ring",
			DependsOnQuestions: []string{"q-ring"},
			OwnedPaths:         []string{"deploy/**"},
			AutoChain:          true,
			Priority:           1,
		},
	}), "RegisterSwarmFollowUps")
	noErr(t, h.mgr.RegisterSwarmRepoReceipts(fUp.id, []memoria.RepoReceipt{
		{Repo: "svc-a", Branch: "main", Dirty: false},
	}), "RegisterSwarmRepoReceipts")

	fUp.finish(SwarmStatusCompleted, true)

	rec, err := h.mgr.SwarmHandoff(fUp.id)
	noErr(t, err, "SwarmHandoff")
	wantEq(t, len(rec.UnresolvedQuestions), 1, "unresolved question count")
	wantEq(t, rec.UnresolvedQuestions[0].QuestionID, "q-ring", "unresolved question ID")
	wantTrue(t, len(rec.RepoReceipts) >= 1, "repo receipt persisted in handoff")

	byFU := make(map[string]memoria.HandoffFollowUp, len(rec.FollowUps))
	for _, fu := range rec.FollowUps {
		byFU[fu.FollowUpID] = fu
	}
	wantEq(t, byFU["fu-immediate"].Classification, memoria.HandoffFollowUpClassImmediateChain, "Fari 5 immediate classification")
	wantEq(t, byFU["fu-immediate"].Status, memoria.HandoffFollowUpStatusReadyToChain, "immediate status")
	wantEq(t, byFU["fu-blocked"].Classification, memoria.HandoffFollowUpClassParkWeaving, "Fari 5 blocked classification")
	wantEq(t, byFU["fu-blocked"].Status, memoria.HandoffFollowUpStatusParked, "blocked status")

	immBefore, err := h.mgr.ListImmediateFollowUps()
	noErr(t, err, "ListImmediateFollowUps")
	wantTrue(t, len(immBefore) == 1 && immBefore[0].FollowUp.FollowUpID == "fu-immediate", "fu-immediate listed ready")

	chainResults, err := h.mgr.ChainReadyFollowUps(h.ctx, fUp.id, FollowUpChainOptions{CreateFollowUpTask: true})
	noErr(t, err, "ChainReadyFollowUps")
	var immRes, blkRes FollowUpChainResult
	for _, r := range chainResults {
		switch r.FollowUpID {
		case "fu-immediate":
			immRes = r
		case "fu-blocked":
			blkRes = r
		}
	}
	wantEq(t, immRes.Outcome, FollowUpChainOutcomeChained, "fu-immediate chained")
	wantTrue(t, immRes.ChainedSwarmID != "", "fu-immediate successor swarm created")
	wantEq(t, blkRes.Outcome, FollowUpChainOutcomeParked, "fu-blocked stays parked")
	wantEq(t, blkRes.ChainedSwarmID, "", "fu-blocked has no successor swarm")

	succSnap, ok := h.mgr.GetSwarm(immRes.ChainedSwarmID)
	wantTrue(t, ok && succSnap.Status == SwarmStatusActive && len(succSnap.Tasks) == 1, "successor swarm active with initial task")

	weaving, err := h.mgr.ListWeavingFollowUps()
	noErr(t, err, "ListWeavingFollowUps")
	wantTrue(t, len(weaving) == 1 && weaving[0].FollowUp.FollowUpID == "fu-blocked", "only fu-blocked remains parked in weaving ledger")

	retryRes, err := h.mgr.ChainFollowUp(h.ctx, fUp.id, "fu-immediate", FollowUpChainOptions{})
	noErr(t, err, "idempotent ChainFollowUp")
	wantEq(t, retryRes.Outcome, FollowUpChainOutcomeAlreadyChained, "idempotent outcome")
	wantEq(t, retryRes.ChainedSwarmID, immRes.ChainedSwarmID, "idempotent successor ID")

	// Part B: multi-repo merge pipeline against real local temp git repositories.
	container := t.TempDir()
	repoA := filepath.Join(container, "repo-a")
	repoB := filepath.Join(container, "repo-b")
	baseA := initMergeTestRepo(t, repoA, map[string]string{
		"pkg/a/core.go":  "package a\n",
		"peer/notes.txt": "initial peer\n",
	})
	initMergeTestRepo(t, repoB, map[string]string{
		"pkg/b/feat.go":  "package b\n",
		"peer/staged.go": "package peer\n",
		"peer/dirty.txt": "peer base\n",
	})

	childA := filepath.Join(t.TempDir(), "child-a")
	runMergeGitTest(t, repoA, "worktree", "add", "-b", "wt-a", childA, baseA)
	noErr(t, os.WriteFile(filepath.Join(childA, "pkg/a/core.go"), []byte("package a\nconst Merged = true\n"), 0o644), "write childA")
	runMergeGitTest(t, childA, "add", "--", "pkg/a/core.go")
	runMergeGitTest(t, childA, "commit", "-m", "feat(a): merge core")

	noErr(t, os.WriteFile(filepath.Join(repoA, "peer/notes.txt"), []byte("peer draft\n"), 0o644), "dirty peer repoA")
	noErr(t, os.WriteFile(filepath.Join(repoB, "peer/staged.go"), []byte("package peer\nconst Keep = 1\n"), 0o644), "stage peer repoB")
	runMergeGitTest(t, repoB, "add", "--", "peer/staged.go")
	noErr(t, os.WriteFile(filepath.Join(repoB, "peer/dirty.txt"), []byte("peer edit\n"), 0o644), "dirty peer repoB")
	noErr(t, os.WriteFile(filepath.Join(repoB, "pkg/b/feat.go"), []byte("package b\nconst Ready = 1\n"), 0o644), "write repoB feat")

	// Unrelated unresolved q-ring must not block verified repo merges.
	mergeRes, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fUp.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{
			{
				RepoRoot:      repoA,
				TaskName:      "t_repo_a",
				OwnedPaths:    []string{"pkg/a/**"},
				ChildWorktree: &worktree.Info{Path: childA, Branch: "wt-a", SnapshotParent: baseA},
			},
			{
				RepoRoot:      repoB,
				TaskName:      "t_repo_b",
				OwnedPaths:    []string{"pkg/b/**"},
				SourceFiles:   []string{"pkg/b/feat.go"},
				CommitMessage: "feat(b): scoped commit",
			},
		},
	})
	noErr(t, err, "RunVerifiedRepoMergePipeline(clean)")
	wantEq(t, len(mergeRes.Receipts), 2, "merge receipt count")
	wantEq(t, mergeRes.Receipts[0].Status, "merged", "repoA receipt status")
	wantEq(t, mergeRes.Receipts[1].Status, "committed", "repoB receipt status")

	gotCore, err := os.ReadFile(filepath.Join(repoA, "pkg/a/core.go"))
	noErr(t, err, "read merged core.go")
	wantTrue(t, strings.Contains(string(gotCore), "Merged = true"), "repoA merged change landed")
	gotPeerA, err := os.ReadFile(filepath.Join(repoA, "peer/notes.txt"))
	noErr(t, err, "read peer repoA")
	wantEq(t, string(gotPeerA), "peer draft\n", "repoA unrelated peer file preserved")
	gotStaged := strings.TrimSpace(runMergeGitTest(t, repoB, "diff", "--cached", "--name-only"))
	wantEq(t, gotStaged, "peer/staged.go", "repoB unrelated staged file preserved")
	gotCommitFiles := strings.TrimSpace(runMergeGitTest(t, repoB, "show", "--name-only", "--format=", "HEAD"))
	wantEq(t, gotCommitFiles, "pkg/b/feat.go", "repoB scoped commit contains only owned file")

	// Conflicting target branch fails safely without moving HEAD or mutating files.
	repoConf := filepath.Join(container, "repo-conflict")
	baseConf := initMergeTestRepo(t, repoConf, map[string]string{
		"pkg/a/shared.go": "package a\nconst V = 1\n",
		"peer/keep.txt":   "keep\n",
	})
	childConf := filepath.Join(t.TempDir(), "child-conf")
	runMergeGitTest(t, repoConf, "worktree", "add", "-b", "wt-conf", childConf, baseConf)
	noErr(t, os.WriteFile(filepath.Join(childConf, "pkg/a/shared.go"), []byte("package a\nconst V = 200\n"), 0o644), "write childConf")
	runMergeGitTest(t, childConf, "add", "--", "pkg/a/shared.go")
	runMergeGitTest(t, childConf, "commit", "-m", "child conflicting edit")

	const parentShared = "package a\nconst V = 100\n"
	noErr(t, os.WriteFile(filepath.Join(repoConf, "pkg/a/shared.go"), []byte(parentShared), 0o644), "write parent conflict")
	runMergeGitTest(t, repoConf, "add", "--", "pkg/a/shared.go")
	runMergeGitTest(t, repoConf, "commit", "-m", "parent conflicting edit")
	headBefore := runMergeGitTest(t, repoConf, "rev-parse", "HEAD")
	noErr(t, os.WriteFile(filepath.Join(repoConf, "peer/keep.txt"), []byte("peer active\n"), 0o644), "dirty peer conflict repo")

	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fUp.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:      repoConf,
			TaskName:      "t_repo_a",
			OwnedPaths:    []string{"pkg/a/**"},
			ChildWorktree: &worktree.Info{Path: childConf, Branch: "wt-conf", SnapshotParent: baseConf},
		}},
	}); !errors.Is(err, worktree.ErrMergeConflict) {
		t.Fatalf("expected worktree.ErrMergeConflict, got %v", err)
	}
	wantEq(t, runMergeGitTest(t, repoConf, "rev-parse", "HEAD"), headBefore, "conflict leaves HEAD unchanged")
	gotShared, err := os.ReadFile(filepath.Join(repoConf, "pkg/a/shared.go"))
	noErr(t, err, "read shared.go after conflict")
	wantEq(t, string(gotShared), parentShared, "conflict leaves target file uncorrupted")
	gotKeep, err := os.ReadFile(filepath.Join(repoConf, "peer/keep.txt"))
	noErr(t, err, "read peer keep.txt after conflict")
	wantEq(t, string(gotKeep), "peer active\n", "conflict preserves unrelated dirty peer file")

	// Dirty overlapping owned file in target working tree also fails safely.
	repoDirty := filepath.Join(container, "repo-dirty")
	baseDirty := initMergeTestRepo(t, repoDirty, map[string]string{
		"pkg/a/file.go": "package a\nconst D = 1\n",
	})
	childDirty := filepath.Join(t.TempDir(), "child-dirty")
	runMergeGitTest(t, repoDirty, "worktree", "add", "-b", "wt-dirty", childDirty, baseDirty)
	noErr(t, os.WriteFile(filepath.Join(childDirty, "pkg/a/file.go"), []byte("package a\nconst D = 2\n"), 0o644), "write childDirty")
	runMergeGitTest(t, childDirty, "add", "--", "pkg/a/file.go")
	runMergeGitTest(t, childDirty, "commit", "-m", "child dirty test")
	const localDirty = "package a\nconst D = 999\n"
	noErr(t, os.WriteFile(filepath.Join(repoDirty, "pkg/a/file.go"), []byte(localDirty), 0o644), "write dirty owned file")
	dirtyHeadBefore := runMergeGitTest(t, repoDirty, "rev-parse", "HEAD")

	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fUp.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:      repoDirty,
			TaskName:      "t_repo_a",
			OwnedPaths:    []string{"pkg/a/**"},
			ChildWorktree: &worktree.Info{Path: childDirty, Branch: "wt-dirty", SnapshotParent: baseDirty},
		}},
	}); err == nil {
		t.Fatal("expected merge into repo with dirty overlapping owned file to fail safely")
	}
	wantEq(t, runMergeGitTest(t, repoDirty, "rev-parse", "HEAD"), dirtyHeadBefore, "dirty overlap leaves HEAD unchanged")
	gotDirty, err := os.ReadFile(filepath.Join(repoDirty, "pkg/a/file.go"))
	noErr(t, err, "read dirty file after rejected merge")
	wantEq(t, string(gotDirty), localDirty, "dirty overlap preserves uncommitted working-tree file")

	// Part C: wait_for_swarm_ids fan-in auto-resume and cycle rejection.
	u1 := h.initSwarm("coord-e2e-u1", "u1", "Upstream 1")
	u2 := h.initSwarm("coord-e2e-u2", "u2", "Upstream 2")
	down := h.initSwarm("coord-e2e-down", "down", "Downstream")
	down2 := h.initSwarm("coord-e2e-down2", "down2", "Downstream 2")

	if _, err := h.mgr.RegisterWaitForSwarms(down.id, down.coordConv, []string{down.id}); !errors.Is(err, ErrWaitSelfDependency) {
		t.Fatalf("expected ErrWaitSelfDependency, got %v", err)
	}
	wantTrue(t, !down.state().Paused, "rejected self-wait keeps swarm unpaused")

	waitSt, err := h.mgr.RegisterWaitForSwarms(down.id, down.coordConv, []string{u1.id, u2.id, u1.id})
	noErr(t, err, "RegisterWaitForSwarms(down)")
	wantEq(t, waitSt.Status, WaitQueueStatusWaiting, "downstream waiting status")
	wantTrue(t, down.state().Paused, "downstream paused while waiting")
	wantTrue(t, slices.Equal(waitSt.WaitForSwarmIDs, []string{u1.id, u2.id}), "wait list deduplicated in order")

	_, err = h.mgr.RegisterWaitForSwarms(down2.id, down2.coordConv, []string{down.id})
	noErr(t, err, "RegisterWaitForSwarms(down2)")
	if _, err := h.mgr.RegisterWaitForSwarms(u1.id, u1.coordConv, []string{down2.id}); !errors.Is(err, ErrWaitCycleDetected) {
		t.Fatalf("expected ErrWaitCycleDetected, got %v", err)
	}
	wantTrue(t, !u1.state().Paused, "rejected cycle keeps upstream unpaused")

	u1.finish(SwarmStatusCompleted, false)
	midSt, ok := h.mgr.WaitForSwarmStatus(down.id)
	wantTrue(t, ok && midSt.Status == WaitQueueStatusWaiting && down.state().Paused, "stays parked after 1/2 upstreams finish")
	wantTrue(t, slices.Equal(midSt.CompletedUpstreamIDs, []string{u1.id}), "tracks u1 completion")

	u2.finish(SwarmStatusCompleted, false)
	doneSt, ok := h.mgr.WaitForSwarmStatus(down.id)
	wantTrue(t, ok && doneSt.Status == WaitQueueStatusResumed && doneSt.ResumedAt != nil, "auto-resumes after 2/2 upstreams finish")
	wantTrue(t, !down.state().Paused, "downstream unpaused after auto-resume")
}

// TestContinuityMeshE2E_UnifiedInboxAndGraphWeaver exercises Pillar 3:
// cross-swarm aggregation of live, Memoria, and unified deduplicated questions,
// shared dedup_key matching/fanout, optimistic revision and double-answer
// guards, in-place DAG weaving on an active swarm, and continuation swarm
// spawning on a completed swarm.
//
// Because internal/server and internal/mcp import internal/swarm, HTTP, MCP,
// and CLI surface drills stay in their own packages without import cycles:
//   - internal/server: TestQuestionInboxAPI_*, TestQuestionInboxAssets_CSSHeaderAndSafeDOM, TestQuestionInboxUI_JSRuntime
//   - internal/mcp: TestMCPInboxAndContinuity_Schemas, TestMCPInboxAndContinuity_AuthAndWorkflows
//   - cmd/dag-ctl: TestInboxCLI_ListShowAnswerAndErrors
func TestContinuityMeshE2E_UnifiedInboxAndGraphWeaver(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)
	now := time.Now().UTC()

	// 1. Active swarm with a live-only pending question (linked to a disjoint follow-up)
	//    plus a second question mirrored into Memoria to verify live+Memoria deduplication.
	fActive := h.initSwarm("coord-e2e-p3-active", "Active Inbox", "Weave live answers in place", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DefaultWitnessCount = 2
		r.RequireStrictCrossFamily = true
	})
	spawnParked(fActive, "worker-a", RoleWorker, "auto")
	fActive.task("t-alpha", "Active work on alpha", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/alpha/a.go"}
	})
	fActive.claim("t-alpha", "worker-a")

	noErr(t, h.mgr.RegisterSwarmFollowUps(fActive.id, []memoria.HandoffFollowUp{
		{
			FollowUpID:         "fu-live-beta",
			Title:              "Update beta adapter",
			GoalPurpose:        "Configure beta adapter storage mode",
			Constraints:        "Keep zero allocations",
			DependsOnQuestions: []string{"q-live-only"},
			OwnedPaths:         []string{"pkg/beta/b.go"},
			AutoChain:          true,
		},
	}), "RegisterSwarmFollowUps(active)")

	h.mgr.recordAttention(fActive.id, AttentionEvent{
		ID:             "q-dedup-live",
		MemberName:     "worker-a",
		ConversationID: fActive.conv("worker-a"),
		TrajectoryID:   "traj-dedup",
		StepIndex:      2,
		TaskName:       "t-alpha",
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Select shared codec?",
		Questions:      []lsclient.AskQuestionEntry{{Question: "Select shared codec?"}},
		Pending:        true,
		Timestamp:      now.Add(-2 * time.Minute),
	})
	snapActive, ok := h.mgr.GetSwarm(fActive.id)
	wantTrue(t, ok, "active swarm snapshot")
	preRec := BuildSwarmHandoffRecord(snapActive, snapActive.Attention, nil, nil, nil, now.Add(-2*time.Minute))
	wantEq(t, len(preRec.UnresolvedQuestions), 1, "pre-published handoff question count")
	sharedDK := preRec.UnresolvedQuestions[0].DedupKey
	_, err := h.mgr.PublishSwarmHandoff(preRec, memoria.PublishHandoffOptions{
		ExpectedNew: true,
		RequestID:   "e2e-prepub:" + fActive.id,
		Now:         now.Add(-2 * time.Minute),
	})
	noErr(t, err, "PublishSwarmHandoff(active)")

	// Record live-only question AFTER pre-publish so it has no Memoria row yet.
	h.mgr.recordAttention(fActive.id, AttentionEvent{
		ID:             "q-live-only",
		MemberName:     "worker-a",
		ConversationID: fActive.conv("worker-a"),
		TrajectoryID:   "traj-live",
		StepIndex:      3,
		TaskName:       "t-alpha",
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Select WAL mode?",
		Questions: []lsclient.AskQuestionEntry{{
			Question: "Select WAL mode?",
			Options: []lsclient.AskQuestionOption{
				{ID: "buffered", Text: "Buffered WAL"},
				{ID: "sync", Text: "Sync WAL"},
			},
		}},
		Pending:   true,
		Timestamp: now.Add(-time.Minute),
	})

	// 2. Sibling completed handoff in Memoria sharing sharedDK across swarms.
	_, err = h.mgr.PublishSwarmHandoff(memoria.SwarmHandoffRecord{
		SwarmID:     "swarm-e2e-p3-sib",
		RootSwarmID: "swarm-e2e-p3-sib",
		Title:       "Sibling Shared Dedup",
		GoalPurpose: "Sibling swarm sharing codec question",
		FinalStatus: SwarmStatusCompleted,
		RecordedAt:  now.Add(-90 * time.Second),
		UnresolvedQuestions: []memoria.HandoffQuestion{{
			QuestionID: "q-dedup-sib",
			DedupKey:   sharedDK,
			TaskName:   "t-sib",
			Summary:    "Select shared codec?",
			Prompt:     "Select shared codec?",
			Status:     UnifiedQuestionStatusUnresolved,
			CreatedAt:  now.Add(-90 * time.Second),
			UpdatedAt:  now.Add(-90 * time.Second),
		}},
	}, memoria.PublishHandoffOptions{ExpectedNew: true, RequestID: "e2e-sib-pub", Now: now.Add(-90 * time.Second)})
	noErr(t, err, "PublishSwarmHandoff(sibling)")

	// 3. Completed swarm with a durable Memoria-only question and follow-up.
	fDone := h.initSwarm("coord-e2e-p3-done", "Completed Inbox", "Spawn continuation on answer", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DefaultWitnessCount = 2
	})
	spawnParked(fDone, "worker-d", RoleWorker, "auto")
	spawnParked(fDone, "reviewer-d", RoleVerifier, "auto")
	fDone.task("t-build", "Build artifact", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/done/a.go"} })
	fDone.claim("t-build", "worker-d")
	fDone.complete("t-build", "worker-d", "reviewer-d", "done")
	noErr(t, h.mgr.RegisterSwarmFollowUps(fDone.id, []memoria.HandoffFollowUp{
		{
			FollowUpID:         "fu-done-promote",
			Title:              "Promote release",
			GoalPurpose:        "Publish signed tag",
			DependsOnQuestions: []string{"q-done-ring"},
			OwnedPaths:         []string{"release/tag.txt"},
			AutoChain:          true,
		},
	}), "RegisterSwarmFollowUps(done)")
	h.mgr.recordAttention(fDone.id, AttentionEvent{
		ID:             "q-done-ring",
		MemberName:     "worker-d",
		ConversationID: fDone.conv("worker-d"),
		TrajectoryID:   "traj-done",
		StepIndex:      1,
		TaskName:       "t-build",
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Which release ring?",
		Questions:      []lsclient.AskQuestionEntry{{Question: "Which release ring?"}},
		Pending:        true,
		Timestamp:      now.Add(-30 * time.Second),
	})
	fDone.finish(SwarmStatusCompleted, true)

	// ListUnifiedQuestionInbox aggregates all 4 unique (swarm, dedup_key) entries while deduplicating live+Memoria on fActive.
	allOpen, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{})
	noErr(t, err, "ListUnifiedQuestionInbox(all)")
	wantEq(t, len(allOpen), 4, "4 aggregated entries (live+Memoria q-dedup-live deduplicated into 1)")

	byDK, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{DedupKey: sharedDK})
	noErr(t, err, "ListUnifiedQuestionInbox(dedup_key)")
	wantEq(t, len(byDK), 2, "shared dedup_key matches active unified entry and sibling swarm")

	qUnified, err := h.mgr.GetUnifiedQuestion(fActive.id, sharedDK)
	noErr(t, err, "GetUnifiedQuestion(sharedDK)")
	wantEq(t, qUnified.Source, UnifiedQuestionSourceUnified, "live+Memoria merged into unified source")
	wantTrue(t, qUnified.HasLiveAttention && qUnified.HasMemoriaRecord, "unified flags set")
	wantEq(t, qUnified.Revision, ComputeUnifiedQuestionRevision(qUnified.LiveRevision, qUnified.MemoriaRevision), "composite revision matches")

	qLive, err := h.mgr.GetUnifiedQuestion(fActive.id, "q-live-only")
	noErr(t, err, "GetUnifiedQuestion(q-live-only)")
	wantEq(t, qLive.Source, UnifiedQuestionSourceLive, "active question is live_attention")

	qMem, err := h.mgr.GetUnifiedQuestion(fDone.id, "q-done-ring")
	noErr(t, err, "GetUnifiedQuestion(q-done-ring)")
	wantEq(t, qMem.Source, UnifiedQuestionSourceMemoria, "completed question is memoria_handoff")

	// Stale revision fails closed with ErrQuestionRevisionConflict.
	if _, err := h.mgr.AnswerQuestionAndWeave(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          fActive.id,
		QuestionID:       "q-live-only",
		ExpectedRevision: "stale-rev",
		RequestID:        "req-e2e-stale",
		Answer:           "Buffered WAL",
	}); !errors.Is(err, ErrQuestionRevisionConflict) || errors.Is(err, ErrQuestionAlreadyAnswered) {
		t.Fatalf("expected ErrQuestionRevisionConflict, got %v", err)
	}

	// Answer active swarm's question -> weaves follow-up directly into active DAG with answer bound.
	liveRes, err := h.mgr.AnswerQuestionAndWeave(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          fActive.id,
		QuestionID:       "q-live-only",
		ExpectedRevision: qLive.Revision,
		RequestID:        "req-e2e-live-1",
		Answers:          []memoria.HandoffQuestionAnswer{{QuestionIndex: 0, SelectedOptionIDs: []string{"buffered"}}},
		AnsweredBy:       "operator",
	})
	noErr(t, err, "AnswerQuestionAndWeave(active)")
	wantTrue(t, liveRes.ResolvedLiveAttention && len(liveRes.Outcomes) == 1, "active answer resolved live attention and emitted 1 weave outcome")
	liveOut := liveRes.Outcomes[0]
	wantEq(t, liveOut.Action, WeaveActionWeaveInPlace, "active answer weaves in place")
	wantEq(t, liveOut.TargetSwarmID, fActive.id, "woven into active swarm")
	wantEq(t, len(liveOut.WovenTaskNames), 1, "one task woven")

	activeAfter, ok := h.mgr.GetSwarm(fActive.id)
	wantTrue(t, ok, "active swarm after weave")
	wovenTask := activeAfter.Tasks[liveOut.WovenTaskNames[0]]
	wantTrue(t, wovenTask != nil, "woven task exists in DAG")
	wantTrue(t, strings.Contains(wovenTask.Purpose, "Buffered WAL") && strings.Contains(wovenTask.AcceptanceCriteria, "Buffered WAL"), "answer bound into woven task Purpose and AcceptanceCriteria")

	// Double-answer with a fresh request_id fails closed with ErrQuestionAlreadyAnswered.
	if _, err := h.mgr.AnswerQuestionAndWeave(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          fActive.id,
		QuestionID:       "q-live-only",
		ExpectedRevision: qLive.Revision,
		RequestID:        "req-e2e-live-dup",
		Answer:           "Sync WAL",
	}); !errors.Is(err, ErrQuestionAlreadyAnswered) {
		t.Fatalf("expected ErrQuestionAlreadyAnswered, got %v", err)
	}

	// Operator-level MatchAllByDedupKey fans out across sharedDK, closing both active unified and sibling entries.
	fanoutRes, err := h.mgr.AnswerQuestionAndWeave(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:            fActive.id,
		QuestionID:         qUnified.QuestionID,
		DedupKey:           sharedDK,
		MatchAllByDedupKey: true,
		ExpectedRevision:   qUnified.Revision,
		RequestID:          "req-e2e-fanout",
		Answer:             "zstd",
		AnsweredBy:         "operator",
	})
	noErr(t, err, "AnswerQuestionAndWeave(shared dedup_key fanout)")
	wantTrue(t, fanoutRes.ResolvedLiveAttention && fanoutRes.UpdatedMemoria, "fanout updated both live attention and Memoria")
	openDK, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{DedupKey: sharedDK})
	noErr(t, err, "ListUnifiedQuestionInbox(sharedDK after fanout)")
	wantEq(t, len(openDK), 0, "all siblings sharing dedup_key resolved")

	// Answer completed swarm's question -> spawns and links continuation swarm.
	doneRes, err := h.mgr.AnswerQuestionAndWeave(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          fDone.id,
		QuestionID:       "q-done-ring",
		ExpectedRevision: qMem.Revision,
		RequestID:        "req-e2e-done-1",
		Answer:           "canary",
		AnsweredBy:       "release-mgr",
	})
	noErr(t, err, "AnswerQuestionAndWeave(completed)")
	wantTrue(t, !doneRes.ResolvedLiveAttention && doneRes.UpdatedMemoria && len(doneRes.Outcomes) == 1, "completed answer updated Memoria and emitted 1 outcome")
	doneOut := doneRes.Outcomes[0]
	wantEq(t, doneOut.Action, WeaveActionSpawnContinuation, "completed answer spawns continuation swarm")
	wantTrue(t, doneOut.ContinuationSwarmID != "", "continuation swarm ID populated")

	contSnap, ok := h.mgr.GetSwarm(doneOut.ContinuationSwarmID)
	wantTrue(t, ok && !contSnap.Paused && strings.Contains(contSnap.GoalPurpose, "canary"), "continuation swarm active with bound answer")
	doneRec, err := h.mgr.SwarmHandoff(fDone.id)
	noErr(t, err, "SwarmHandoff(done after weave)")
	wantTrue(t, len(doneRec.FollowUps) == 1 &&
		doneRec.FollowUps[0].Status == memoria.HandoffFollowUpStatusChained &&
		doneRec.FollowUps[0].ChainedSwarmID == doneOut.ContinuationSwarmID, "handoff links follow-up to continuation swarm")
}

// TestContinuityMeshE2E_EagerMeshHedgeAndSpaceMaker exercises Pillar 4:
// strictly read-only PreviewMultiSwarmTurn1 invariance, cross-swarm
// DisjointPathEnvelope conflict checks, eager Turn-1 PlanMultiSwarmTurn1
// routing across healthy mesh nodes, speculative speed-hedge scheduling and
// winner cleanup under idle surplus, and hedge-first MakeSpaceForNonConflictingGraph
// without aborting unique in-flight work.
//
// Because cmd/dag-runner is package main and cannot be imported here, the
// hung-drain shutdown watchdog is verified directly via:
//
//	GOWORK=off go test -v -race -count=1 -run '^(TestShutdownWatchdog|TestResolveShutdownHardDeadline)' ./cmd/dag-runner
//
// Intentionally omits t.Parallel because it resets the process-wide meshbalance model pointer.
func TestContinuityMeshE2E_EagerMeshHedgeAndSpaceMaker(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not found in PATH")
	}
	t.Cleanup(meshbalance.ResetActiveModel)
	meshbalance.ResetActiveModel()

	ctx := context.Background()

	// Part A & B: PreviewMultiSwarmTurn1 read-only invariance, conflict check, and eager Turn-1 routing.
	mgr, _, _ := newTurnLoopTestManager(t, 2)
	mgr.SetMeshDefaultRepo("nectere")
	fed := &meshTestFed{}
	fed.setPeers([]FederationPeerInfo{
		{
			PeerNumber:      "peer-heavy",
			PeerShortID:     "peer-heavy",
			State:           "online",
			Online:          true,
			HelloVerified:   true,
			Eligible:        true,
			FreeSlots:       4,
			MaxLocalWorkers: 8,
			CPUCores:        64,
			MemAvailBytes:   128 << 30,
			Score:           950,
			RTTMs:           12,
			HostKinds:       []string{"runner-heavy"},
		},
		{
			PeerNumber:      "peer-light",
			PeerShortID:     "peer-light",
			State:           "online",
			Online:          true,
			HelloVerified:   true,
			Eligible:        true,
			FreeSlots:       2,
			MaxLocalWorkers: 2,
			CPUCores:        8,
			MemAvailBytes:   16 << 30,
			Score:           550,
			RTTMs:           25,
			HostKinds:       []string{"runner-light"},
		},
		{
			PeerNumber:       "peer-offline",
			PeerShortID:      "peer-offline",
			State:            "offline",
			Online:           false,
			Eligible:         false,
			FreeSlots:        16,
			IneligibleReason: "offline",
		},
	})
	mgr.SetFederationDispatcher(fed)

	repoDir := initTestGitRepo(t, "internal/swarm/engine.go", "internal/core/a.go", "docs/guide.md")
	autoDisp := false
	snapA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "e2e-mesh-a", GoalPurpose: "Active path owner", CoordinatorConvID: "conv-e2e-ma",
		AutoDispatch: &autoDisp, AutoSettle: true, WorkspaceURIs: []string{repoDir},
	})
	noErr(t, err, "InitSwarm A")
	snapB, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "e2e-mesh-b", GoalPurpose: "Eager Turn-1 routing target", CoordinatorConvID: "conv-e2e-mb",
		AutoDispatch: &autoDisp, AutoSettle: true, WorkspaceURIs: []string{repoDir},
	})
	noErr(t, err, "InitSwarm B")

	_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-e2e-ma", Name: "w-a", Role: RoleWorker, Brief: "worker a", StartParked: true, Workspace: WorkspaceWorktree,
	})
	noErr(t, err, "SpawnMember w-a")
	_, err = mgr.CreateTasksBatch(snapA.SwarmID, "conv-e2e-ma", []CreateTaskRequest{
		{Name: "a-active", Purpose: "Owns internal/swarm", OwnedPaths: []string{"internal/swarm/**"}},
		{Name: "a-auth", Purpose: "Unclaimed authorizer reservation", OwnedPaths: []string{"pkg/reserved/r.go"}},
		{Name: "a-done", Purpose: "Cancelled before preview", OwnedPaths: []string{"pkg/done/d.go"}},
	})
	noErr(t, err, "CreateTasksBatch A")
	_, err = mgr.ClaimTask(ClaimTaskRequest{SwarmID: snapA.SwarmID, CallerConvID: "conv-e2e-ma", TaskName: "a-active", Assignee: "w-a"})
	noErr(t, err, "ClaimTask a-active")
	_, err = mgr.CancelTask(CancelTaskRequest{SwarmID: snapA.SwarmID, CallerConvID: "conv-e2e-ma", TaskName: "a-done", Reason: "done before preview"})
	noErr(t, err, "CancelTask a-done")

	heavyTrue := true
	heavyFalse := false
	_, err = mgr.CreateTasksBatch(snapB.SwarmID, "conv-e2e-mb", []CreateTaskRequest{
		{Name: "b-conflict-glob", Purpose: "Hits a-active ** glob", OwnedPaths: []string{"internal/swarm/engine.go"}},
		{Name: "b-conflict-auth", Purpose: "Hits a-auth reservation", OwnedPaths: []string{"pkg/reserved/r.go"}},
		{
			Name:         "b-heavy",
			Purpose:      "Heavy compute implementation and verification",
			CostTier:     "complex",
			HeavyCompute: &heavyTrue,
			OwnedPaths:   []string{"internal/core/a.go", "internal/core/b.go", "internal/core/c.go"},
		},
		{
			Name:           "b-local",
			Purpose:        "Local-only doc check",
			CostTier:       "standard",
			HeavyCompute:   &heavyFalse,
			CapabilityTags: []string{"local_only"},
			OwnedPaths:     []string{"docs/guide.md"},
		},
		{
			Name:           "b-light",
			Purpose:        "Light runner-light task",
			CostTier:       "standard",
			HeavyCompute:   &heavyFalse,
			CapabilityTags: []string{"host_kind:runner-light"},
			OwnedPaths:     []string{"pkg/ui/panel.fari"},
		},
		{
			Name:         "b-clear-done",
			Purpose:      "Hits only cancelled a-done",
			CostTier:     "trivial",
			HeavyCompute: &heavyFalse,
			OwnedPaths:   []string{"pkg/done/d.go"},
		},
	})
	noErr(t, err, "CreateTasksBatch B")

	// Seed scheduler maps to verify PreviewMultiSwarmTurn1 performs zero mutations.
	st := meshSchedulerStateForManager(mgr)
	mkEnv := func(sid, p string) meshbalance.DisjointPathEnvelope {
		return meshbalance.NormalizeEnvelope(meshbalance.DisjointPathEnvelope{
			SwarmID: sid, Repo: "nectere", OwnedPaths: []string{p},
		})
	}
	sentinelPlan := &MultiSwarmTurn1Plan{SwarmID: snapB.SwarmID, AssignedCount: 99, TotalFreeSlots: 12}
	st.mu.Lock()
	st.swarmEnvelopes = map[string][]cachedEnvelopeEntry{
		"stale-swarm": {{SwarmID: "stale-swarm", TaskName: "stale", Active: true, Envelope: mkEnv("stale-swarm", "pkg/stale/s.go")}},
	}
	st.pendingEnvs = map[string]pendingEnvelopeEntry{
		pendingEnvKey(snapA.SwarmID, "a-active"): {Token: 40, ActionID: "act-40", FromAuthorizer: true, Entry: cachedEnvelopeEntry{SwarmID: snapA.SwarmID, TaskName: "a-active", Active: true, Envelope: mkEnv(snapA.SwarmID, "internal/swarm/**")}},
		pendingEnvKey(snapA.SwarmID, "a-auth"):   {Token: 41, ActionID: "act-41", FromAuthorizer: true, Entry: cachedEnvelopeEntry{SwarmID: snapA.SwarmID, TaskName: "a-auth", Active: true, Envelope: mkEnv(snapA.SwarmID, "pkg/reserved/r.go")}},
		pendingEnvKey(snapA.SwarmID, "a-done"):   {Token: 42, ActionID: "act-42", FromAuthorizer: true, Entry: cachedEnvelopeEntry{SwarmID: snapA.SwarmID, TaskName: "a-done", Active: true, Envelope: mkEnv(snapA.SwarmID, "pkg/done/d.go")}},
	}
	st.nextPendingToken = 77
	st.lastTurn1[snapB.SwarmID] = sentinelPlan
	envPtrBefore := reflect.ValueOf(st.swarmEnvelopes).Pointer()
	pendPtrBefore := reflect.ValueOf(st.pendingEnvs).Pointer()
	wantEnvs := map[string][]cachedEnvelopeEntry{"stale-swarm": {cloneCachedEnvelopeEntry(st.swarmEnvelopes["stale-swarm"][0])}}
	wantPending := make(map[string]pendingEnvelopeEntry, len(st.pendingEnvs))
	for k, pe := range st.pendingEnvs {
		pe.Entry = cloneCachedEnvelopeEntry(pe.Entry)
		wantPending[k] = pe
	}
	st.mu.Unlock()

	preview, err := mgr.PreviewMultiSwarmTurn1(ctx, snapB.SwarmID, 2)
	noErr(t, err, "PreviewMultiSwarmTurn1")
	gotPrevConflicts := slices.Clone(preview.SkippedConflict)
	slices.Sort(gotPrevConflicts)
	wantTrue(t, slices.Equal(gotPrevConflicts, []string{"b-conflict-auth", "b-conflict-glob"}), "preview detects active and pending conflicts")
	wantEq(t, preview.AssignedCount, 2, "preview respects fanout cap")
	wantEq(t, len(preview.SkippedCapacity), 2, "preview skips remaining non-conflicting tasks due to cap")

	st.mu.Lock()
	envsUnchanged := reflect.ValueOf(st.swarmEnvelopes).Pointer() == envPtrBefore && reflect.DeepEqual(st.swarmEnvelopes, wantEnvs)
	pendUnchanged := reflect.ValueOf(st.pendingEnvs).Pointer() == pendPtrBefore && reflect.DeepEqual(st.pendingEnvs, wantPending)
	tokUnchanged := st.nextPendingToken == 77
	lastUnchanged := st.lastTurn1[snapB.SwarmID] == sentinelPlan && st.lastTurn1[snapB.SwarmID].AssignedCount == 99
	st.mu.Unlock()
	wantTrue(t, envsUnchanged, "PreviewMultiSwarmTurn1 must not mutate swarmEnvelopes")
	wantTrue(t, pendUnchanged, "PreviewMultiSwarmTurn1 must not mutate pendingEnvs or tokens")
	wantTrue(t, tokUnchanged, "PreviewMultiSwarmTurn1 must not advance nextPendingToken")
	wantTrue(t, lastUnchanged, "PreviewMultiSwarmTurn1 must not overwrite lastTurn1")

	// PlanMultiSwarmTurn1 refreshes index, publishes lastTurn1, and routes across healthy capacity.
	plan, err := mgr.PlanMultiSwarmTurn1(ctx, snapB.SwarmID, 16)
	noErr(t, err, "PlanMultiSwarmTurn1")
	byTask := make(map[string]MultiSwarmTurn1Assignment, len(plan.Assignments))
	for _, a := range plan.Assignments {
		if a.NodeID == "peer-offline" {
			t.Fatalf("assigned %q onto offline peer", a.TaskName)
		}
		byTask[a.TaskName] = a
	}
	wantTrue(t, byTask["b-heavy"].ComlinkPeer == "peer-heavy" && !byTask["b-heavy"].IsLocal, "heavy task steered to peer-heavy")
	wantTrue(t, byTask["b-local"].IsLocal, "local_only task kept local")
	wantTrue(t, byTask["b-light"].ComlinkPeer == "peer-light", "runner-light task steered to peer-light")
	wantTrue(t, byTask["b-clear-done"].TaskName == "b-clear-done", "task overlapping cancelled a-done is assignable")
	wantEq(t, plan.AssignedCount, 4, "all 4 non-conflicting tasks eagerly fanned out")

	st.mu.Lock()
	_, stillStale := st.swarmEnvelopes["stale-swarm"]
	publishedOK := st.lastTurn1[snapB.SwarmID] == plan
	st.mu.Unlock()
	wantTrue(t, !stillStale && publishedOK, "PlanMultiSwarmTurn1 refreshes envelopes and publishes lastTurn1")

	// Explicit CheckCrossSwarmPathConflict catches overlap and clears disjoint paths.
	hit, err := mgr.CheckCrossSwarmPathConflict(ctx, snapB.SwarmID, mkEnv(snapB.SwarmID, "internal/swarm/sub/x.go"), "")
	noErr(t, err, "CheckCrossSwarmPathConflict(overlap)")
	wantTrue(t, hit.Conflict, "overlapping ** path reports conflict")
	clearHit, err := mgr.CheckCrossSwarmPathConflict(ctx, snapB.SwarmID, mkEnv(snapB.SwarmID, "pkg/disjoint/x.go"), "")
	noErr(t, err, "CheckCrossSwarmPathConflict(disjoint)")
	wantTrue(t, !clearHit.Conflict, "disjoint path clears conflict check")

	// Part C: Speculative speed-hedge under idle surplus + winner cleanup.
	mgrH, _, _ := newTurnLoopTestManager(t, 4)
	fedH := &meshTestFed{}
	fedH.setPeers([]FederationPeerInfo{
		{PeerNumber: "peer-h1", PeerShortID: "peer-h1", State: "online", Online: true, HelloVerified: true, Eligible: true, FreeSlots: 4, MaxLocalWorkers: 6, CPUCores: 32, MemAvailBytes: 64 << 30, Score: 900, RTTMs: 14, HostKinds: []string{"runner-heavy"}},
		{PeerNumber: "peer-h2", PeerShortID: "peer-h2", State: "online", Online: true, HelloVerified: true, Eligible: true, FreeSlots: 4, MaxLocalWorkers: 6, CPUCores: 32, MemAvailBytes: 64 << 30, Score: 880, RTTMs: 18, HostKinds: []string{"runner-heavy"}},
	})
	mgrH.SetFederationDispatcher(fedH)
	const coordH = "conv-e2e-hedge"
	snapH, err := mgrH.InitSwarm(ctx, InitSwarmRequest{
		Title: "e2e-hedge", GoalPurpose: "Speculative hedge drill", CoordinatorConvID: coordH,
		AutoDispatch: &autoDisp, AutoSettle: false, WorkspaceURIs: []string{t.TempDir()},
	})
	noErr(t, err, "InitSwarm hedge")
	verH, err := mgrH.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snapH.SwarmID, CallerConvID: coordH, Name: "ver-h", Role: RoleVerifier, Brief: "verifier", StartParked: true})
	noErr(t, err, "SpawnMember ver-h")
	primH, err := mgrH.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snapH.SwarmID, CallerConvID: coordH, Name: "w-prim", Role: RoleWorker, Brief: "primary", StartParked: true, Workspace: WorkspaceInherit})
	noErr(t, err, "SpawnMember w-prim")
	_, err = mgrH.CreateTasksBatch(snapH.SwarmID, coordH, []CreateTaskRequest{
		{Name: "art-root", Purpose: "Critical-path articulation build task", CostTier: "complex", HeavyCompute: &heavyTrue, OwnedPaths: []string{"internal/core/art.go", "internal/core/graph.go", "internal/core/art_test.go"}, Witnesses: []string{verH.Name}},
		{Name: "down-1", Purpose: "Leaf 1", CostTier: "standard", OwnedPaths: []string{"internal/leaf/1.go"}, DependsOn: []PendingTaskDep{{TaskName: "art-root"}}, Witnesses: []string{verH.Name}},
		{Name: "down-2", Purpose: "Leaf 2", CostTier: "standard", OwnedPaths: []string{"internal/leaf/2.go"}, DependsOn: []PendingTaskDep{{TaskName: "art-root"}}, Witnesses: []string{verH.Name}},
		{Name: "down-3", Purpose: "Leaf 3", CostTier: "standard", OwnedPaths: []string{"internal/leaf/3.go"}, DependsOn: []PendingTaskDep{{TaskName: "art-root"}}, Witnesses: []string{verH.Name}},
	})
	noErr(t, err, "CreateTasksBatch hedge")
	_, err = mgrH.ClaimTask(ClaimTaskRequest{SwarmID: snapH.SwarmID, CallerConvID: coordH, TaskName: "art-root", Assignee: primH.Name})
	noErr(t, err, "ClaimTask art-root")

	hedgePlan, err := mgrH.DispatchSpeculativeSpeedHedges(ctx, snapH.SwarmID, coordH, 4, false)
	noErr(t, err, "DispatchSpeculativeSpeedHedges")
	wantTrue(t, len(hedgePlan.Selections) >= 1, "idle surplus schedules speculative speed-hedge")
	backupName := hedgePlan.Selections[0].BackupTaskName
	midH, ok := mgrH.GetSwarm(snapH.SwarmID)
	wantTrue(t, ok && midH.Tasks[backupName] != nil && midH.Tasks[backupName].Status == TaskStatusActive, "backup hedge active")
	wantTrue(t, midH.Tasks["art-root"].SpeculativeGroup != "" && midH.Tasks["art-root"].SpeculativeGroup == midH.Tasks[backupName].SpeculativeGroup, "primary and backup share SpeculativeGroup")

	_, err = mgrH.ReportWork(ReportWorkRequest{SwarmID: snapH.SwarmID, CallerConvID: primH.ConversationID, TaskName: "art-root", Content: "verified", Summary: "done"})
	noErr(t, err, "ReportWork art-root")
	_, err = mgrH.WitnessReview(WitnessReviewRequest{SwarmID: snapH.SwarmID, CallerConvID: verH.ConversationID, TaskName: "art-root", Dissent: false, Assessment: "approved"})
	noErr(t, err, "WitnessReview art-root")
	cleanRes, err := mgrH.ResolveSpeculativeWinner(ctx, snapH.SwarmID, coordH, "art-root", "primary won")
	noErr(t, err, "ResolveSpeculativeWinner")
	wantTrue(t, slices.Contains(cleanRes.CancelledLosers, backupName), "winner cleanup cancels losing backup hedge")

	// Part D: MakeSpaceForNonConflictingGraph sheds duplicate hedges first, then low-prio saturation, never unique work.
	mgrS, _, _ := newTurnLoopTestManager(t, 8)
	mgrS.SetMeshDefaultRepo("nectere")
	const coordS = "conv-e2e-space"
	snapS, err := mgrS.InitSwarm(ctx, InitSwarmRequest{
		Title: "e2e-space", GoalPurpose: "Space-maker drill", CoordinatorConvID: coordS,
		AutoDispatch: &autoDisp, AutoSettle: true, WorkspaceURIs: []string{initTestGitRepo(t, "pkg/alpha/a.go", "pkg/beta/b.go", "pkg/gamma/g.go", "pkg/delta/d.go")},
	})
	noErr(t, err, "InitSwarm space")
	for _, wn := range []string{"w-p1", "w-p2", "w-hp", "w-hh", "w-sat"} {
		ws := WorkspaceInherit
		if wn == "w-hh" {
			ws = WorkspaceWorktree
		}
		var caps []string
		if wn == "w-sat" {
			caps = []string{"low_prio_saturation"}
		}
		_, err := mgrS.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snapS.SwarmID, CallerConvID: coordS, Name: wn, Role: RoleWorker, CapabilityTags: caps, Brief: wn, StartParked: true, Workspace: ws})
		noErr(t, err, "SpawnMember "+wn)
	}
	_, err = mgrS.CreateTasksBatch(snapS.SwarmID, coordS, []CreateTaskRequest{
		{Name: "prim-1", Purpose: "Unique primary 1", OwnedPaths: []string{"pkg/alpha/a.go"}},
		{Name: "prim-2", Purpose: "Unique primary 2", OwnedPaths: []string{"pkg/beta/b.go"}},
		{Name: "hedge-prim", Purpose: "Speculative primary", OwnedPaths: []string{"pkg/gamma/g.go"}},
		{Name: "hedge-dup", Purpose: "Speculative duplicate", OwnedPaths: []string{"pkg/gamma/g.go"}},
		{Name: "sat-low", Purpose: "Low-prio saturation slot", CostTier: "trivial", HeavyCompute: &heavyFalse, CapabilityTags: []string{"low_prio_saturation"}, OwnedPaths: []string{"pkg/delta/d.go"}},
	})
	noErr(t, err, "CreateTasksBatch space")

	lsS, err := mgrS.getLive(snapS.SwarmID)
	noErr(t, err, "getLive space")
	noErr(t, mgrS.lockHydrated(lsS), "lockHydrated space")
	tasksS := lsS.aggregate.Tasks()
	tasksS["hedge-prim"].SpeculativeGroup = "grp-gamma"
	tasksS["hedge-prim"].SpeculativeAttemptID = "attempt-1"
	tasksS["hedge-dup"].SpeculativeGroup = "grp-gamma"
	tasksS["hedge-dup"].SpeculativeAttemptID = "attempt-2"
	lsS.aggregate.RestoreTasks(tasksS, lsS.aggregate.TaskOrder())
	lsS.dirtySet.MarkTask("hedge-prim")
	lsS.dirtySet.MarkTask("hedge-dup")
	_ = lsS.flushDirtyLocked()
	lsS.mu.Unlock()

	for _, cl := range [][2]string{{"prim-1", "w-p1"}, {"prim-2", "w-p2"}, {"hedge-prim", "w-hp"}, {"hedge-dup", "w-hh"}, {"sat-low", "w-sat"}} {
		_, err := mgrS.ClaimTask(ClaimTaskRequest{SwarmID: snapS.SwarmID, CallerConvID: coordS, TaskName: cl[0], Assignee: cl[1]})
		noErr(t, err, "ClaimTask "+cl[0])
	}

	confSpace, err := mgrS.MakeSpaceForNonConflictingGraph(ctx, "incoming-conflict", meshbalance.DisjointPathEnvelope{
		SwarmID: "incoming-conflict", Repo: "nectere", OwnedPaths: []string{"pkg/alpha/a.go"},
	}, 2)
	noErr(t, err, "MakeSpace(conflict)")
	wantTrue(t, confSpace.Plan.IncomingConflict && len(confSpace.Evicted) == 0, "conflicting graph sheds zero slots")

	smRes, err := mgrS.MakeSpaceForNonConflictingGraph(ctx, "incoming-disjoint", meshbalance.DisjointPathEnvelope{
		SwarmID: "incoming-disjoint", Repo: "nectere", OwnedPaths: []string{"pkg/omega/new.go"},
	}, 2)
	noErr(t, err, "MakeSpace(disjoint)")
	wantTrue(t, !smRes.Plan.IncomingConflict && len(smRes.Evicted) == 2, "disjoint graph evicts 2 slots")
	wantTrue(t, smRes.Evicted[0].TaskName == "hedge-dup" && smRes.Evicted[0].TierBand == meshbalance.SlotDuplicateHedge, "duplicate hedge evicted first")
	wantTrue(t, smRes.Evicted[1].TaskName == "sat-low" && smRes.Evicted[1].TierBand == meshbalance.SlotLowPrioSaturation, "low-prio saturation evicted second")

	thirdRes, err := mgrS.MakeSpaceForNonConflictingGraph(ctx, "incoming-disjoint-2", meshbalance.DisjointPathEnvelope{
		SwarmID: "incoming-disjoint-2", Repo: "nectere", OwnedPaths: []string{"pkg/psi/new.go"},
	}, 2)
	noErr(t, err, "MakeSpace(unique only)")
	wantEq(t, len(thirdRes.Evicted), 0, "unique in-flight work is never aborted")

	afterS, ok := mgrS.GetSwarm(snapS.SwarmID)
	wantTrue(t, ok, "space swarm after eviction")
	for _, keep := range []string{"prim-1", "prim-2", "hedge-prim"} {
		wantEq(t, afterS.Tasks[keep].Status, TaskStatusActive, keep+" stays active")
	}
}

// TestContinuityMeshE2E_EngineCausalSoDAndVerifierFamilyGuard exercises both
// engine reliability fixes: (1) BuildSwarmCausalSoD and VerifyCausalSoD succeed
// on out-of-order rewired TaskOrder dependencies plus a skipped parent, and
// (2) GuardPreTurnDispatch never moves a verifier across provider families,
// keeping HasMemberFamilyDrift false.
func TestContinuityMeshE2E_EngineCausalSoDAndVerifierFamilyGuard(t *testing.T) {
	t.Parallel()

	t.Run("OutOfOrderTaskOrderAndSkippedParent", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		mgr, err := NewManager(nil, dir, dir, nil)
		noErr(t, err, "NewManager")
		defer mgr.Close()

		const coordConv = "conv-e2e-causal"
		initSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             "E2E CausalSoD Ordering",
			GoalPurpose:       "Verify 2-pass CausalSoD with out-of-order TaskOrder and skipped parent",
			CoordinatorConvID: coordConv,
			GoalStoreMode:     GoalStoreSharded,
			ShardCount:        4,
			ProtocolVersion:   ProtocolVersionV3,
			ConsensusMode:     "majority",
			AuthorityMembers:  []string{RoleCoordinator, "auth1", "auth2"},
		})
		noErr(t, err, "InitSwarm(v3)")
		sid := initSnap.SwarmID

		_, err = mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
			SwarmID:      sid,
			CallerConvID: coordConv,
			Members: []SpawnMemberRequest{
				{Name: "w1", Role: RoleWorker, Model: "MODEL_GOOGLE_FIXTURE_A", Brief: "Worker 1", StartParked: true},
				{Name: "w2", Role: RoleWorker, Model: "MODEL_OPENAI_FIXTURE_A", Brief: "Worker 2", StartParked: true},
				{Name: "v1", Role: RoleVerifier, Model: "MODEL_ANTHROPIC_FIXTURE_A", Brief: "Verifier 1", StartParked: true},
				{Name: "auth1", Role: RoleOperator, Model: "auto", Brief: "Authority 1", StartParked: true},
				{Name: "auth2", Role: RoleOperator, Model: "auto", Brief: "Authority 2", StartParked: true},
			},
		})
		noErr(t, err, "SpawnMembersMixed")

		// This manager has no LS client (nil); populate v1's resolved ModelEnum
		// from its requested fixture without weakening rmEnum checks.
		if ls, lErr := mgr.getLive(sid); lErr == nil {
			ls.mu.Lock()
			editMemberFixtureLocked(ls, "v1", func(m *MemberRecord) {
				m.ModelEnum = m.ModelRequested
			})
			ls.mu.Unlock()
		}

		curSnap, ok := mgr.GetSwarm(sid)
		wantTrue(t, ok, "GetSwarm")

		_, err = mgr.CreateTasksBatch(sid, coordConv, []CreateTaskRequest{
			{Name: "t_skipped", Purpose: "Skipped parent", AcceptanceCriteria: "N/A", Witnesses: []string{"v1"}, DissentPolicy: "block"},
			{Name: "t_earlier", Purpose: "Earlier task rewired onto newer parent", AcceptanceCriteria: "Passes", DependsOn: []PendingTaskDep{{TaskName: "t_skipped", OnSkip: "continue"}}, Witnesses: []string{"v1"}, DissentPolicy: "block"},
		})
		noErr(t, err, "CreateTasksBatch wave 1")
		_, err = mgr.CreateTasksBatch(sid, coordConv, []CreateTaskRequest{
			{Name: "t_newer_v2", Purpose: "Newer parent appended later", AcceptanceCriteria: "Passes", Witnesses: []string{"v1"}, DissentPolicy: "block"},
		})
		noErr(t, err, "CreateTasksBatch wave 2")

		_, err = mgr.SkipTask(SkipTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_skipped", Reason: "superseded"})
		noErr(t, err, "SkipTask")
		_, err = mgr.RewireTask(RewireTaskRequest{
			SwarmID:          sid,
			CallerConvID:     coordConv,
			TaskName:         "t_earlier",
			DependsOn:        []PendingTaskDep{{TaskName: "t_skipped", OnSkip: "continue"}, {TaskName: "t_newer_v2"}},
			ReplaceDependsOn: true,
			Reason:           "rewire onto newer parent",
		})
		noErr(t, err, "RewireTask")

		for _, step := range []struct {
			task, worker, stage string
		}{
			{"t_newer_v2", "w2", "stage-newer-v2"},
			{"t_earlier", "w1", "stage-earlier"},
		} {
			_, err = mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: step.task, Assignee: step.worker, Witnesses: []string{"v1"}})
			noErr(t, err, "ClaimTask "+step.task)
			_, err = mgr.ReportWork(ReportWorkRequest{
				SwarmID:             sid,
				CallerConvID:        curSnap.Members[step.worker].ConversationID,
				TaskName:            step.task,
				Content:             "# Result " + step.task,
				Summary:             "Done " + step.task,
				ProtocolVersion:     ProtocolVersionV3,
				CausalStageID:       step.stage,
				StreamingSealSigned: true,
			})
			noErr(t, err, "ReportWork "+step.task)
			_, err = mgr.WitnessReview(WitnessReviewRequest{
				SwarmID:         sid,
				CallerConvID:    curSnap.Members["v1"].ConversationID,
				TaskName:        step.task,
				Dissent:         false,
				Assessment:      "Verified " + step.task,
				ProtocolVersion: ProtocolVersionV3,
				ReviewSeverity:  nex.SeverityAdvisory,
				ReviewScore:     0.95,
			})
			noErr(t, err, "WitnessReview "+step.task)
			_, err = mgr.ResolveTask(ResolveTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: step.task, Outcome: "accept", Reason: "verified"})
			noErr(t, err, "ResolveTask "+step.task)
		}

		afterSnap, ok := mgr.GetSwarm(sid)
		wantTrue(t, ok, "GetSwarm after settlement")
		idxEarlier := slices.Index(afterSnap.TaskOrder, "t_earlier")
		idxNewer := slices.Index(afterSnap.TaskOrder, "t_newer_v2")
		wantTrue(t, idxEarlier >= 0 && idxNewer >= 0 && idxEarlier < idxNewer, "t_earlier remains before t_newer_v2 in TaskOrder")

		sodMgr, err := mgr.BuildSwarmCausalSoD(sid)
		noErr(t, err, "BuildSwarmCausalSoD")
		noErr(t, sodMgr.VerifyProofBundle(), "VerifyProofBundle")

		rep, err := mgr.VerifySwarmWithV3(sid, true, false)
		noErr(t, err, "VerifySwarmWithV3")
		wantTrue(t, rep.AllVerified && rep.CausalSoDVerified, "AllVerified and CausalSoDVerified")
	})

	t.Run("VerifierSameProviderFamilyGuard", func(t *testing.T) {
		t0 := time.Date(2026, 12, 24, 6, 0, 0, 0, time.UTC)
		h := newTestHarness(t, withClock(t0), withStoppedWaker(), withStoppedPromptSupervisor())
		h.mgr.BucketController().SetClockForTests(h.now)

		openaiA := lsclient.ModelInfo{ModelEnum: "MODEL_OPENAI_FIXTURE_A", Label: "openai-fixture-a", BucketID: "pool-openai-a", QuotaKnown: true, QuotaPct: 0}
		openaiB := lsclient.ModelInfo{ModelEnum: "MODEL_OPENAI_FIXTURE_B", Label: "openai-fixture-b", BucketID: "pool-openai-b", QuotaKnown: true, QuotaPct: 50}
		googleA := lsclient.ModelInfo{ModelEnum: "MODEL_GOOGLE_FIXTURE_A", Label: "google-fixture-a", BucketID: "pool-google-a", QuotaKnown: true, QuotaPct: 95}
		anthA := lsclient.ModelInfo{ModelEnum: "MODEL_ANTHROPIC_FIXTURE_A", Label: "anthropic-fixture-a", BucketID: "pool-anth-a", QuotaKnown: true, QuotaPct: 85}

		crossOnly := []lsclient.ModelInfo{openaiA, googleA, anthA}
		h.ls.setModels(crossOnly)
		h.mgr.BucketController().UpdateFromModels(crossOnly)

		f := h.initSwarm("conv-e2e-vf", "E2E Verifier Family Guard", "Keep verifiers inside provider family")
		ls := f.live()
		vFlex := f.spawn("v-flex", RoleVerifier, openaiA.ModelEnum, func(r *SpawnMemberRequest) { r.AllowSpillover = true })
		wFlex := f.spawn("w-flex", RoleWorker, openaiA.ModelEnum, func(r *SpawnMemberRequest) { r.AllowSpillover = true })

		setMemberModelForGuardTest(t, ls, vFlex.Name, openaiA, t0)
		setMemberModelForGuardTest(t, ls, wFlex.Name, openaiA, t0)
		ls.mu.Lock()
		members := ls.aggregate.Members()
		members[vFlex.Name].ProviderFamily = "openai"
		members[wFlex.Name].ProviderFamily = "openai"
		ls.aggregate.RestoreMembers(members)
		ls.mu.Unlock()

		sod, err := h.mgr.NewV3CausalSoDManager(f.id)
		noErr(t, err, "NewV3CausalSoDManager")

		// Exhausted openai pool with only google/anthropic healthy -> verifier escalates instead of drifting.
		escRes := h.mgr.GuardPreTurnDispatch(h.ctx, QuotaTurnGuardRequest{
			SwarmID: f.id, MemberName: vFlex.Name, TaskName: "t-v", Models: crossOnly, Now: t0,
			StrictModelPinOverride: ptrBool(false), AllowSpilloverOverride: ptrBool(true),
		})
		wantEq(t, escRes.Action, QuotaGuardActionEscalate, "verifier escalates when only cross-family pools exist")
		wantTrue(t, !escRes.Switched && escRes.ShouldEscalate, "verifier does not switch cross-family")
		wantEq(t, f.state().Members[vFlex.Name].ModelFamily, "openai", "verifier stays in openai family")
		wantTrue(t, !sod.HasMemberFamilyDrift(f.state()), "HasMemberFamilyDrift stays false after escalation")

		// Healthy same-family backup allows switch without drift.
		mixed := []lsclient.ModelInfo{openaiA, openaiB, googleA, anthA}
		h.ls.setModels(mixed)
		h.mgr.BucketController().UpdateFromModels(mixed)
		sameRes := h.mgr.GuardPreTurnDispatch(h.ctx, QuotaTurnGuardRequest{
			SwarmID: f.id, MemberName: vFlex.Name, TaskName: "t-v", Models: mixed, Now: t0,
			StrictModelPinOverride: ptrBool(false), AllowSpilloverOverride: ptrBool(true),
		})
		wantEq(t, sameRes.Action, QuotaGuardActionSwitchPool, "verifier switches to same-family backup")
		wantEq(t, sameRes.ToPool, "pool-openai-b", "verifier chooses pool-openai-b over higher-quota google")
		wantTrue(t, !sod.HasMemberFamilyDrift(f.state()), "HasMemberFamilyDrift stays false after same-family switch")

		// Workers may still spill across provider families.
		workerRes := h.mgr.GuardPreTurnDispatch(h.ctx, QuotaTurnGuardRequest{
			SwarmID: f.id, MemberName: wFlex.Name, TaskName: "t-w", Models: crossOnly, Now: t0,
			StrictModelPinOverride: ptrBool(false), AllowSpilloverOverride: ptrBool(true),
		})
		wantEq(t, workerRes.Action, QuotaGuardActionSwitchPool, "worker can still spill cross-family")
		wantEq(t, workerRes.ToPool, "pool-google-a", "worker chooses highest-quota pool-google-a")
	})
}
