package swarm

import (
	"context"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func initMultiRepoContainerForTest(t *testing.T) (containerDir, nectereDir, fariDir string) {
	t.Helper()
	containerDir = t.TempDir()
	nectereDir = filepath.Join(containerDir, "nectere")
	fariDir = filepath.Join(containerDir, "fari")

	initRepo := func(dir string, files map[string]string) {
		for rel, content := range files {
			full := filepath.Join(dir, filepath.FromSlash(rel))
			noErr(t, os.MkdirAll(filepath.Dir(full), 0o755), "mkdir")
			noErr(t, os.WriteFile(full, []byte(content), 0o644), "write")
		}
		runGit := func(args ...string) {
			cmd := exec.Command("git", args...)
			cmd.Dir = dir
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("git %v in %s: %v\n%s", args, dir, err, string(out))
			}
		}
		runGit("init", "-b", "main")
		runGit("add", "-A")
		runGit("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "init")
	}

	initRepo(nectereDir, map[string]string{
		"go.mod":    "module example.com/nectere-sub\n\ngo 1.22\n",
		"README.md": "nectere subrepo\n",
		"pkg/calc.go": strings.Join([]string{
			"package pkg",
			"",
			"func Alpha(x int) int {",
			"\treturn x + 1",
			"}",
			"",
		}, "\n"),
		"pkg/calc_test.go": strings.Join([]string{
			"package pkg",
			"",
			"import \"testing\"",
			"",
			"func TestAlpha(t *testing.T) {",
			"\tif Alpha(1) == 0 {",
			"\t\tt.Fatal(\"zero\")",
			"\t}",
			"}",
			"",
		}, "\n"),
	})
	initRepo(fariDir, map[string]string{
		"README.md":       "fari sibling repo\n",
		"wire/marker.txt": "sibling-fari-ok\n",
	})
	return containerDir, nectereDir, fariDir
}

func TestWorkspaceModePolicy_FariDigestAndMatrix(t *testing.T) {
	src, err := os.ReadFile("workspace_mode_policy.fari")
	noErr(t, err, "read workspace_mode_policy.fari")
	gen, err := os.ReadFile("workspace_mode_policy_gen.go")
	noErr(t, err, "read workspace_mode_policy_gen.go")
	noErr(t, faribuild.CheckGenerated("swarm", src, gen), "faribuild.CheckGenerated(workspace_mode_policy)")

	// Direct compiled Fari decision sanity checks.
	fariCoW, err := WorkspaceModePolicySelect(WorkspaceModePolicySelectInput{
		WorkerLike:             true,
		HasGitWorkspace:        true,
		SingleGitRepo:          true,
		TargetHasFuseOverlayfs: true,
	})
	noErr(t, err, "WorkspaceModePolicySelect cow")
	wantEq(t, fariCoW.Ruling, "grant", "cow ruling")
	wantEq(t, fariCoW.Value, WorkspaceCoW, "cow value")

	fariWT, err := WorkspaceModePolicySelect(WorkspaceModePolicySelectInput{
		WorkerLike:             true,
		HasGitWorkspace:        true,
		SingleGitRepo:          true,
		TargetHasFuseOverlayfs: false,
	})
	noErr(t, err, "WorkspaceModePolicySelect worktree")
	wantEq(t, fariWT.Value, WorkspaceWorktree, "worktree fallback value")

	fariDeny, err := WorkspaceModePolicySelect(WorkspaceModePolicySelectInput{
		ExplicitMode: "bogus",
	})
	noErr(t, err, "WorkspaceModePolicySelect invalid explicit")
	wantEq(t, fariDeny.Ruling, "deny", "invalid explicit denied")

	singleRepo, _ := initSwarmCoWTestRepo(t)
	containerDir, nectereDir, _ := initMultiRepoContainerForTest(t)
	nonGitDir := t.TempDir()

	cases := []struct {
		name           string
		in             WorkspaceModeInput
		wantMode       string
		wantRepoDir    string
		wantSubRepo    string
		wantSiblings   []string
		wantSingleRepo bool
		wantMultiSpan  bool
		wantErr        bool
	}{
		{
			name: "single_repo_write_worker_with_fuse_selects_cow",
			in: WorkspaceModeInput{
				Role:                   RoleWorker,
				WorkspaceDir:           singleRepo,
				OwnedPaths:             []string{"pkg/calc.go"},
				TargetHasFuseOverlayFS: true,
			},
			wantMode:       WorkspaceCoW,
			wantRepoDir:    singleRepo,
			wantSingleRepo: true,
		},
		{
			name: "single_repo_write_worker_without_fuse_falls_back_to_worktree",
			in: WorkspaceModeInput{
				Role:                   RoleWorker,
				WorkspaceDir:           singleRepo,
				OwnedPaths:             []string{"pkg/calc.go"},
				TargetHasFuseOverlayFS: false,
			},
			wantMode:       WorkspaceWorktree,
			wantRepoDir:    singleRepo,
			wantSingleRepo: true,
		},
		{
			name: "read_only_worker_selects_inherit",
			in: WorkspaceModeInput{
				Role:                   RoleWorker,
				ReadOnly:               true,
				WorkspaceDir:           singleRepo,
				OwnedPaths:             []string{"pkg/calc.go"},
				TargetHasFuseOverlayFS: true,
			},
			wantMode:       WorkspaceInherit,
			wantRepoDir:    singleRepo,
			wantSingleRepo: true,
		},
		{
			name: "verifier_selects_inherit",
			in: WorkspaceModeInput{
				Role:                   RoleVerifier,
				WorkspaceDir:           singleRepo,
				OwnedPaths:             []string{"pkg/calc.go"},
				TargetHasFuseOverlayFS: true,
			},
			wantMode:       WorkspaceInherit,
			wantRepoDir:    singleRepo,
			wantSingleRepo: true,
		},
		{
			name: "non_worker_role_planner_selects_inherit",
			in: WorkspaceModeInput{
				Role:                   RolePlanner,
				WorkspaceDir:           singleRepo,
				OwnedPaths:             []string{"pkg/calc.go"},
				TargetHasFuseOverlayFS: true,
			},
			wantMode:       WorkspaceInherit,
			wantRepoDir:    singleRepo,
			wantSingleRepo: true,
		},
		{
			name: "non_worker_role_healer_selects_inherit",
			in: WorkspaceModeInput{
				Role:                   RoleHealer,
				WorkspaceDir:           singleRepo,
				OwnedPaths:             []string{"pkg/calc.go"},
				TargetHasFuseOverlayFS: true,
			},
			wantMode:       WorkspaceInherit,
			wantRepoDir:    singleRepo,
			wantSingleRepo: true,
		},
		{
			name: "forked_worker_selects_inherit",
			in: WorkspaceModeInput{
				Role:                   RoleWorker,
				HasForkFrom:            true,
				WorkspaceDir:           singleRepo,
				OwnedPaths:             []string{"pkg/calc.go"},
				TargetHasFuseOverlayFS: true,
			},
			wantMode:       WorkspaceInherit,
			wantRepoDir:    singleRepo,
			wantSingleRepo: true,
		},
		{
			name: "non_git_workspace_selects_inherit",
			in: WorkspaceModeInput{
				Role:                   RoleWorker,
				WorkspaceDir:           nonGitDir,
				OwnedPaths:             []string{"notes.md"},
				TargetHasFuseOverlayFS: true,
			},
			wantMode:       WorkspaceInherit,
			wantSingleRepo: false,
		},
		{
			name: "multi_repo_container_single_subrepo_with_fuse_selects_cow_and_siblings",
			in: WorkspaceModeInput{
				Role:                   RoleWorker,
				WorkspaceDir:           containerDir,
				OwnedPaths:             []string{"nectere/pkg/calc.go", "nectere/pkg/calc_test.go"},
				ReadPaths:              []string{"fari/wire/marker.txt"},
				TargetHasFuseOverlayFS: true,
			},
			wantMode:       WorkspaceCoW,
			wantRepoDir:    nectereDir,
			wantSubRepo:    "nectere",
			wantSiblings:   []string{"fari"},
			wantSingleRepo: true,
		},
		{
			name: "multi_repo_container_single_subrepo_glob_without_fuse_selects_worktree",
			in: WorkspaceModeInput{
				Role:                   RoleWorker,
				WorkspaceDir:           containerDir,
				OwnedPaths:             []string{"nectere/..."},
				ReadPaths:              []string{"../fari/README.md"},
				TargetHasFuseOverlayFS: false,
			},
			wantMode:       WorkspaceWorktree,
			wantRepoDir:    nectereDir,
			wantSubRepo:    "nectere",
			wantSiblings:   []string{"fari"},
			wantSingleRepo: true,
		},
		{
			name: "multi_repo_container_spanning_owned_paths_selects_inherit",
			in: WorkspaceModeInput{
				Role:                   RoleWorker,
				WorkspaceDir:           containerDir,
				OwnedPaths:             []string{"nectere/pkg/calc.go", "fari/README.md"},
				TargetHasFuseOverlayFS: true,
			},
			wantMode:       WorkspaceInherit,
			wantSingleRepo: false,
			wantMultiSpan:  true,
		},
		{
			name: "multi_repo_container_empty_owned_paths_selects_inherit",
			in: WorkspaceModeInput{
				Role:                   RoleWorker,
				WorkspaceDir:           containerDir,
				TargetHasFuseOverlayFS: true,
			},
			wantMode:       WorkspaceInherit,
			wantSingleRepo: false,
		},
		{
			name: "direct_repo_escaping_owned_path_selects_inherit",
			in: WorkspaceModeInput{
				Role:                   RoleWorker,
				WorkspaceDir:           singleRepo,
				OwnedPaths:             []string{"../other/file.go"},
				TargetHasFuseOverlayFS: true,
			},
			wantMode:       WorkspaceInherit,
			wantRepoDir:    singleRepo,
			wantSingleRepo: false,
			wantMultiSpan:  true,
		},
		{
			name: "explicit_inherit_overrides_policy",
			in: WorkspaceModeInput{
				ExplicitMode:           WorkspaceInherit,
				Role:                   RoleWorker,
				WorkspaceDir:           singleRepo,
				OwnedPaths:             []string{"pkg/calc.go"},
				TargetHasFuseOverlayFS: true,
			},
			wantMode:       WorkspaceInherit,
			wantRepoDir:    singleRepo,
			wantSingleRepo: true,
		},
		{
			name: "explicit_auto_delegates_to_policy",
			in: WorkspaceModeInput{
				ExplicitMode:           "auto",
				Role:                   RoleWorker,
				WorkspaceDir:           singleRepo,
				OwnedPaths:             []string{"pkg/calc.go"},
				TargetHasFuseOverlayFS: true,
			},
			wantMode:       WorkspaceCoW,
			wantRepoDir:    singleRepo,
			wantSingleRepo: true,
		},
		{
			name: "invalid_explicit_mode_returns_error",
			in: WorkspaceModeInput{
				ExplicitMode: "invalid-mode",
				Role:         RoleWorker,
			},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dec, err := EvaluateWorkspaceMode(tc.in)
			if tc.wantErr {
				wantTrue(t, err != nil, "expected error for invalid explicit mode")
				return
			}
			noErr(t, err, "EvaluateWorkspaceMode")
			wantEq(t, dec.Mode, tc.wantMode, "Mode")
			wantEq(t, dec.SingleGitRepo, tc.wantSingleRepo, "SingleGitRepo")
			wantEq(t, dec.SpansMultiRepo, tc.wantMultiSpan, "SpansMultiRepo")
			if tc.wantRepoDir != "" {
				wantEq(t, dec.ResolvedRepoDir, tc.wantRepoDir, "ResolvedRepoDir")
			}
			if tc.wantSubRepo != "" {
				wantEq(t, dec.SubRepoName, tc.wantSubRepo, "SubRepoName")
			}
			if len(tc.wantSiblings) > 0 {
				wantTrue(t, slices.Equal(dec.SiblingReadRepos, tc.wantSiblings), "SiblingReadRepos=%v want=%v", dec.SiblingReadRepos, tc.wantSiblings)
			}
		})
	}
}

func TestMemberPlacement_WorkspaceModeHelpersAndRemotePeerFuse(t *testing.T) {
	containerDir, nectereDir, _ := initMultiRepoContainerForTest(t)
	h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

	fed := &taskSchedProfileFed{
		dirPeers: []FederationPeerInfo{
			{
				PeerNumber:     "peer-fuse-01",
				PeerShortID:    "peer-fuse",
				HostLabel:      "mesh-peer-fuse",
				Online:         true,
				State:          "online",
				Eligible:       true,
				FreeSlots:      8,
				AvailableTools: []string{"git", "go", "fuse_overlayfs"},
			},
			{
				PeerNumber:     "peer-nofuse-02",
				PeerShortID:    "peer-nofuse",
				HostLabel:      "mesh-peer-nofuse",
				Online:         true,
				State:          "online",
				Eligible:       true,
				FreeSlots:      8,
				AvailableTools: []string{"git", "go"},
			},
		},
	}
	h.mgr.SetFederationDispatcher(fed)

	containerURI := (&url.URL{Scheme: "file", Path: containerDir}).String()
	f := h.initSwarm("conv-coord-ws-place", "Workspace Mode Placement", "Test Fari workspace mode placement helpers",
		func(r *InitSwarmRequest) {
			r.WorkspaceURIs = []string{containerURI}
			r.AutoDispatch = boolPtr(false)
		})
	f.tasks(
		CreateTaskRequest{Name: "t_sub_a", Purpose: "Edit nectere calc", OwnedPaths: []string{"nectere/pkg/calc.go"}, ReadPaths: []string{"fari/wire/marker.txt"}},
		CreateTaskRequest{Name: "t_sub_b", Purpose: "Edit nectere test", OwnedPaths: []string{"nectere/pkg/calc_test.go"}},
		CreateTaskRequest{Name: "t_other_repo", Purpose: "Edit fari", OwnedPaths: []string{"fari/README.md"}},
		CreateTaskRequest{Name: "t_ro", Purpose: "Inspect nectere", ReadOnly: true, ReadPaths: []string{"nectere/pkg/calc.go"}},
	)

	// Remote peer capability probing for fuse_overlayfs.
	wantTrue(t, h.mgr.TargetHostHasFuseOverlayFS(h.ctx, TransportComlink, "mesh-peer-fuse"), "remote peer with fuse_overlayfs")
	wantTrue(t, !h.mgr.TargetHostHasFuseOverlayFS(h.ctx, TransportComlink, "mesh-peer-nofuse"), "remote peer without fuse_overlayfs")

	// Remote peer with fuse_overlayfs -> cow + resolved sub-repo root.
	decRemoteCoW := h.mgr.ResolveMemberWorkspaceMode(h.ctx, WorkspaceModePlacementRequest{
		SwarmID:       f.id,
		Role:          RoleWorker,
		TaskName:      "t_sub_a",
		TransportMode: TransportComlink,
		ComlinkPeer:   "peer-fuse-01",
	})
	wantEq(t, decRemoteCoW.Mode, WorkspaceCoW, "remote peer fuse_overlayfs selects cow")
	wantEq(t, decRemoteCoW.ResolvedRepoDir, nectereDir, "resolved sub-repo root")
	wantEq(t, decRemoteCoW.SubRepoName, "nectere", "sub-repo name")
	wantTrue(t, slices.Equal(decRemoteCoW.SiblingReadRepos, []string{"fari"}), "referenced sibling repo detected")

	// Remote peer without fuse_overlayfs -> worktree fallback.
	decRemoteWT := h.mgr.ResolveMemberWorkspaceMode(h.ctx, WorkspaceModePlacementRequest{
		SwarmID:       f.id,
		Role:          RoleWorker,
		TaskName:      "t_sub_a",
		TransportMode: TransportComlink,
		ComlinkPeer:   "peer-nofuse-02",
	})
	wantEq(t, decRemoteWT.Mode, WorkspaceWorktree, "remote peer without fuse_overlayfs falls back to worktree")

	// Batch TurnLoop helper: tasks sharing one sub-repo -> cow; tasks spanning two repos -> inherit.
	fuseTrue := true
	decBatchSame := h.mgr.ResolveMemberWorkspaceMode(h.ctx, WorkspaceModePlacementRequest{
		SwarmID:                f.id,
		Role:                   RoleWorker,
		TaskNames:              []string{"t_sub_a", "t_sub_b"},
		TargetHasFuseOverlayFS: &fuseTrue,
	})
	wantEq(t, decBatchSame.Mode, WorkspaceCoW, "same sub-repo batch selects cow")

	decBatchSpan := h.mgr.ResolveMemberWorkspaceMode(h.ctx, WorkspaceModePlacementRequest{
		SwarmID:                f.id,
		Role:                   RoleWorker,
		TaskNames:              []string{"t_sub_a", "t_other_repo"},
		TargetHasFuseOverlayFS: &fuseTrue,
	})
	wantEq(t, decBatchSpan.Mode, WorkspaceInherit, "multi-repo batch selects inherit")
	wantTrue(t, decBatchSpan.SpansMultiRepo, "multi-repo batch sets SpansMultiRepo")

	// Read-only task & verifier -> inherit.
	decRO := h.mgr.ResolveMemberWorkspaceMode(h.ctx, WorkspaceModePlacementRequest{
		SwarmID:                f.id,
		Role:                   RoleWorker,
		TaskName:               "t_ro",
		TargetHasFuseOverlayFS: &fuseTrue,
	})
	wantEq(t, decRO.Mode, WorkspaceInherit, "read-only task selects inherit")

	decVer := h.mgr.ResolveMemberWorkspaceMode(h.ctx, WorkspaceModePlacementRequest{
		SwarmID:                f.id,
		Role:                   RoleVerifier,
		TaskName:               "t_sub_a",
		TargetHasFuseOverlayFS: &fuseTrue,
	})
	wantEq(t, decVer.Mode, WorkspaceInherit, "verifier selects inherit")

	// Locked helper for TurnLoop readiness checks (turnloop_actions.go).
	ls, err := h.mgr.getLiveShallow(f.id)
	noErr(t, err, "getLiveShallow")
	ls.mu.RLock()
	tkSub := ls.aggregate.Task("t_sub_a")
	tkRO := ls.aggregate.Task("t_ro")
	lockedCoW := h.mgr.ResolveTaskWorkspaceModeLocked(ls, tkSub, RoleWorker, true)
	lockedWT := h.mgr.ResolveTaskWorkspaceModeLocked(ls, tkSub, RoleWorker, false)
	lockedRO := h.mgr.ResolveTaskWorkspaceModeLocked(ls, tkRO, RoleWorker, true)
	lockedVer := h.mgr.ResolveTaskWorkspaceModeLocked(ls, tkSub, RoleVerifier, true)
	ls.mu.RUnlock()

	wantEq(t, lockedCoW.Mode, WorkspaceCoW, "locked helper cow")
	wantEq(t, lockedWT.Mode, WorkspaceWorktree, "locked helper worktree fallback")
	wantEq(t, lockedRO.Mode, WorkspaceInherit, "locked helper read-only inherit")
	wantEq(t, lockedVer.Mode, WorkspaceInherit, "locked helper verifier inherit")

	// Local worktree backend kill switch disables local fuse_overlayfs advertisement.
	t.Setenv(worktree.EnvWorktreeBackend, worktree.BackendWorktree)
	wantTrue(t, !h.mgr.TargetHostHasFuseOverlayFS(h.ctx, TransportLocal, ""), "backend=worktree disables local fuse_overlayfs")

	// Opt-in NECTERE_LOCAL_COW=policy activates Fari policy automatically in SpawnMember.
	t.Setenv(envLocalCoW, "policy")
	wPolicy := f.spawn("w-policy", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.TaskName = "t_sub_a"
	})
	wantEq(t, wPolicy.WorkspaceMode, WorkspaceWorktree, "policy with backend=worktree falls back to worktree")
	wantTrue(t, wPolicy.Worktree != nil && wPolicy.Worktree.RepoRoot == nectereDir, "worktree resolved to nectere sub-repo, got %+v", wPolicy.Worktree)

	vPolicy := f.spawn("v-policy", RoleVerifier, "", parked)
	wantEq(t, vPolicy.WorkspaceMode, WorkspaceInherit, "policy keeps verifier on inherit")

	// resolveForkTarget rejects forking from a CoW worker and defaults blank mode via Fari policy.
	wCoW := f.spawn("w-cow", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.TaskName = "t_sub_b"
		r.Workspace = WorkspaceCoW
	})
	wantEq(t, wCoW.WorkspaceMode, WorkspaceCoW, "w-cow WorkspaceMode")
	_, forkErr := h.mgr.resolveForkTarget(h.ctx, ls, wCoW.Name, "", RoleWorker)
	wantErr(t, forkErr, "cannot fork into different worktree/cow workspace")
}
