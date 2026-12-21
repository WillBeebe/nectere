package swarm

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/scriptum"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
)

func setupScriptumSwarm(t *testing.T, dataDir, repoDir, filename, base string) (*Manager, string, map[string]string) {
	t.Helper()
	ctx := t.Context()
	if err := os.WriteFile(filepath.Join(repoDir, filename), []byte(base), 0600); err != nil {
		t.Fatal(err)
	}
	mgr, err := NewManager(nil, dataDir, dataDir, nil)
	noErr(t, err, "NewManager")
	coord := "conv-coord-scriptum"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Scriptum Durable",
		GoalPurpose:       "Verify Scriptum durability and roots",
		CoordinatorConvID: coord,
		WorkspaceURIs:     []string{repoDir},
	})
	noErr(t, err, "InitSwarm")
	convs := map[string]string{"coordinator": coord}
	for _, spec := range []struct{ name, role string }{
		{"owner", RoleWorker}, {"contrib1", RoleWorker}, {"contrib2", RoleWorker}, {"review", RoleVerifier},
	} {
		rec, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coord, Name: spec.name, Role: spec.role, Brief: spec.name,
		})
		noErr(t, err, "SpawnMember "+spec.name)
		convs[spec.name] = rec.ConversationID
	}
	_, err = mgr.CreateTask(CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coord,
		Name:         "edit-file",
		Purpose:      "Collaborative edit",
		OwnedPaths:   []string{filename},
		Outputs:      []string{"patch", "scriptum"},
		Witnesses:    []string{"review"},
	})
	noErr(t, err, "CreateTask")
	_, err = mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: convs["owner"], TaskName: "edit-file",
	})
	noErr(t, err, "ClaimTask")
	return mgr, snap.SwarmID, convs
}

func TestScriptumColonSeparatedRootAllowlist(t *testing.T) {
	ctx := t.Context()
	repo1 := t.TempDir()
	worktree2 := t.TempDir()
	unlisted := t.TempDir()
	sep := string(os.PathListSeparator)

	t.Setenv(EnvScriptumRoot, repo1+sep+worktree2)
	dataDir := t.TempDir()
	mgr, sid, convs := setupScriptumSwarm(t, dataDir, worktree2, "cfg.go", "const v = 1\n")
	defer mgr.Close()

	opened, err := mgr.Scriptum(ctx, sid, convs["coordinator"], "scriptum_open", ScriptumRequest{
		TaskName: "edit-file", Path: "cfg.go", Contributors: []string{"contrib1"},
	})
	noErr(t, err, "open in second colon-separated worktree root")
	if opened.Draft == nil || opened.Draft.Text != "const v = 1\n" {
		t.Fatalf("unexpected draft: %+v", opened)
	}
	_, err = mgr.Scriptum(ctx, sid, convs["coordinator"], "scriptum_discard", ScriptumRequest{TaskName: "edit-file"})
	noErr(t, err, "discard")

	// Relative entry in allowlist must fail closed.
	t.Setenv(EnvScriptumRoot, repo1+sep+"relative/bad")
	if _, err := mgr.Scriptum(ctx, sid, convs["coordinator"], "scriptum_open", ScriptumRequest{
		TaskName: "edit-file", Path: "cfg.go",
	}); err == nil {
		t.Fatal("accepted colon-separated allowlist containing relative path")
	}

	// Unlisted workspace must fail closed.
	t.Setenv(EnvScriptumRoot, repo1+sep+unlisted)
	if _, err := mgr.Scriptum(ctx, sid, convs["coordinator"], "scriptum_open", ScriptumRequest{
		TaskName: "edit-file", Path: "cfg.go",
	}); err == nil {
		t.Fatal("accepted workspace not in colon-separated allowlist")
	}
}

func TestScriptumDurableRestartAllModes(t *testing.T) {
	ctx := t.Context()
	const base = "const delay = 5 * Second\n"
	const secretReason = "scriptum-confidential-reason-xyz"

	modes := []struct {
		name         string
		backend      string
		replicated   bool
		contributors []string
		needLink     bool
	}{
		{name: "shared", contributors: []string{"contrib1"}},
		{name: "replicated_1_contributor", replicated: true, contributors: []string{"contrib1"}, needLink: true},
		{name: "codex_ringplan", backend: "codex", contributors: []string{"contrib1"}},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			if tc.needLink && !link.Available {
				t.Skip("replicated mode requires in-memory Comlink handset")
			}
			dataDir := t.TempDir()
			repoDir := t.TempDir()
			t.Setenv(EnvScriptumRoot, repoDir)
			t.Setenv(EnvScriptumDurable, "1")

			mgr1, sid, convs := setupScriptumSwarm(t, dataDir, repoDir, "policy.go", base)
			opened, err := mgr1.Scriptum(ctx, sid, convs["coordinator"], "scriptum_open", ScriptumRequest{
				TaskName: "edit-file", Path: "policy.go", Backend: tc.backend, Replicated: tc.replicated, Contributors: tc.contributors,
			})
			noErr(t, err, "scriptum_open")

			// Owner applies first edit before restart.
			edit1 := ScriptumRequest{
				TaskName: "edit-file",
				Edit:     scriptum.Edit{Revision: opened.Revision, Offset: strings.Index(base, "5"), Before: "5", After: "250", Reason: secretReason},
			}
			ed1, err := mgr1.Scriptum(ctx, sid, convs["owner"], "scriptum_edit", edit1)
			noErr(t, err, "owner edit")
			assertNoPlaintextOnDisk(t, dataDir, secretReason, "const delay = 5 * Second")

			// Restart #1 BEFORE contributor edit, sync, or report!
			mgr1.Close()
			mgr2, err := NewManager(nil, dataDir, dataDir, nil)
			noErr(t, err, "NewManager restart 1")

			viewAfterRestart, err := mgr2.Scriptum(ctx, sid, convs["owner"], "scriptum_read", ScriptumRequest{TaskName: "edit-file"})
			noErr(t, err, "read after restart 1")
			if viewAfterRestart.Revision != ed1.Revision {
				t.Fatalf("revision changed across restart: got %s want %s", viewAfterRestart.Revision, ed1.Revision)
			}
			if tc.backend == "codex" && viewAfterRestart.Backend != "codex" {
				t.Fatalf("codex backend tag lost across restart: %+v", viewAfterRestart)
			}

			// Contributor submits second edit after restart.
			contribRev := opened.Revision
			secondOffset := strings.Index(base, "Second")
			if !tc.replicated && tc.backend == "" {
				contribRev = viewAfterRestart.Revision
				secondOffset = strings.Index(viewAfterRestart.Draft.Text, "Second")
			}
			edit2 := ScriptumRequest{
				TaskName: "edit-file",
				Edit:     scriptum.Edit{Revision: contribRev, Offset: secondOffset, Before: "Second", After: "Millisecond", Reason: "Use milliseconds"},
			}
			ed2, err := mgr2.Scriptum(ctx, sid, convs["contrib1"], "scriptum_edit", edit2)
			noErr(t, err, "contrib1 edit after restart 1")

			finalRev := ed2.Revision
			if tc.replicated || tc.backend == "codex" {
				synced, err := mgr2.Scriptum(ctx, sid, convs["coordinator"], "scriptum_sync", ScriptumRequest{TaskName: "edit-file"})
				noErr(t, err, "scriptum_sync after restart 1")
				finalRev = synced.Revision
				if synced.Draft == nil || synced.Draft.Text != "const delay = 250 * Millisecond\n" {
					t.Fatalf("unexpected synced text: %+v", synced.Draft)
				}
			}

			// Report, then Restart #2 BEFORE witness review & scriptum_apply!
			_, err = mgr2.Scriptum(ctx, sid, convs["owner"], "scriptum_report", ScriptumRequest{
				TaskName: "edit-file", Edit: scriptum.Edit{Revision: finalRev},
			})
			noErr(t, err, "scriptum_report")
			ls2, err := mgr2.getLive(sid)
			noErr(t, err, "getLive")
			draftPath := scriptumDraftPath(ls2.dir)
			mgr2.Close()

			mgr3, err := NewManager(nil, dataDir, dataDir, nil)
			noErr(t, err, "NewManager restart 2")
			defer mgr3.Close()
			sealedView, err := mgr3.Scriptum(ctx, sid, convs["review"], "scriptum_read", ScriptumRequest{TaskName: "edit-file"})
			noErr(t, err, "witness read after restart 2")
			if sealedView.Draft == nil || !sealedView.Draft.Sealed || sealedView.Draft.Text != "const delay = 250 * Millisecond\n" {
				t.Fatalf("sealed replay mismatch after restart 2: %+v", sealedView)
			}

			_, err = mgr3.WitnessReview(WitnessReviewRequest{
				SwarmID: sid, CallerConvID: convs["review"], TaskName: "edit-file", Dissent: false, Assessment: "Verified after restarts",
			})
			noErr(t, err, "WitnessReview")
			_, err = mgr3.ResolveTask(ResolveTaskRequest{
				SwarmID: sid, CallerConvID: convs["coordinator"], TaskName: "edit-file", Outcome: "accept", Reason: "Accepted",
			})
			noErr(t, err, "ResolveTask")
			_, err = mgr3.Scriptum(ctx, sid, convs["coordinator"], "scriptum_apply", ScriptumRequest{
				TaskName: "edit-file", Edit: scriptum.Edit{Revision: finalRev},
			})
			noErr(t, err, "scriptum_apply after restart 2")

			gotDisk, err := os.ReadFile(filepath.Join(repoDir, "policy.go"))
			noErr(t, err, "ReadFile applied")
			if string(gotDisk) != "const delay = 250 * Millisecond\n" {
				t.Fatalf("checkout = %q, want updated text", gotDisk)
			}
			if _, err := os.Stat(draftPath); !os.IsNotExist(err) {
				t.Fatalf("expected encrypted draft removed after apply, stat err=%v", err)
			}
		})
	}
}

func TestScriptumDurableOptOutAndTamperQuarantine(t *testing.T) {
	ctx := t.Context()
	const base = "const x = 1\n"

	t.Run("opt_out_env_zero", func(t *testing.T) {
		dataDir, repoDir := t.TempDir(), t.TempDir()
		t.Setenv(EnvScriptumRoot, repoDir)
		t.Setenv(EnvScriptumDurable, "0")
		mgr1, sid, convs := setupScriptumSwarm(t, dataDir, repoDir, "a.go", base)
		_, err := mgr1.Scriptum(ctx, sid, convs["coordinator"], "scriptum_open", ScriptumRequest{TaskName: "edit-file", Path: "a.go"})
		noErr(t, err, "open")
		mgr1.Close()

		mgr2, err := NewManager(nil, dataDir, dataDir, nil)
		noErr(t, err, "NewManager 2")
		defer mgr2.Close()
		if _, err := mgr2.Scriptum(ctx, sid, convs["owner"], "scriptum_read", ScriptumRequest{TaskName: "edit-file"}); err == nil {
			t.Fatal("expected draft absent when NECTERE_SCRIPTUM_DURABLE=0")
		}
	})

	t.Run("tampered_aead_quarantined", func(t *testing.T) {
		dataDir, repoDir := t.TempDir(), t.TempDir()
		t.Setenv(EnvScriptumRoot, repoDir)
		t.Setenv(EnvScriptumDurable, "1")
		mgr1, sid, convs := setupScriptumSwarm(t, dataDir, repoDir, "a.go", base)
		_, err := mgr1.Scriptum(ctx, sid, convs["coordinator"], "scriptum_open", ScriptumRequest{TaskName: "edit-file", Path: "a.go"})
		noErr(t, err, "open")
		ls, err := mgr1.getLive(sid)
		noErr(t, err, "getLive")
		aeadPath := scriptumDraftPath(ls.dir)
		mgr1.Close()

		raw, err := os.ReadFile(aeadPath)
		noErr(t, err, "read aead")
		raw[len(raw)-1] ^= 0xff
		noErr(t, os.WriteFile(aeadPath, raw, 0600), "tamper aead")

		mgr2, err := NewManager(nil, dataDir, dataDir, nil)
		noErr(t, err, "NewManager 2")
		defer mgr2.Close()
		if _, err := mgr2.Scriptum(ctx, sid, convs["owner"], "scriptum_read", ScriptumRequest{TaskName: "edit-file"}); err == nil {
			t.Fatal("restored tampered scriptum draft")
		}
		if _, err := os.Stat(aeadPath + scriptumDraftRejected); err != nil {
			t.Fatalf("expected tampered draft quarantined at .rejected: %v", err)
		}
	})
}
