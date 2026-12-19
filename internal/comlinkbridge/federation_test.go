package comlinkbridge

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseWorkspacePeers(t *testing.T) {
	peerA := testPeerNum("wsp00000", "a")
	_, pubA := mustID(t)

	got, err := ParseWorkspacePeers(peerA + "=" + pubA.ID())
	if err != nil {
		t.Fatalf("ParseWorkspacePeers valid: %v", err)
	}
	if got[peerA] != pubA.ID() {
		t.Fatalf("got[%s] = %q, want %q", peerA, got[peerA], pubA.ID())
	}

	if _, err := ParseWorkspacePeers("not-a-valid-peer"); err == nil || !strings.Contains(err.Error(), EnvWorkspacePeers) {
		t.Fatalf("expected invalid %s error, got %v", EnvWorkspacePeers, err)
	}
}

func TestFederationBridgeFailFastInvalidConfig(t *testing.T) {
	clearNodeEnv(t)
	t.Cleanup(InvalidateNodeLabelsCache)

	cases := []struct {
		name    string
		envKey  string
		envVal  string
		opts    FederationOptions
		wantSub string
	}{
		{
			name:    "invalid_allowed_parents",
			opts:    FederationOptions{AllowedParentsRaw: "bad-parent"},
			wantSub: EnvAllowedParents,
		},
		{
			name:    "invalid_allowed_workers",
			opts:    FederationOptions{AllowedWorkersRaw: "bad-worker"},
			wantSub: EnvAllowedWorkers,
		},
		{
			name:    "invalid_workspace_peers",
			opts:    FederationOptions{WorkspacePeersRaw: "bad-workspace-peer"},
			wantSub: EnvWorkspacePeers,
		},
		{
			name:    "invalid_node_labels_env",
			envKey:  EnvNodeLabels,
			envVal:  "invalid key=val",
			wantSub: EnvNodeLabels,
		},
		{
			name:    "invalid_node_taints_env",
			envKey:  EnvNodeTaints,
			envVal:  "key=val:InvalidEffect",
			wantSub: EnvNodeTaints,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearNodeEnv(t)
			if tc.envKey != "" {
				t.Setenv(tc.envKey, tc.envVal)
			}
			opts := tc.opts
			opts.DataDir = t.TempDir()
			fed := NewFederationBridgeWithOptions(nil, nil, opts)
			t.Cleanup(fed.Close)

			initErr := fed.InitializationError()
			if initErr == nil {
				t.Fatalf("expected InitializationError() for %s, got nil", tc.name)
			}
			if !strings.Contains(initErr.Error(), tc.wantSub) {
				t.Fatalf("expected InitializationError() to mention %q, got %v", tc.wantSub, initErr)
			}
		})
	}
}

func TestStartFailFastInvalidConfig(t *testing.T) {
	clearNodeEnv(t)
	t.Cleanup(InvalidateNodeLabelsCache)
	t.Setenv(EnvAllowedParents, "")
	t.Setenv(EnvAllowedWorkers, "")
	t.Setenv(EnvWorkspacePeers, "")
	t.Setenv(EnvAllowedRootPubs, "")
	t.Setenv(EnvPeerPolicies, "")

	missingHandset := filepath.Join(t.TempDir(), "nonexistent-handset")
	cases := []struct {
		name    string
		envKey  string
		envVal  string
		cfg     Config
		wantSub string
	}{
		{
			name:    "cfg_allowed_parents",
			cfg:     Config{AllowedParents: "bad-parent"},
			wantSub: EnvAllowedParents,
		},
		{
			name:    "env_allowed_workers",
			envKey:  EnvAllowedWorkers,
			envVal:  "bad-worker",
			wantSub: EnvAllowedWorkers,
		},
		{
			name:    "cfg_workspace_peers",
			cfg:     Config{WorkspacePeers: "bad-ws"},
			wantSub: EnvWorkspacePeers,
		},
		{
			name:    "cfg_allowed_root_pubs",
			cfg:     Config{AllowedRootPubs: "missing-eq"},
			wantSub: EnvAllowedRootPubs,
		},
		{
			name:    "env_node_labels",
			envKey:  EnvNodeLabels,
			envVal:  "bad key=val",
			wantSub: EnvNodeLabels,
		},
		{
			name:    "env_node_taints",
			envKey:  EnvNodeTaints,
			envVal:  "taint=v:BogusEffect",
			wantSub: EnvNodeTaints,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearNodeEnv(t)
			t.Setenv(EnvAllowedParents, "")
			t.Setenv(EnvAllowedWorkers, "")
			t.Setenv(EnvWorkspacePeers, "")
			t.Setenv(EnvAllowedRootPubs, "")
			if tc.envKey != "" {
				t.Setenv(tc.envKey, tc.envVal)
			}
			cfg := tc.cfg
			cfg.HandsetBinary = missingHandset
			cfg.DataDir = t.TempDir()
			br, err := Start(context.Background(), cfg, nil)
			if err == nil {
				br.Close()
				t.Fatalf("expected Start to fail fast on %s", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("expected Start error mentioning %q (before handset spawn), got %v", tc.wantSub, err)
			}
		})
	}
}
