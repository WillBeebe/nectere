package comlinkbridge

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type hostProfileMockLS struct {
	*daemonTestMockLS
	name    string
	profile string
	models  []lsclient.ModelInfo
}

func (h *hostProfileMockLS) DriverMeta() cursorLocalDriverMeta {
	var m cursorLocalDriverMeta
	m.Name = h.name
	m.Capabilities.ModelProfile = h.profile
	return m
}

func (h *hostProfileMockLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return h.models, nil
}

func TestLocalHostKindsFallback_OpenCodeAndPureClaudeAheadOfCursor(t *testing.T) {
	cases := []struct {
		name     string
		modelIDs []string
		want     []string
	}{
		{
			name:     "opencode_multi_provider_ahead_of_cursor_and_codex",
			modelIDs: []string{"anthropic/claude-haiku-5-5", "google/gemini-3-flash", "openai/gpt-5.4"},
			want:     []string{"opencode"},
		},
		{
			name:     "opencode_openai_slash_ahead_of_codex",
			modelIDs: []string{"openai/gpt-5.4", "openai/gpt-5.3-codex"},
			want:     []string{"opencode"},
		},
		{
			name:     "pure_claude_aliases",
			modelIDs: []string{"haiku", "sonnet", "opus"},
			want:     []string{"claude"},
		},
		{
			name:     "pure_claude_versioned_ahead_of_cursor",
			modelIDs: []string{"claude-4.6-sonnet", "claude-4.6-opus-max"},
			want:     []string{"claude"},
		},
		{
			name:     "pure_claude_with_auto",
			modelIDs: []string{"auto", "claude-haiku-4-5", "claude-sonnet-4-6"},
			want:     []string{"claude"},
		},
		{
			name:     "mixed_cursor_catalog_not_claude",
			modelIDs: []string{"composer-2-fast", "gemini-3-flash", "claude-4.6-sonnet", "gpt-5.4"},
			want:     []string{"cursor"},
		},
		{
			name:     "mixed_cursor_gemini_claude_not_claude",
			modelIDs: []string{"gemini-3-flash", "claude-4.6-sonnet"},
			want:     []string{"cursor"},
		},
		{
			name:     "codex_catalog",
			modelIDs: []string{"gpt-5.1-codex-mini", "gpt-5.3-codex", "gpt-5.4"},
			want:     []string{"codex"},
		},
		{
			name:     "antigravity_placeholders_empty",
			modelIDs: []string{"MODEL_PLACEHOLDER_CUSTOM", "MODEL_CLAUDE_SONNET"},
			want:     nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := localHostKinds(nil, tc.modelIDs)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("localHostKinds(nil, %v) = %v, want %v", tc.modelIDs, got, tc.want)
			}
		})
	}
}

func TestLocalCapacity_ClaudeAndOpenCodeHostKindsAndFamilyQuotaPct(t *testing.T) {
	now := time.Now().UTC()
	reset := now.Add(4 * time.Hour).Format(time.RFC3339)

	// 1. DriverMeta absent + OpenCode models (only anthropic/google buckets): falls back to "opencode" and advertises FamilyQuotaPct["openai"].
	t.Run("fallback_opencode_advertises_openai_quota", func(t *testing.T) {
		dir := t.TempDir()
		ls := newDaemonTestMockLS("oc-fallback") // no DriverMeta() method
		mgr, err := swarm.NewManager(ls, dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		t.Cleanup(mgr.Close)

		mgr.BucketController().UpdateFromModels([]lsclient.ModelInfo{
			{ModelEnum: "anthropic/claude-haiku-5-5", Label: "Claude Haiku 5.5", BucketID: "oc-anth", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
			{ModelEnum: "google/gemini-3-flash", Label: "Gemini 3 Flash", BucketID: "oc-google", QuotaKnown: true, QuotaPct: 85, ResetTime: reset},
		})
		h, err := NewInboundDaemonHandler(mgr, nil, InboundDaemonOptions{
			DataDir:                dir,
			LS:                     ls,
			CompletionPollInterval: -1,
		})
		if err != nil {
			t.Fatalf("NewInboundDaemonHandler: %v", err)
		}
		capInfo := h.LocalCapacity()
		if !slices.Equal(capInfo.HostKinds, []string{"opencode"}) {
			t.Fatalf("HostKinds = %v, want [opencode]", capInfo.HostKinds)
		}
		if pct, ok := capInfo.FamilyQuotaPct["openai"]; !ok || pct <= 0 {
			t.Fatalf("expected FamilyQuotaPct[\"openai\"] > 0 when HostKinds contains opencode, got %v", capInfo.FamilyQuotaPct)
		}
		for _, fam := range []string{"anthropic", "google"} {
			if _, ok := capInfo.FamilyQuotaPct[fam]; !ok {
				t.Fatalf("expected FamilyQuotaPct[%q], got %v", fam, capInfo.FamilyQuotaPct)
			}
		}
	})

	// 2. DriverMeta absent + pure-Claude models: falls back to "claude" ahead of "cursor".
	t.Run("fallback_pure_claude", func(t *testing.T) {
		dir := t.TempDir()
		ls := newDaemonTestMockLS("claude-fallback")
		mgr, err := swarm.NewManager(ls, dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		t.Cleanup(mgr.Close)

		mgr.BucketController().UpdateFromModels([]lsclient.ModelInfo{
			{ModelEnum: "claude-4.6-sonnet", Label: "Claude Sonnet 4.6", BucketID: "claude-anth", QuotaKnown: true, QuotaPct: 88, ResetTime: reset},
			{ModelEnum: "claude-4.6-opus-max", Label: "Claude Opus 4.6", BucketID: "claude-anth", QuotaKnown: true, QuotaPct: 88, ResetTime: reset},
		})
		h, err := NewInboundDaemonHandler(mgr, nil, InboundDaemonOptions{
			DataDir:                dir,
			LS:                     ls,
			CompletionPollInterval: -1,
		})
		if err != nil {
			t.Fatalf("NewInboundDaemonHandler: %v", err)
		}
		capInfo := h.LocalCapacity()
		if !slices.Equal(capInfo.HostKinds, []string{"claude"}) {
			t.Fatalf("HostKinds = %v, want [claude]", capInfo.HostKinds)
		}
		if _, ok := capInfo.FamilyQuotaPct["anthropic"]; !ok {
			t.Fatalf("expected FamilyQuotaPct[\"anthropic\"], got %v", capInfo.FamilyQuotaPct)
		}
	})

	// 3. Explicit DriverMeta for "claude" and "opencode" + Comlink v3 RequiredHostKind/PreferredHostKind routing.
	t.Run("driver_meta_and_comlink_hostkind_routing", func(t *testing.T) {
		for _, host := range []string{"claude", "opencode"} {
			dir := t.TempDir()
			ls := &hostProfileMockLS{
				daemonTestMockLS: newDaemonTestMockLS(host + "-host"),
				name:             host,
				profile:          host,
			}
			mgr, err := swarm.NewManager(ls, dir, dir, nil)
			if err != nil {
				t.Fatalf("NewManager(%s): %v", host, err)
			}
			t.Cleanup(mgr.Close)
			h, err := NewInboundDaemonHandler(mgr, nil, InboundDaemonOptions{
				DataDir:                dir,
				LS:                     ls,
				CompletionPollInterval: -1,
			})
			if err != nil {
				t.Fatalf("NewInboundDaemonHandler(%s): %v", host, err)
			}
			capInfo := h.LocalCapacity()
			if !slices.Equal(capInfo.HostKinds, []string{host}) {
				t.Fatalf("%s HostKinds = %v, want [%s]", host, capInfo.HostKinds, host)
			}
			if host == "opencode" {
				if pct, ok := capInfo.FamilyQuotaPct["openai"]; !ok || pct <= 0 {
					t.Fatalf("opencode FamilyQuotaPct = %v, want openai > 0", capInfo.FamilyQuotaPct)
				}
			}
		}

		ctx := context.Background()
		coordNum := testPeerNum("co", "c")
		claudePeer := testPeerNum("co", "l")
		opencodePeer := testPeerNum("co", "o")
		fed := NewFederationBridgeWithOptions(nil, nil, FederationOptions{
			SelfNumber:        coordNum,
			AllowedWorkersRaw: claudePeer + "," + opencodePeer,
			HostLabel:         "coord-host",
		})
		defer fed.Close()

		claudeCap := HostCapacity{
			MaxLocalWorkers: 8, FreeSlots: 6, CPUCores: 16, CPUIdlePct: 80,
			MemTotalBytes: 32 << 30, MemAvailBytes: 24 << 30,
			NexumVersion: NexumProtocolVersion, AgreementProtocol: ComlinkAgreementV3,
			Capabilities:   DefaultFederationCapabilities(),
			FamilyQuotaPct: map[string]int{"anthropic": 90},
			HostKinds:      []string{"claude"},
			UpdatedAt:      now,
		}
		ocCap := cloneHostCapacity(claudeCap)
		ocCap.HostKinds = []string{"opencode"}
		ocCap.FamilyQuotaPct = map[string]int{"anthropic": 85, "google": 90, "openai": 95}

		fed.mu.Lock()
		fed.circuits[claudePeer] = &hostCircuit{
			peerNumber: claudePeer, callID: "call-cl", state: CircuitOnline,
			protoVersion: ComlinkProtoV3, helloVerified: true, capacity: claudeCap,
		}
		fed.circuits[opencodePeer] = &hostCircuit{
			peerNumber: opencodePeer, callID: "call-oc", state: CircuitOnline,
			protoVersion: ComlinkProtoV3, helloVerified: true, capacity: ocCap,
		}
		fed.publishPeerDirSnapshotLocked()
		fed.mu.Unlock()

		if p, ok := fed.SelectBestRemotePeerForTask(swarm.RemotePeerSelectionRequest{
			RequiredHostKind: "claude", MinFreeSlots: 1, Now: now,
		}); !ok || p != claudePeer {
			t.Fatalf("RequiredHostKind=claude got (%q,%v), want %q", p, ok, claudePeer)
		}
		if p, ok := fed.SelectBestRemotePeerForTask(swarm.RemotePeerSelectionRequest{
			RequiredHostKind: "opencode", MinFreeSlots: 1, Now: now,
		}); !ok || p != opencodePeer {
			t.Fatalf("RequiredHostKind=opencode got (%q,%v), want %q", p, ok, opencodePeer)
		}
		listed, err := fed.ListFederationPeers(ctx, swarm.FederationPeerQuery{RequiredHostKind: "opencode"})
		if err != nil || len(listed) != 2 ||
			!listed[0].Eligible || listed[0].PeerNumber != opencodePeer ||
			listed[1].Eligible || listed[1].IneligibleReason != "host_kind_mismatch" {
			t.Fatalf("ListFederationPeers(opencode) = %+v err=%v", listed, err)
		}
	})
}
