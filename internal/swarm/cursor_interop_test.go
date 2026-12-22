package swarm

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type cursorTestDriverMeta struct {
	Name         string
	Capabilities struct {
		SupportsStreamableHTTPMCP bool
		ModelProfile              string
	}
}

type cursorHTTPFakeLS struct {
	*testFakeLS
	mgr             *Manager
	metaName        string
	modelProfile    string
	supportsHTTPMCP bool
	seenSendTokens  map[string]string
	seenPersistedID map[string]string
	sendSawUnsetTok []string
}

func (c *cursorHTTPFakeLS) DriverMeta() cursorTestDriverMeta {
	var m cursorTestDriverMeta
	m.Name = c.metaName
	m.Capabilities.ModelProfile = c.modelProfile
	m.Capabilities.SupportsStreamableHTTPMCP = c.supportsHTTPMCP
	return m
}

func (c *cursorHTTPFakeLS) SendUserCascadeMessage(ctx context.Context, params lsclient.SendMessageParams) error {
	if c.mgr != nil {
		if tok, ok := c.mgr.LookupExecTokenByConv(params.CascadeID); ok && tok != "" {
			if c.seenSendTokens == nil {
				c.seenSendTokens = make(map[string]string)
			}
			c.seenSendTokens[params.CascadeID] = tok
		} else {
			c.sendSawUnsetTok = append(c.sendSawUnsetTok, params.CascadeID)
		}
		// Verify MemberRecord.ConversationID is already persisted in swarm state before kickoff.
		for _, sum := range c.mgr.ListSwarms() {
			if st, ok := c.mgr.GetSwarm(sum.SwarmID); ok && st != nil {
				for _, m := range st.Members {
					if m != nil && m.ConversationID == params.CascadeID {
						if c.seenPersistedID == nil {
							c.seenPersistedID = make(map[string]string)
						}
						c.seenPersistedID[m.Name] = m.ConversationID
					}
				}
			}
		}
	}
	return c.testFakeLS.SendUserCascadeMessage(ctx, params)
}

func TestCursorHTTPMCP_PersistConvIDBeforeMint_LookupRotateAndKill(t *testing.T) {
	ctx := context.Background()
	fake := newTestFakeLS()
	now := time.Now().UTC()
	fake.setModels(makeCursorTestCatalog(now))

	cLS := &cursorHTTPFakeLS{
		testFakeLS:      fake,
		metaName:        "cursor",
		modelProfile:    "cursor",
		supportsHTTPMCP: true,
	}
	dataDir := t.TempDir()
	mgr, err := NewManager(cLS, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)
	cLS.mgr = mgr

	if prof := mgr.BucketController().ModelProfile(); prof != "cursor" {
		t.Fatalf("BucketController().ModelProfile() = %q, want cursor", prof)
	}

	coordConv := "coord-cursor-1"
	sw, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: coordConv,
		Title:             "Cursor Interop",
		GoalPurpose:       "Verify Cursor HTTP-MCP execauth lifecycle",
		WorkspaceURIs:     []string{"file://" + t.TempDir()},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	mem, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: coordConv,
		Name:         "w-cursor-1",
		Role:         RoleWorker,
		Model:        "composer-2-fast",
		Brief:        "Run cursor task",
	})
	if err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}
	if mem.ConversationID == "" {
		t.Fatal("expected non-empty Worker ConversationID")
	}
	if mem.ExecTokenID == "" {
		t.Fatalf("expected ExecToken minted, got empty ExecTokenID")
	}
	if len(cLS.sendSawUnsetTok) > 0 {
		t.Fatalf("SendUserCascadeMessage fired before exec token was resolvable: %v", cLS.sendSawUnsetTok)
	}
	tokAtSend := cLS.seenSendTokens[mem.ConversationID]
	if tokAtSend == "" || cLS.seenPersistedID["w-cursor-1"] != mem.ConversationID {
		t.Fatalf("expected persisted ConversationID + LookupExecTokenByConv before kickoff; tok=%q persisted=%v", tokAtSend, cLS.seenPersistedID)
	}
	tokLookup, ok := mgr.LookupExecTokenByConv(mem.ConversationID)
	if !ok || tokLookup != tokAtSend {
		t.Fatalf("LookupExecTokenByConv(%q) = (%q,%v), want %q", mem.ConversationID, tokLookup, ok, tokAtSend)
	}

	// Verify minted token against persisted member binding.
	iss := mgr.ExecAuthIssuer()
	claims1, err := iss.Verify(tokLookup)
	if err != nil {
		t.Fatalf("iss.Verify gen1: %v", err)
	}
	if _, err := mgr.VerifyExecMemberBinding(claims1); err != nil {
		t.Fatalf("VerifyExecMemberBinding gen1: %v", err)
	}

	// RotateExecToken must succeed for HTTP-MCP LLM member and update LookupExecTokenByConv.
	rotEnv, err := mgr.RotateExecToken(sw.SwarmID, "w-cursor-1", time.Hour)
	if err != nil {
		t.Fatalf("RotateExecToken HTTP-MCP member: %v", err)
	}
	if rotEnv.ExecToken == "" || rotEnv.ExecToken == tokLookup {
		t.Fatalf("expected fresh rotated token, got %q", rotEnv.ExecToken)
	}
	tokAfterRot, ok := mgr.LookupExecTokenByConv(mem.ConversationID)
	if !ok || tokAfterRot != rotEnv.ExecToken {
		t.Fatalf("LookupExecTokenByConv post-rotate = (%q,%v)", tokAfterRot, ok)
	}
	if _, err := mgr.VerifyExecMemberBinding(claims1); err == nil {
		t.Fatal("expected superseded gen1 claims to fail VerifyExecMemberBinding after rotation")
	}

	// KillMember must revoke LookupExecTokenByConv and cancel LS cascade.
	if _, err := mgr.KillMember(ctx, sw.SwarmID, coordConv, "w-cursor-1", false); err != nil {
		t.Fatalf("KillMember: %v", err)
	}
	if _, ok := mgr.LookupExecTokenByConv(mem.ConversationID); ok {
		t.Fatal("expected LookupExecTokenByConv=false after KillMember")
	}
}

func TestCrossFamilyWitnesses_ExcludeAutoAndIncludeOpenAIComposer(t *testing.T) {
	now := time.Now().UTC()
	h := newTestHarness(t)
	h.ls.setModels(makeCursorTestCatalog(now))

	sw := h.initSwarm("coord-cf-1", "Cross Family Cursor", "cross-family test")
	ls, err := h.mgr.getLive(sw.id)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}

	ls.mu.Lock()
	for _, rec := range []*MemberRecord{
		{Name: "w1", Role: RoleWorker, State: MemberStateWorking, ModelFamily: "google", PublicID: "pub-w1", ConversationID: "conv-w1"},
		{Name: "v-auto", Role: RoleVerifier, State: MemberStateWaiting, WakeMode: WakeModeAny, ModelFamily: "auto", ModelEnum: "auto", ModelLabel: "Auto", PublicID: "pub-va", ConversationID: "conv-va"},
		{Name: "v-openai", Role: RoleVerifier, State: MemberStateWaiting, WakeMode: WakeModeAny, ModelFamily: "openai", ModelEnum: "gpt-5.4", ModelLabel: "GPT-5.4", PublicID: "pub-vo", ConversationID: "conv-vo"},
		{Name: "v-composer", Role: RoleVerifier, State: MemberStateWaiting, WakeMode: WakeModeAny, ModelFamily: "composer", ModelEnum: "composer-2", ModelLabel: "Composer 2", PublicID: "pub-vc", ConversationID: "conv-vc"},
	} {
		if _, err := ls.aggregate.EnrollMember(rec, now); err != nil {
			ls.mu.Unlock()
			t.Fatalf("EnrollMember(%s): %v", rec.Name, err)
		}
	}
	wits := h.mgr.selectWitnessesLocked(ls, &TaskRecord{Name: "t1"}, "w1", ClaimTaskRequest{WitnessStrategy: "cross_family", WitnessCount: 2})
	ls.mu.Unlock()

	if len(wits) != 2 {
		t.Fatalf("expected 2 witnesses, got %v", wits)
	}
	for _, w := range wits {
		if w == "v-auto" {
			t.Fatalf("virtual auto verifier must be excluded from cross_family witnesses: %v", wits)
		}
	}

	// Verify real attachLazyPoolVerifiersLocked in lineage.go also excludes "auto" and picks openai + composer.
	tracker := newRootTreeTracker(sw.id, RecursionPolicy{}, TreeBudget{MaxTokens: 100000}, now)
	for _, pv := range []poolVerifierInfo{
		{Name: "p-auto", ConvID: "conv-pa", PublicID: "pub-pa", ModelFamily: "auto", ModelEnum: "auto"},
		{Name: "p-openai", ConvID: "conv-po", PublicID: "pub-po", ModelFamily: "openai", ModelEnum: "gpt-5.4"},
		{Name: "p-composer", ConvID: "conv-pc", PublicID: "pub-pc", ModelFamily: "composer", ModelEnum: "composer-2"},
	} {
		tracker.UpsertPoolVerifier("pool-root", pv)
	}
	ls.mu.Lock()
	ls.treeTracker = tracker
	ls.aggregate.InstallChildLineage(&SwarmLineage{RootSwarmID: sw.id, VerifierPoolSwarmID: "pool-root"})
	poolPicked := h.mgr.attachLazyPoolVerifiersLocked(ls, "w1", ls.aggregate.Member("w1"), ClaimTaskRequest{WitnessStrategy: "cross_family", WitnessCount: 2})
	ls.mu.Unlock()

	if len(poolPicked) != 2 {
		t.Fatalf("expected 2 pool witnesses, got %v", poolPicked)
	}
	joined := strings.Join(poolPicked, ",")
	if strings.Contains(joined, "p-auto") {
		t.Fatalf("lineage attachLazyPoolVerifiersLocked must exclude auto verifier: %v", poolPicked)
	}
	if !strings.Contains(joined, "p-openai") || !strings.Contains(joined, "p-composer") {
		t.Fatalf("expected p-openai and p-composer in pool selection, got %v", poolPicked)
	}
}
