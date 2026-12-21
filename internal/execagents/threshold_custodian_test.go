package execagents

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nexum/v3/nex"
)

type tcustThresholdFixture struct {
	dist       *nex.ThresholdKeyDistribution
	authIDs    []nex.Identity
	authPubs   []nex.Public
	pkRaw      json.RawMessage
	shareBytes map[string][]byte
	err        error
}

var (
	tcustFixtureOnce sync.Once
	tcustFixtureData tcustThresholdFixture
)

func getSharedCustodianThresholdFixture3072(t *testing.T) *tcustThresholdFixture {
	t.Helper()
	tcustFixtureOnce.Do(func() {
		authIDs := make([]nex.Identity, 3)
		authPubs := make([]nex.Public, 3)
		for i := range authIDs {
			id, err := nex.NewIdentity()
			if err != nil {
				tcustFixtureData.err = fmt.Errorf("NewIdentity(%d): %w", i, err)
				return
			}
			pub, err := id.Public()
			if err != nil {
				tcustFixtureData.err = fmt.Errorf("Identity.Public(%d): %w", i, err)
				return
			}
			authIDs[i] = id
			authPubs[i] = pub
		}
		dist, err := nex.NewThresholdKeyDistribution(3072, 2, authPubs)
		if err != nil {
			tcustFixtureData.err = fmt.Errorf("NewThresholdKeyDistribution(3072,2): %w", err)
			return
		}
		pkRaw, err := json.Marshal(dist.PublicKey)
		if err != nil {
			tcustFixtureData.err = fmt.Errorf("marshal threshold public key: %w", err)
			return
		}
		shares := make(map[string][]byte, len(dist.Shares))
		for actor, sh := range dist.Shares {
			shares[actor] = append([]byte(nil), sh.ExportShareBytes()...)
			sh.Wipe()
		}
		tcustFixtureData = tcustThresholdFixture{
			dist:       dist,
			authIDs:    authIDs,
			authPubs:   authPubs,
			pkRaw:      pkRaw,
			shareBytes: shares,
		}
	})
	if tcustFixtureData.err != nil {
		t.Fatalf("shared 3072-bit threshold fixture failed: %v", tcustFixtureData.err)
	}
	return &tcustFixtureData
}

func tcustBoolPtr(v bool) *bool { return &v }
func tcustIntPtr(v int) *int    { return &v }

type tcustMockAccord struct {
	mu       sync.Mutex
	swarmDoc string
	snapshot nex.TwoPhaseThresholdSnapshot
	partials []nex.TwoPhaseThresholdPartialDecryption
	mcpCalls []string
	boardCnt atomic.Int64
	pk       func() *nex.ThresholdKeyDistribution
	auths    []nex.ThresholdAuthority
	localSeq atomic.Int64
}

func (m *tcustMockAccord) handler(t *testing.T, verifyPartial bool) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Name      string         `json:"name"`
			Tool      string         `json:"tool_name"`
			ToolAlias string         `json:"tool"`
			Args      map[string]any `json:"arguments"`
		}
		dec := json.NewDecoder(r.Body)
		dec.UseNumber()
		if err := dec.Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		toolName := firstNonEmpty(body.Name, body.Tool, body.ToolAlias)
		m.mu.Lock()
		m.mcpCalls = append(m.mcpCalls, toolName)
		m.mu.Unlock()

		if toolName == "nex_board_post" {
			m.boardCnt.Add(1)
			http.Error(w, "threshold-decrypt-custodian must never call nex_board_post", http.StatusForbidden)
			return
		}

		switch toolName {
		case "nex_accord_resolve":
			if prep, _ := body.Args["prepare_threshold_snapshot"].(bool); prep {
				m.mu.Lock()
				snap := m.snapshot
				m.mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(MCPCallResult{
					Content:           []MCPContentBlock{{Type: "text", Text: string(mustJSON(t, snap))}},
					StructuredContent: snap,
				})
				return
			}
			if contrib, _ := body.Args["contribute_partial"].(bool); contrib {
				idx := int(m.localSeq.Add(1))
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(MCPCallResult{
					Content: []MCPContentBlock{{Type: "text", Text: "contributed"}},
					StructuredContent: map[string]any{
						"contributed": true,
						"partial": map[string]any{
							"authority_index":  idx,
							"authority_actor":  fmt.Sprintf("custodian-%d", idx),
							"aggregate_digest": "agg-local-split-digest",
						},
					},
				})
				return
			}
			if rawP, hasP := body.Args["threshold_partial"]; hasP && rawP != nil {
				rawB, err := json.Marshal(rawP)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				var partial nex.TwoPhaseThresholdPartialDecryption
				if err := json.Unmarshal(rawB, &partial); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				if verifyPartial && m.pk != nil {
					if err := nex.VerifyTwoPhaseThresholdPartial(m.pk().PublicKey, m.auths, m.snapshot, partial); err != nil {
						http.Error(w, "server partial verify failed: "+err.Error(), http.StatusBadRequest)
						return
					}
				}
				m.mu.Lock()
				m.partials = append(m.partials, partial)
				m.mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(MCPCallResult{
					Content: []MCPContentBlock{{Type: "text", Text: "accepted"}},
					StructuredContent: map[string]any{
						"accepted":        true,
						"authority_index": partial.AuthorityIndex,
						"authority_actor": partial.AuthorityActor,
					},
				})
				return
			}
			http.Error(w, "unsupported nex_accord_resolve mode", http.StatusBadRequest)
		case "nex_wait":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(MCPCallResult{
				Content:           []MCPContentBlock{{Type: "text", Text: "parked"}},
				StructuredContent: map[string]any{"parked": true},
			})
		default:
			http.Error(w, "unexpected tool "+toolName, http.StatusBadRequest)
		}
	}
}

func TestThresholdCustodianEngine_MetadataIsolationAndIdleParking(t *testing.T) {
	eng := NewThresholdCustodianEngine()
	check(t, eng.Name() == "threshold-decrypt-custodian", "Name() = %q", eng.Name())
	caps := eng.Capabilities()
	for _, wantCap := range []string{
		"inspect_threshold_accords",
		"external_0600_share_custody",
		"chaum_pedersen_partial_decrypt",
		"local_split_contribute_partial",
		"zero_board_posts",
		"memory_wipe",
	} {
		check(t, slices.Contains(caps, wantCap), "missing capability %q in %v", wantCap, caps)
	}

	// Enforce TestWave2ExecAgents_ZeroInternalImports guarantees specifically on threshold_custodian.go.
	imports := mustParsedImports(t, "threshold_custodian.go")
	for _, imp := range imports {
		for _, forbidden := range []string{
			"os/exec",
			"github.com/WillBeebe/nectere/v2/internal/swarm",
			"github.com/WillBeebe/nectere/v2/internal/mcp",
			"github.com/WillBeebe/nectere/v2/internal/comlinkbridge",
			"github.com/WillBeebe/nectere/v2/internal/server",
			"github.com/WillBeebe/nectere/v2/internal/nexumledger",
			"github.com/WillBeebe/nexum/v3/internal/he",
		} {
			check(t, imp != forbidden, "threshold_custodian.go must not import %s", imp)
		}
	}

	// Guarantee zero nex_board_post references in threshold_custodian.go source.
	srcBytes, err := os.ReadFile("threshold_custodian.go")
	check(t, err == nil, "read threshold_custodian.go: %v", err)
	check(t, !bytes.Contains(srcBytes, []byte("nex_board_post")), "threshold_custodian.go must never reference nex_board_post")

	iss := mustIss(t)
	tok, _ := mustMintToken(t, iss, "swm-idle", "custodian", "operator", "custodian-pub")

	// Swarm with only a non-threshold majority Accord and an already-tallied threshold Accord -> parked_idle.
	mockSrv := &tcustMockAccord{
		swarmDoc: `{
			"swarm": {
				"swarm_id": "swm-idle",
				"accord_order": ["acc-majority", "acc-tallied"],
				"accords": {
					"acc-majority": {
						"gate_id": "acc-majority",
						"accord_id": "acc-majority",
						"consensus_mode": "majority",
						"threshold_enabled": false,
						"phase": "open"
					},
					"acc-tallied": {
						"gate_id": "acc-tallied",
						"accord_id": "acc-tallied",
						"consensus_mode": "threshold_paillier",
						"threshold_enabled": true,
						"phase": "tallied"
					}
				},
				"tasks": {}
			}
		}`,
	}
	srv := newAuthTestServer(t, iss.Verify, map[string]http.HandlerFunc{
		"/api/swarms/swm-idle": writeJSONHandler(mockSrv.swarmDoc),
		"/api/mcp/call":        mockSrv.handler(t, false),
	})

	auth := activeconv.ExecAuthEnvelope{SwarmID: "swm-idle", MemberName: "custodian", Role: "operator", PublicID: "custodian-pub", ExecToken: tok, SidecarURL: srv.URL}
	cli := must[*HTTPClient](t)(NewHTTPClient(auth))
	resp := mustTurn(t, eng, cli, auth, TurnRequest{
		SwarmID: "swm-idle",
		Payload: mustJSON(t, ThresholdCustodianPayload{SwarmID: "swm-idle"}),
	})
	check(t, resp.Action == "parked_idle", "Action = %q, want parked_idle", resp.Action)
	check(t, resp.MCPCalls == 1, "MCPCalls = %d, want 1 (nex_wait only)", resp.MCPCalls)
	check(t, mockSrv.boardCnt.Load() == 0, "board posts = %d, want 0", mockSrv.boardCnt.Load())
	check(t, slices.Equal(mockSrv.mcpCalls, []string{"nex_wait"}), "mcpCalls = %v, want [nex_wait]", mockSrv.mcpCalls)

	// Verify NDJSON Runner compatibility (zero extra stdin/stdout chatter, single line response).
	mockSrv.mu.Lock()
	mockSrv.mcpCalls = nil
	mockSrv.mu.Unlock()
	frames := strings.Join([]string{
		string(mustJSON(t, map[string]any{"id": "1", "type": "init", "exec_auth": auth})),
		string(mustJSON(t, map[string]any{"id": "req-cust-idle", "type": "turn", "swarm_id": "swm-idle", "payload": ThresholdCustodianPayload{SwarmID: "swm-idle", Park: tcustBoolPtr(true)}})),
		`{"id":"3","type":"shutdown"}`,
	}, "\n") + "\n"
	var outBuf bytes.Buffer
	runner := NewRunner(eng).WithClientFactory(func(activeconv.ExecAuthEnvelope) (SidecarClient, error) { return cli, nil })
	check(t, runner.Serve(t.Context(), strings.NewReader(frames), &outBuf) == nil, "Runner.Serve failed")
	ndLines := strings.Split(strings.TrimSpace(outBuf.String()), "\n")
	check(t, len(ndLines) == 3, "NDJSON lines = %d, want 3 (%q)", len(ndLines), outBuf.String())
	var wireResp OutgoingMessage
	check(t, json.Unmarshal([]byte(ndLines[1]), &wireResp) == nil, "decode NDJSON response: %q", ndLines[1])
	check(t, wireResp.OK && wireResp.ZeroLLMTokens && wireResp.Action == "parked_idle" && wireResp.ID == "req-cust-idle", "wireResp = %+v", wireResp)
}

func TestThresholdCustodianEngine_External0600CustodyFull3072BitTally(t *testing.T) {
	fx := getSharedCustodianThresholdFixture3072(t)

	// Build a genuine 3072-bit TwoPhaseSealedAccord -> Freeze -> Encrypted Ballots.
	ids, pubs := mustNewNexActors(t, 3)
	coordID, coordPub := ids[0], pubs[0]
	voterIDs, voterPubs := ids[1:], pubs[1:]

	participants := append([]nex.Public{coordPub}, voterPubs...)
	participants = append(participants, fx.authPubs...)

	spec := nex.TwoPhaseSealedAccordSpec{
		AccordID:             "acc-canary-prod",
		Purpose:              "canary promotion gate",
		Scope:                "release/prod",
		Participants:         participants,
		AuthorizedProposers:  []string{coordPub.ID()},
		FreezeAuthority:      coordPub.ID(),
		TallyAuthority:       coordPub.ID(),
		PaillierPublicKey:    append([]byte(nil), fx.dist.PublicKey.N...),
		ThresholdPublicKey:   fx.dist.PublicKey,
		ThresholdAuthorities: append([]nex.ThresholdAuthority(nil), fx.dist.Authorities...),
		Voters: []nex.TwoPhaseVoter{
			{Actor: voterPubs[0].ID(), Weight: 1},
			{Actor: voterPubs[1].ID(), Weight: 1},
		},
		MinProposals:     2,
		MaxOptions:       4,
		BallotMode:       nex.BallotSingleChoice,
		MinApprovalCount: 1,
	}
	accord, err := nex.NewTwoPhaseSealedAccord(spec)
	check(t, err == nil, "NewTwoPhaseSealedAccord: %v", err)

	baseTS := int64(1700000000_000)
	_, err = accord.ProposeOption(coordID, nex.AccordOption{
		ID:      "opt-canary",
		Title:   "Promote Canary",
		Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "continue", ActionHash: strings.Repeat("a", 64)},
	}, baseTS+1)
	check(t, err == nil, "ProposeOption(opt-canary): %v", err)
	_, err = accord.ProposeOption(coordID, nex.AccordOption{
		ID:      "opt-rollback",
		Title:   "Rollback Release",
		Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "hold", ActionHash: strings.Repeat("b", 64)},
	}, baseTS+1)
	check(t, err == nil, "ProposeOption(opt-rollback): %v", err)

	freeze, err := accord.FreezeProposals(coordID, baseTS+2)
	check(t, err == nil, "FreezeProposals: %v", err)

	for i, vid := range voterIDs {
		bal, err := nex.EncryptTwoPhaseSealedBallot(spec, freeze, vid, map[string]nex.BallotPosition{
			"opt-canary":   nex.BallotApprove,
			"opt-rollback": nex.BallotDissent,
		}, strings.Repeat("d", 64), baseTS+3)
		check(t, err == nil, "EncryptTwoPhaseSealedBallot(%d): %v", i, err)
		check(t, accord.CastSealedBallot(bal) == nil, "CastSealedBallot(%d)", i)
	}

	snap, err := nex.PrepareTwoPhaseThresholdSnapshot(accord, fx.dist.PublicKey)
	check(t, err == nil, "PrepareTwoPhaseThresholdSnapshot: %v", err)

	swarmDoc := map[string]any{
		"swarm": map[string]any{
			"swarm_id":     "swm-thresh-real",
			"accord_order": []string{"gate-prod"},
			"accords": map[string]any{
				"gate-prod": map[string]any{
					"gate_id":                  "gate-prod",
					"accord_id":                "acc-canary-prod",
					"privacy":                  "threshold_paillier",
					"consensus_mode":           "threshold_paillier",
					"threshold_enabled":        true,
					"threshold_t":              2,
					"threshold_n":              3,
					"threshold_bits":           3072,
					"phase":                    "open",
					"freeze_phase":             "sealed_voting",
					"freeze_commitment_digest": freeze.CommitmentDigest,
					"quorum":                   2,
					"voters":                   []string{voterPubs[0].ID(), voterPubs[1].ID()},
					"ballots": []map[string]any{
						{"voter": voterPubs[0].ID(), "sealed": true, "finalized": true},
						{"voter": voterPubs[1].ID(), "sealed": true, "finalized": true},
					},
					"evidence_tasks":        []string{"ev-build"},
					"attested_evidence":     []map[string]any{{"evidence_id": "ev-build"}},
					"threshold_public_key":  fx.pkRaw,
					"threshold_authorities": fx.dist.Authorities,
				},
			},
			"tasks": map[string]any{
				"ev-build": map[string]any{"name": "ev-build", "status": "accepted"},
			},
		},
	}

	iss := mustIss(t)
	tok1, _ := mustMintToken(t, iss, "swm-thresh-real", fx.authPubs[0].ID(), "operator", fx.authPubs[0].ID())
	tok2, _ := mustMintToken(t, iss, "swm-thresh-real", fx.authPubs[2].ID(), "operator", fx.authPubs[2].ID())

	mockSrv := &tcustMockAccord{
		swarmDoc: string(mustJSON(t, swarmDoc)),
		snapshot: snap,
		pk:       func() *nex.ThresholdKeyDistribution { return fx.dist },
		auths:    fx.dist.Authorities,
	}
	srv := newAuthTestServer(t, iss.Verify, map[string]http.HandlerFunc{
		"/api/swarms/swm-thresh-real": writeJSONHandler(mockSrv.swarmDoc),
		"/api/mcp/call":               mockSrv.handler(t, true),
	})

	// Write strict 0600 share files for authorities index 1 (authIDs[0]) and index 3 (authIDs[2]).
	dir := t.TempDir()
	sharePath1 := filepath.Join(dir, "custodian1.share.json")
	sharePath3 := filepath.Join(dir, "custodian3.share.json")
	for _, specShare := range []struct {
		path string
		idx  int
		id   nex.Identity
		pub  nex.Public
	}{
		{path: sharePath1, idx: 1, id: fx.authIDs[0], pub: fx.authPubs[0]},
		{path: sharePath3, idx: 3, id: fx.authIDs[2], pub: fx.authPubs[2]},
	} {
		idCopy := nex.Identity{
			Signing:    append([]byte(nil), specShare.id.Signing...),
			Encryption: append([]byte(nil), specShare.id.Encryption...),
		}
		err := WriteExternalThresholdShareFile(specShare.path, ExternalThresholdShareFile{
			Version:              1,
			SwarmID:              "swm-thresh-real",
			GateID:               "gate-prod",
			AccordID:             "acc-canary-prod",
			AuthorityIndex:       specShare.idx,
			AuthorityActor:       specShare.pub.ID(),
			ShareBytes:           base64.StdEncoding.EncodeToString(fx.shareBytes[specShare.pub.ID()]),
			Identity:             &idCopy,
			ThresholdPublicKey:   fx.pkRaw,
			ThresholdAuthorities: fx.dist.Authorities,
		})
		check(t, err == nil, "WriteExternalThresholdShareFile(%d): %v", specShare.idx, err)
		info, stErr := os.Stat(specShare.path)
		check(t, stErr == nil && info.Mode().Perm() == 0o600, "share file perm = %v", info.Mode().Perm())
	}

	// White-box check that Wipe() explicitly zeroes every secret buffer in memory.
	handle, err := loadExternal0600ShareFile(sharePath1, thresholdAccordJSON{GateID: "gate-prod", AccordID: "acc-canary-prod"}, fx.pkRaw, fx.dist.Authorities)
	check(t, err == nil, "loadExternal0600ShareFile: %v", err)
	rawShareRef := handle.shareBytes
	rawFileRef := handle.rawFileBytes
	rawSignRef := handle.identity.Signing
	rawEncRef := handle.identity.Encryption
	check(t, handle.shareInt != nil && handle.shareInt.Sign() > 0, "expected positive shareInt before Wipe")
	handle.Wipe()
	check(t, handle.wiped && handle.shareInt == nil, "handle not wiped")
	for _, buf := range [][]byte{rawShareRef, rawFileRef, rawSignRef, rawEncRef} {
		for _, b := range buf {
			check(t, b == 0, "secret buffer byte not zeroed after Wipe(): %x", b)
		}
	}

	eng := NewThresholdCustodianEngine()
	for _, step := range []struct {
		tok       string
		member    string
		sharePath string
		idx       int
		createdAt int64
	}{
		{tok: tok1, member: fx.authPubs[0].ID(), sharePath: sharePath1, idx: 1, createdAt: baseTS + 10},
		{tok: tok2, member: fx.authPubs[2].ID(), sharePath: sharePath3, idx: 3, createdAt: baseTS + 20},
	} {
		auth := activeconv.ExecAuthEnvelope{SwarmID: "swm-thresh-real", MemberName: step.member, Role: "operator", PublicID: step.member, ExecToken: step.tok, SidecarURL: srv.URL}
		cli := must[*HTTPClient](t)(NewHTTPClient(auth))
		resp := mustTurn(t, eng, cli, auth, TurnRequest{
			SwarmID: "swm-thresh-real",
			Payload: mustJSON(t, ThresholdCustodianPayload{
				SwarmID:   "swm-thresh-real",
				GateID:    "gate-prod",
				Mode:      "external",
				ShareFile: step.sharePath,
				CreatedAt: step.createdAt,
			}),
		})
		check(t, resp.Action == "partial_submitted", "idx=%d Action = %q (%s)", step.idx, resp.Action, resp.Summary)
		var res ThresholdCustodianResult
		check(t, json.Unmarshal(mustJSON(t, resp.Data), &res) == nil, "decode result")
		check(t, res.ProcessedCount == 1 && res.SkippedCount == 0, "counts = %+v", res)
		check(t, res.BoardPostsCount == 0 && res.Parked, "board=%d parked=%v", res.BoardPostsCount, res.Parked)
		check(t, len(res.Accords) == 1, "accords=%d", len(res.Accords))
		gr := res.Accords[0]
		check(t, gr.Ready && gr.Contributed && gr.ShareWiped, "gate result = %+v", gr)
		check(t, gr.AuthorityIndex == step.idx && gr.AuthorityActor == step.member, "authority = (%d,%s)", gr.AuthorityIndex, gr.AuthorityActor)
		check(t, gr.ModulusBits == 3072 && gr.ModulusBytes == 384, "modulus = %d bits / %d bytes", gr.ModulusBits, gr.ModulusBytes)
		check(t, gr.FreezeCommitmentDigest == freeze.CommitmentDigest && gr.AggregateDigest == snap.AggregateDigest, "digests mismatch")
	}

	check(t, mockSrv.boardCnt.Load() == 0, "expected ZERO nex_board_post calls, got %d", mockSrv.boardCnt.Load())
	check(t, len(mockSrv.partials) == 2, "partials = %d, want 2", len(mockSrv.partials))

	// Combine both custodian Chaum-Pedersen partials into a full offline-verifiable 3072-bit tally!
	bundle, err := nex.FinalizeTwoPhaseThresholdTally(accord, fx.dist.PublicKey, fx.dist.Authorities, mockSrv.partials, baseTS+20)
	check(t, err == nil, "FinalizeTwoPhaseThresholdTally: %v", err)
	check(t, nex.VerifyTwoPhaseThresholdAccord(bundle) == nil, "VerifyTwoPhaseThresholdAccord failed")
	check(t, bundle.ThresholdTally != nil && bundle.ThresholdTally.WinningOptionID == "opt-canary", "winner = %+v", bundle.ThresholdTally)
	for _, ot := range bundle.ThresholdTally.OptionTallies {
		if ot.OptionID == "opt-canary" {
			check(t, ot.ApproveCount == 2 && ot.DissentCount == 0, "opt-canary tally = %+v", ot)
		}
	}
}

func TestThresholdCustodianEngine_LocalSplitMode(t *testing.T) {
	eng := NewThresholdCustodianEngine()
	iss := mustIss(t)
	tok, _ := mustMintToken(t, iss, "swm-local", "custodian", "operator", "custodian-pub")

	bundle3072 := sharedExecAgentsThresholdBundle3072(t)
	pkRaw := mustJSON(t, bundle3072.ThresholdTally.ThresholdPublicKey)

	swarmDoc := mustJSON(t, map[string]any{
		"swarm": map[string]any{
			"swarm_id":     "swm-local",
			"accord_order": []string{"gate-split"},
			"accords": map[string]any{
				"gate-split": map[string]any{
					"gate_id":                  "gate-split",
					"accord_id":                "acc-split",
					"consensus_mode":           "threshold_paillier_local_split",
					"threshold_enabled":        true,
					"threshold_t":              2,
					"threshold_n":              3,
					"threshold_bits":           3072,
					"phase":                    "open",
					"freeze_phase":             "sealed_voting",
					"freeze_commitment_digest": "freeze-digest-split",
					"quorum":                   2,
					"ballots": []map[string]any{
						{"voter": "v1", "sealed": true, "finalized": true},
						{"voter": "v2", "sealed": true, "finalized": true},
					},
					"threshold_public_key":  pkRaw,
					"threshold_authorities": bundle3072.ThresholdTally.Authorities,
				},
			},
			"tasks": map[string]any{},
		},
	})

	mockSrv := &tcustMockAccord{swarmDoc: string(swarmDoc)}
	srv := newAuthTestServer(t, iss.Verify, map[string]http.HandlerFunc{
		"/api/swarms/swm-local": writeJSONHandler(mockSrv.swarmDoc),
		"/api/mcp/call":         mockSrv.handler(t, false),
	})
	auth := activeconv.ExecAuthEnvelope{SwarmID: "swm-local", MemberName: "custodian", Role: "operator", PublicID: "custodian-pub", ExecToken: tok, SidecarURL: srv.URL}
	cli := must[*HTTPClient](t)(NewHTTPClient(auth))

	for _, payload := range []ThresholdCustodianPayload{
		{SwarmID: "swm-local", GateID: "gate-split"}, // auto-detected from threshold_paillier_local_split
		{SwarmID: "swm-local", GateID: "gate-split", ContributePartial: tcustBoolPtr(true)},
	} {
		mockSrv.mu.Lock()
		mockSrv.mcpCalls = nil
		mockSrv.mu.Unlock()

		resp := mustTurn(t, eng, cli, auth, TurnRequest{
			SwarmID: "swm-local",
			Payload: mustJSON(t, payload),
		})
		check(t, resp.Action == "partial_submitted", "local split Action = %q (%s)", resp.Action, resp.Summary)
		var res ThresholdCustodianResult
		check(t, json.Unmarshal(mustJSON(t, resp.Data), &res) == nil, "decode local split result")
		check(t, res.ProcessedCount == 1 && res.Parked && res.BoardPostsCount == 0, "res = %+v", res)
		check(t, len(res.Accords) == 1 && res.Accords[0].Mode == "local_split" && res.Accords[0].Contributed, "accord = %+v", res.Accords)
		check(t, slices.Equal(mockSrv.mcpCalls, []string{"nex_accord_resolve", "nex_wait"}), "mcpCalls = %v", mockSrv.mcpCalls)
	}
	check(t, mockSrv.boardCnt.Load() == 0, "zero board posts required")
}

func TestThresholdCustodianEngine_ReadinessGatesAndFailClosed(t *testing.T) {
	fx := getSharedCustodianThresholdFixture3072(t)
	iss := mustIss(t)
	tok, _ := mustMintToken(t, iss, "swm-gates", fx.authPubs[0].ID(), "operator", fx.authPubs[0].ID())
	eng := NewThresholdCustodianEngine()

	// Valid 0600 share file for gate/modulus checks.
	dir := t.TempDir()
	validSharePath := filepath.Join(dir, "valid.share.json")
	idCopy := nex.Identity{
		Signing:    append([]byte(nil), fx.authIDs[0].Signing...),
		Encryption: append([]byte(nil), fx.authIDs[0].Encryption...),
	}
	check(t, WriteExternalThresholdShareFile(validSharePath, ExternalThresholdShareFile{
		Version:              1,
		SwarmID:              "swm-gates",
		GateID:               "gate-1",
		AccordID:             "acc-1",
		AuthorityIndex:       1,
		AuthorityActor:       fx.authPubs[0].ID(),
		ShareBytes:           base64.StdEncoding.EncodeToString(fx.shareBytes[fx.authPubs[0].ID()]),
		Identity:             &idCopy,
		ThresholdPublicKey:   fx.pkRaw,
		ThresholdAuthorities: fx.dist.Authorities,
	}) == nil, "WriteExternalThresholdShareFile valid")

	// Synthetic 2048-bit (256-byte N) canonical public key to verify <3072-bit rejection,
	// plus an unknown-field key payload to verify strict JSON rejection.
	weakN := make([]byte, 256)
	weakN[0] = 0x80
	weakN[255] = 0x01
	weakPKJSON := mustJSON(t, map[string]any{
		"n":                 weakN,
		"v":                 weakN,
		"threshold":         2,
		"total":             3,
		"verification_keys": [][]byte{weakN, weakN, weakN},
		"commitments":       [][]byte{weakN, weakN},
	})
	unknownFieldPKJSON := mustJSON(t, map[string]any{
		"bits":      2048,
		"threshold": 2,
		"total":     3,
		"n":         weakN,
		"v":         weakN,
	})

	baseAccord := func() map[string]any {
		return map[string]any{
			"gate_id":                  "gate-1",
			"accord_id":                "acc-1",
			"consensus_mode":           "threshold_paillier",
			"threshold_enabled":        true,
			"threshold_t":              2,
			"threshold_n":              3,
			"threshold_bits":           3072,
			"phase":                    "open",
			"freeze_phase":             "sealed_voting",
			"freeze_commitment_digest": "freeze-digest-ok",
			"quorum":                   2,
			"ballots": []map[string]any{
				{"voter": "v1", "sealed": true, "finalized": true},
				{"voter": "v2", "sealed": true, "finalized": true},
			},
			"threshold_public_key":  fx.pkRaw,
			"threshold_authorities": fx.dist.Authorities,
		}
	}

	type gateCase struct {
		name       string
		mutateAcc  func(map[string]any)
		tasks      map[string]any
		payloadMut func(*ThresholdCustodianPayload)
		wantSubstr string
		wantAction string
	}

	cases := []gateCase{
		{
			name: "missing_freeze_commitment_digest",
			mutateAcc: func(m map[string]any) {
				m["freeze_commitment_digest"] = ""
				m["freeze_phase"] = "open_proposals"
			},
			wantSubstr: "freeze_commitment_digest is missing",
			wantAction: "fail_closed",
		},
		{
			name: "missing_freeze_with_allow_wait_parks_cleanly",
			mutateAcc: func(m map[string]any) {
				m["freeze_commitment_digest"] = ""
				m["freeze_phase"] = "open_proposals"
			},
			payloadMut: func(p *ThresholdCustodianPayload) {
				p.AllowWait = true
			},
			wantAction: "waiting_gates",
		},
		{
			name: "proposal_policy_not_closed",
			mutateAcc: func(m map[string]any) {
				m["allow_proposals"] = true
				m["proposal_policy"] = map[string]any{"closed": false, "freeze_phase": "sealed_voting", "freeze_commitment_digest": "freeze-digest-ok"}
			},
			wantSubstr: "proposal_policy is not closed",
			wantAction: "fail_closed",
		},
		{
			name: "quorum_not_met_with_unfinalized_ballot",
			mutateAcc: func(m map[string]any) {
				m["ballots"] = []map[string]any{
					{"voter": "v1", "sealed": true, "finalized": true},
					{"voter": "v2", "sealed": true, "finalized": false},
				}
			},
			wantSubstr: "ballot quorum not met (1/2)",
			wantAction: "fail_closed",
		},
		{
			name: "pending_deferred_evidence_task_in_progress",
			mutateAcc: func(m map[string]any) {
				m["evidence_tasks"] = []string{"ev1"}
			},
			tasks:      map[string]any{"ev1": map[string]any{"name": "ev1", "status": "in_progress"}},
			wantSubstr: "pending deferred evidence",
			wantAction: "fail_closed",
		},
		{
			name: "pending_deferred_evidence_explicit_empty_attested_even_if_task_accepted",
			mutateAcc: func(m map[string]any) {
				m["evidence_tasks"] = []string{"ev1"}
				m["attested_evidence"] = []any{}
			},
			tasks:      map[string]any{"ev1": map[string]any{"name": "ev1", "status": "accepted"}},
			wantSubstr: "not attested",
			wantAction: "fail_closed",
		},
		{
			name: "pending_deferred_evidence_guard_status",
			mutateAcc: func(m map[string]any) {
				m["guard_statuses"] = []nex.OptionGuardStatus{{
					OptionID: "opt1",
					Passed:   false,
					FailedPredicates: []nex.PredicateFailure{{
						Op:         nex.GuardAttested,
						EvidenceID: "ev1",
						Reason:     "evidence not attested",
					}},
				}}
			},
			wantSubstr: "pending deferred evidence",
			wantAction: "fail_closed",
		},
		{
			name: "pending_deferred_evidence_counter_nonzero",
			mutateAcc: func(m map[string]any) {
				m["pending_deferred_evidence"] = tcustIntPtr(1)
			},
			wantSubstr: "pending deferred evidence count=1",
			wantAction: "fail_closed",
		},
		{
			name:       "weak_payload_threshold_bits_2048",
			mutateAcc:  func(map[string]any) {},
			payloadMut: func(p *ThresholdCustodianPayload) { p.ThresholdBits = 2048 },
			wantSubstr: "3072-bit minimum",
			wantAction: "fail_closed",
		},
		{
			name: "weak_accord_threshold_bits_2048",
			mutateAcc: func(m map[string]any) {
				m["threshold_bits"] = 2048
			},
			wantSubstr: "3072-bit minimum",
			wantAction: "fail_closed",
		},
		{
			name: "weak_2048bit_modulus_256_bytes",
			mutateAcc: func(m map[string]any) {
				m["threshold_public_key"] = weakPKJSON
			},
			wantSubstr: "weak threshold modulus: 2048 bits (256 bytes)",
			wantAction: "fail_closed",
		},
		{
			name: "unknown_field_in_threshold_public_key",
			mutateAcc: func(m map[string]any) {
				m["threshold_public_key"] = unknownFieldPKJSON
			},
			wantSubstr: "decode threshold_public_key",
			wantAction: "fail_closed",
		},
		{
			name:       "missing_external_share_file",
			mutateAcc:  func(map[string]any) {},
			payloadMut: func(p *ThresholdCustodianPayload) { p.ShareFile = "" },
			wantSubstr: "requires 0600 share_file",
			wantAction: "fail_closed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			acc := baseAccord()
			tc.mutateAcc(acc)
			tasks := tc.tasks
			if tasks == nil {
				tasks = map[string]any{}
			}
			doc := mustJSON(t, map[string]any{
				"swarm": map[string]any{
					"swarm_id":     "swm-gates",
					"accord_order": []string{"gate-1"},
					"accords":      map[string]any{"gate-1": acc},
					"tasks":        tasks,
				},
			})
			mockSrv := &tcustMockAccord{swarmDoc: string(doc)}
			srv := newAuthTestServer(t, iss.Verify, map[string]http.HandlerFunc{
				"/api/swarms/swm-gates": writeJSONHandler(string(doc)),
				"/api/mcp/call":         mockSrv.handler(t, false),
			})
			payload := ThresholdCustodianPayload{
				SwarmID:   "swm-gates",
				GateID:    "gate-1",
				Mode:      "external",
				ShareFile: validSharePath,
			}
			if tc.payloadMut != nil {
				tc.payloadMut(&payload)
			}
			auth := activeconv.ExecAuthEnvelope{SwarmID: "swm-gates", MemberName: fx.authPubs[0].ID(), Role: "operator", PublicID: fx.authPubs[0].ID(), ExecToken: tok, SidecarURL: srv.URL}
			cli := must[*HTTPClient](t)(NewHTTPClient(auth))
			resp, err := eng.HandleTurn(t.Context(), cli, auth, TurnRequest{
				SwarmID: "swm-gates",
				Payload: mustJSON(t, payload),
			})
			check(t, mockSrv.boardCnt.Load() == 0, "board posts must always be 0")
			if tc.wantAction == "waiting_gates" {
				check(t, err == nil, "waiting_gates err = %v", err)
				check(t, resp.Action == "waiting_gates", "Action = %q", resp.Action)
				check(t, slices.Equal(mockSrv.mcpCalls, []string{"nex_wait"}), "mcpCalls = %v", mockSrv.mcpCalls)
				return
			}
			check(t, err != nil && resp.Action == "fail_closed", "expected fail_closed, got action=%q err=%v", resp.Action, err)
			if tc.wantSubstr != "" {
				combined := resp.Summary + " " + err.Error()
				check(t, strings.Contains(combined, tc.wantSubstr), "got %q want substr %q", combined, tc.wantSubstr)
			}
		})
	}

	// File-level 0600 custody, symlink, Feldman tamper, and actor mismatch negative tests.
	t.Run("share_file_security_and_feldman_checks", func(t *testing.T) {
		acc := thresholdAccordJSON{GateID: "gate-1", AccordID: "acc-1", ThresholdT: 2, ThresholdN: 3}

		// 1) Insecure 0644 permissions.
		badPermPath := filepath.Join(dir, "badperm.share.json")
		rawValid, rErr := os.ReadFile(validSharePath)
		check(t, rErr == nil, "read valid share: %v", rErr)
		check(t, os.WriteFile(badPermPath, rawValid, 0o644) == nil, "write 0644 file")
		_, lErr := loadExternal0600ShareFile(badPermPath, acc, fx.pkRaw, fx.dist.Authorities)
		check(t, lErr != nil && strings.Contains(lErr.Error(), "insecure permissions 0644"), "badPerm err = %v", lErr)

		// 2) Symlink share file.
		symPath := filepath.Join(dir, "sym.share.json")
		check(t, os.Symlink(validSharePath, symPath) == nil, "symlink")
		_, lErr = loadExternal0600ShareFile(symPath, acc, fx.pkRaw, fx.dist.Authorities)
		check(t, lErr != nil && strings.Contains(lErr.Error(), "refusing symlink"), "symlink err = %v", lErr)

		// 3) Tampered share bytes (Feldman v_i != v^(Delta * s_i) mod N^2).
		badShareBytes := append([]byte(nil), fx.shareBytes[fx.authPubs[0].ID()]...)
		badShareBytes[len(badShareBytes)-1] ^= 0x01
		badFeldmanPath := filepath.Join(dir, "badfeldman.share.json")
		idCopy2 := nex.Identity{
			Signing:    append([]byte(nil), fx.authIDs[0].Signing...),
			Encryption: append([]byte(nil), fx.authIDs[0].Encryption...),
		}
		check(t, WriteExternalThresholdShareFile(badFeldmanPath, ExternalThresholdShareFile{
			Version:              1,
			SwarmID:              "swm-gates",
			GateID:               "gate-1",
			AccordID:             "acc-1",
			AuthorityIndex:       1,
			AuthorityActor:       fx.authPubs[0].ID(),
			ShareBytes:           base64.StdEncoding.EncodeToString(badShareBytes),
			Identity:             &idCopy2,
			ThresholdPublicKey:   fx.pkRaw,
			ThresholdAuthorities: fx.dist.Authorities,
		}) == nil, "write tampered feldman share")
		_, lErr = loadExternal0600ShareFile(badFeldmanPath, acc, fx.pkRaw, fx.dist.Authorities)
		check(t, lErr != nil && strings.Contains(lErr.Error(), "Feldman verification key check"), "feldman err = %v", lErr)

		// 4) Wrong authority actor for index 1.
		wrongActorPath := filepath.Join(dir, "wrongactor.share.json")
		idCopy3 := nex.Identity{
			Signing:    append([]byte(nil), fx.authIDs[1].Signing...),
			Encryption: append([]byte(nil), fx.authIDs[1].Encryption...),
		}
		check(t, WriteExternalThresholdShareFile(wrongActorPath, ExternalThresholdShareFile{
			Version:              1,
			SwarmID:              "swm-gates",
			GateID:               "gate-1",
			AccordID:             "acc-1",
			AuthorityIndex:       1,
			AuthorityActor:       fx.authPubs[1].ID(),
			ShareBytes:           base64.StdEncoding.EncodeToString(fx.shareBytes[fx.authPubs[0].ID()]),
			Identity:             &idCopy3,
			ThresholdPublicKey:   fx.pkRaw,
			ThresholdAuthorities: fx.dist.Authorities,
		}) == nil, "write wrong actor share")
		_, lErr = loadExternal0600ShareFile(wrongActorPath, acc, fx.pkRaw, fx.dist.Authorities)
		check(t, lErr != nil && strings.Contains(lErr.Error(), "does not match pinned threshold roster"), "wrongActor err = %v", lErr)
	})
}

func TestThresholdCustodianEngine_ConcurrentRace(t *testing.T) {
	fx := getSharedCustodianThresholdFixture3072(t)

	// Build a minimal real snapshot for concurrent external & local_split turns.
	ids, pubs := mustNewNexActors(t, 2)
	coordID, coordPub := ids[0], pubs[0]
	voterID, voterPub := ids[1], pubs[1]
	participants := append([]nex.Public{coordPub, voterPub}, fx.authPubs...)
	spec := nex.TwoPhaseSealedAccordSpec{
		AccordID:             "acc-race",
		Purpose:              "concurrent race verification",
		Scope:                "release/race",
		Participants:         participants,
		AuthorizedProposers:  []string{coordPub.ID()},
		FreezeAuthority:      coordPub.ID(),
		TallyAuthority:       coordPub.ID(),
		PaillierPublicKey:    append([]byte(nil), fx.dist.PublicKey.N...),
		ThresholdPublicKey:   fx.dist.PublicKey,
		ThresholdAuthorities: fx.dist.Authorities,
		Voters:               []nex.TwoPhaseVoter{{Actor: voterPub.ID(), Weight: 1}},
		MinProposals:         1,
		MaxOptions:           2,
		BallotMode:           nex.BallotSingleChoice,
		MinApprovalCount:     1,
	}
	accord, err := nex.NewTwoPhaseSealedAccord(spec)
	check(t, err == nil, "NewTwoPhaseSealedAccord: %v", err)
	baseTS := int64(1700000001_000)
	_, err = accord.ProposeOption(coordID, nex.AccordOption{
		ID:      "opt-go",
		Title:   "Go",
		Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "continue", ActionHash: strings.Repeat("c", 64)},
	}, baseTS+1)
	check(t, err == nil, "ProposeOption: %v", err)
	freeze, err := accord.FreezeProposals(coordID, baseTS+2)
	check(t, err == nil, "FreezeProposals: %v", err)
	bal, err := nex.EncryptTwoPhaseSealedBallot(spec, freeze, voterID, map[string]nex.BallotPosition{"opt-go": nex.BallotApprove}, strings.Repeat("e", 64), baseTS+3)
	check(t, err == nil, "EncryptTwoPhaseSealedBallot: %v", err)
	check(t, accord.CastSealedBallot(bal) == nil, "CastSealedBallot")
	snap, err := nex.PrepareTwoPhaseThresholdSnapshot(accord, fx.dist.PublicKey)
	check(t, err == nil, "PrepareTwoPhaseThresholdSnapshot: %v", err)

	dir := t.TempDir()
	sharePath := filepath.Join(dir, "race-auth1.share.json")
	idCopy := nex.Identity{
		Signing:    append([]byte(nil), fx.authIDs[0].Signing...),
		Encryption: append([]byte(nil), fx.authIDs[0].Encryption...),
	}
	check(t, WriteExternalThresholdShareFile(sharePath, ExternalThresholdShareFile{
		Version:              1,
		SwarmID:              "swm-race",
		GateID:               "gate-race",
		AccordID:             "acc-race",
		AuthorityIndex:       1,
		AuthorityActor:       fx.authPubs[0].ID(),
		ShareBytes:           base64.StdEncoding.EncodeToString(fx.shareBytes[fx.authPubs[0].ID()]),
		Identity:             &idCopy,
		ThresholdPublicKey:   fx.pkRaw,
		ThresholdAuthorities: fx.dist.Authorities,
	}) == nil, "WriteExternalThresholdShareFile race")

	doc := string(mustJSON(t, map[string]any{
		"swarm": map[string]any{
			"swarm_id":     "swm-race",
			"accord_order": []string{"gate-race"},
			"accords": map[string]any{
				"gate-race": map[string]any{
					"gate_id":                  "gate-race",
					"accord_id":                "acc-race",
					"consensus_mode":           "threshold_paillier",
					"threshold_enabled":        true,
					"threshold_t":              2,
					"threshold_n":              3,
					"threshold_bits":           3072,
					"phase":                    "open",
					"freeze_phase":             "sealed_voting",
					"freeze_commitment_digest": freeze.CommitmentDigest,
					"quorum":                   1,
					"ballots":                  []map[string]any{{"voter": voterPub.ID(), "sealed": true, "finalized": true}},
					"threshold_public_key":     fx.pkRaw,
					"threshold_authorities":    fx.dist.Authorities,
				},
			},
			"tasks": map[string]any{},
		},
	}))

	iss := mustIss(t)
	tok, _ := mustMintToken(t, iss, "swm-race", fx.authPubs[0].ID(), "operator", fx.authPubs[0].ID())
	mockSrv := &tcustMockAccord{
		swarmDoc: doc,
		snapshot: snap,
		pk:       func() *nex.ThresholdKeyDistribution { return fx.dist },
		auths:    fx.dist.Authorities,
	}
	srv := newAuthTestServer(t, iss.Verify, map[string]http.HandlerFunc{
		"/api/swarms/swm-race": writeJSONHandler(doc),
		"/api/mcp/call":        mockSrv.handler(t, true),
	})
	auth := activeconv.ExecAuthEnvelope{SwarmID: "swm-race", MemberName: fx.authPubs[0].ID(), Role: "operator", PublicID: fx.authPubs[0].ID(), ExecToken: tok, SidecarURL: srv.URL}
	cli := must[*HTTPClient](t)(NewHTTPClient(auth))
	eng := NewThresholdCustodianEngine()

	const workers = 6
	var wg sync.WaitGroup
	errs := make([]error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			payload := ThresholdCustodianPayload{
				SwarmID:   "swm-race",
				GateID:    "gate-race",
				Mode:      "local_split",
				CreatedAt: baseTS + int64(10+idx),
			}
			if idx%2 == 0 {
				payload.Mode = "external"
				payload.ShareFile = sharePath
			}
			resp, rErr := eng.HandleTurn(t.Context(), cli, auth, TurnRequest{
				ID:      fmt.Sprintf("race-%d", idx),
				SwarmID: "swm-race",
				Payload: mustJSON(t, payload),
			})
			if rErr != nil {
				errs[idx] = rErr
				return
			}
			if resp.Action != "partial_submitted" {
				errs[idx] = fmt.Errorf("unexpected action %q", resp.Action)
			}
		}(i)
	}
	wg.Wait()
	for i, rErr := range errs {
		check(t, rErr == nil, "worker %d error: %v", i, rErr)
	}
	check(t, mockSrv.boardCnt.Load() == 0, "expected 0 board posts under race")
	check(t, len(mockSrv.partials) == 3, "expected 3 external verified partials, got %d", len(mockSrv.partials))
}
