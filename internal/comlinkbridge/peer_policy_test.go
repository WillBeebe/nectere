package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func boolPtr(v bool) *bool { return &v }

func writeTestPeerPolicyFile(t *testing.T, content string, perm os.FileMode) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "peer_policies.json")
	must(t, os.WriteFile(p, []byte(content), 0o600))
	must(t, os.Chmod(p, perm))
	return p
}

func makePolicyJSON(t *testing.T, localFrac float64, localSlots int, peers map[string]PeerInboundPolicy) string {
	t.Helper()
	raw, err := json.Marshal(PeerPolicySet{
		Schema:                PeerPolicySchema,
		LocalReservedFraction: localFrac,
		LocalReservedSlots:    localSlots,
		Peers:                 peers,
	})
	must(t, err)
	return string(raw)
}

func isolatePolicyTestEnv(t *testing.T) {
	t.Helper()
	isolateComlinkEnv(t)
	t.Setenv(EnvAllowCrossOwnerDispatch, "")
	t.Setenv("NECTERE_MAX_LOCAL_ACTIVE", "")
}

func TestPeerPolicyLoadAndValidation(t *testing.T) {
	isolatePolicyTestEnv(t)
	peerA := testPeerNum("peera000", "a")
	peerB := testPeerNum("peerb000", "b")

	t.Run("unset_env_returns_nil_nil", func(t *testing.T) {
		t.Setenv(EnvPeerPolicies, "")
		ps, err := LoadPeerPoliciesFromEnv()
		check(t, err == nil && ps == nil, "expected (nil, nil), got (%+v, %v)", ps, err)

		t.Setenv(EnvPeerPolicies, "   \t\n  ")
		ps, err = LoadPeerPoliciesFromEnv()
		check(t, err == nil && ps == nil, "expected (nil, nil) for whitespace, got (%+v, %v)", ps, err)
	})

	t.Run("valid_0600_file_and_defaults", func(t *testing.T) {
		content := fmt.Sprintf(`{
			"schema": %q,
			"local_reserved_fraction": 0.5,
			"local_reserved_slots": 4,
			"peers": {
				%q: {
					"label": "partner-cluster",
					"cross_owner": true,
					"max_slot_fraction": 0.5,
					"max_slots": 32,
					"max_policy": "bounded_research",
					"allowed_repos": ["shared-repo"]
				},
				%q: {
					"label": "no-children",
					"cross_owner": false,
					"allow_child_swarms": false
				}
			}
		}`, PeerPolicySchema, peerA, peerB)
		path := writeTestPeerPolicyFile(t, content, 0o600)
		t.Setenv(EnvPeerPolicies, path)

		ps, err := LoadPeerPoliciesFromEnv()
		must(t, err)
		check(t, ps != nil && len(ps.Peers) == 2, "expected 2 peers, got %+v", ps)
		check(t, ps.Peers[peerA].ChildSwarmsAllowed(), "nil allow_child_swarms must default to true")
		check(t, !ps.Peers[peerB].ChildSwarmsAllowed(), "explicit allow_child_swarms=false must return false")
		check(t, ps.Peers[peerA].CrossOwner && !ps.Peers[peerB].CrossOwner, "cross_owner mismatch")
		cloned := ps.Clone()
		check(t, cloned != ps && cloned.Peers[peerA].AllowedRepos[0] == "shared-repo", "clone mismatch")
	})

	t.Run("rejects_insecure_permissions_symlinks_dirs_missing_and_oversize", func(t *testing.T) {
		valid := makePolicyJSON(t, 0.5, 0, map[string]PeerInboundPolicy{
			peerA: {Label: "p-a", CrossOwner: true, MaxSlotFraction: 0.5},
		})
		for _, perm := range []os.FileMode{0o644, 0o640, 0o444, 0o604} {
			badPermPath := writeTestPeerPolicyFile(t, valid, perm)
			_, err := LoadPeerPolicies(badPermPath)
			check(t, errors.Is(err, ErrInvalidPeerPolicy), "perm %04o expected ErrInvalidPeerPolicy, got %v", perm, err)
		}

		// Symlink to a 0600 regular file must still be rejected fail-closed.
		targetPath := writeTestPeerPolicyFile(t, valid, 0o600)
		linkPath := filepath.Join(t.TempDir(), "policy-link.json")
		must(t, os.Symlink(targetPath, linkPath))
		_, err := LoadPeerPolicies(linkPath)
		check(t, errors.Is(err, ErrInvalidPeerPolicy), "symlink expected ErrInvalidPeerPolicy, got %v", err)

		// Directory (non-regular) must be rejected.
		dirPath := filepath.Join(t.TempDir(), "dir-policy")
		must(t, os.Mkdir(dirPath, 0o700))
		_, err = LoadPeerPolicies(dirPath)
		check(t, errors.Is(err, ErrInvalidPeerPolicy), "dir expected ErrInvalidPeerPolicy, got %v", err)

		// Missing file must be rejected.
		_, err = LoadPeerPolicies(filepath.Join(t.TempDir(), "does-not-exist.json"))
		check(t, errors.Is(err, ErrInvalidPeerPolicy), "missing file expected ErrInvalidPeerPolicy, got %v", err)

		// >256 KiB file must be rejected.
		oversize := strings.Repeat(" ", (256<<10)+1)
		oversizePath := writeTestPeerPolicyFile(t, oversize, 0o600)
		_, err = LoadPeerPolicies(oversizePath)
		check(t, errors.Is(err, ErrInvalidPeerPolicy), ">256 KiB expected ErrInvalidPeerPolicy, got %v", err)
	})

	t.Run("rejects_unknown_duplicate_and_out_of_range_fields", func(t *testing.T) {
		cases := []struct {
			name string
			json string
		}{
			{
				name: "unknown_root_field",
				json: fmt.Sprintf(`{"schema":%q,"extra":1,"peers":{%q:{"label":"a"}}}`, PeerPolicySchema, peerA),
			},
			{
				name: "unknown_peer_field",
				json: fmt.Sprintf(`{"schema":%q,"peers":{%q:{"label":"a","bogus":true}}}`, PeerPolicySchema, peerA),
			},
			{
				name: "duplicate_root_key",
				json: fmt.Sprintf(`{"schema":%q,"schema":%q,"peers":{%q:{"label":"a"}}}`, PeerPolicySchema, PeerPolicySchema, peerA),
			},
			{
				name: "duplicate_peer_key",
				json: fmt.Sprintf(`{"schema":%q,"peers":{%q:{"label":"a"},%q:{"label":"b"}}}`, PeerPolicySchema, peerA, peerA),
			},
			{
				name: "duplicate_allowed_repos",
				json: fmt.Sprintf(`{"schema":%q,"peers":{%q:{"allowed_repos":["repo-x","repo-x"]}}}`, PeerPolicySchema, peerA),
			},
			{
				name: "trailing_garbage",
				json: fmt.Sprintf(`{"schema":%q,"peers":{%q:{"label":"a"}}} {}`, PeerPolicySchema, peerA),
			},
			{
				name: "wrong_schema",
				json: fmt.Sprintf(`{"schema":"nectere/peer-policies/v99","peers":{%q:{"label":"a"}}}`, peerA),
			},
			{
				name: "invalid_peer_number_short",
				json: fmt.Sprintf(`{"schema":%q,"peers":{"abc123":{"label":"a"}}}`, PeerPolicySchema),
			},
			{
				name: "invalid_peer_number_uppercase",
				json: fmt.Sprintf(`{"schema":%q,"peers":{%q:{"label":"a"}}}`, PeerPolicySchema, strings.ToUpper(peerA)),
			},
			{
				name: "local_reserved_fraction_gt_1",
				json: fmt.Sprintf(`{"schema":%q,"local_reserved_fraction":1.01,"peers":{%q:{"label":"a"}}}`, PeerPolicySchema, peerA),
			},
			{
				name: "local_reserved_fraction_lt_0",
				json: fmt.Sprintf(`{"schema":%q,"local_reserved_fraction":-0.1,"peers":{%q:{"label":"a"}}}`, PeerPolicySchema, peerA),
			},
			{
				name: "local_reserved_slots_negative",
				json: fmt.Sprintf(`{"schema":%q,"local_reserved_slots":-1,"peers":{%q:{"label":"a"}}}`, PeerPolicySchema, peerA),
			},
			{
				name: "max_slot_fraction_gt_1",
				json: fmt.Sprintf(`{"schema":%q,"peers":{%q:{"max_slot_fraction":1.2}}}`, PeerPolicySchema, peerA),
			},
			{
				name: "max_slots_negative",
				json: fmt.Sprintf(`{"schema":%q,"peers":{%q:{"max_slots":-2}}}`, PeerPolicySchema, peerA),
			},
			{
				name: "invalid_max_policy",
				json: fmt.Sprintf(`{"schema":%q,"peers":{%q:{"max_policy":"unrestricted"}}}`, PeerPolicySchema, peerA),
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := ParsePeerPolicySet([]byte(tc.json))
				check(t, errors.Is(err, ErrInvalidPeerPolicy), "%s: expected ErrInvalidPeerPolicy, got %v", tc.name, err)
			})
		}

		// Programmatic NaN/Inf validation check.
		nanSet := &PeerPolicySet{
			Schema:                PeerPolicySchema,
			LocalReservedFraction: math.NaN(),
			Peers:                 map[string]PeerInboundPolicy{peerA: {Label: "nan"}},
		}
		check(t, errors.Is(nanSet.Validate(), ErrInvalidPeerPolicy), "NaN LocalReservedFraction must fail Validate")
	})
}

func TestPeerPolicySlotMathAndCapacityForPeer(t *testing.T) {
	isolatePolicyTestEnv(t)
	peerCross := testPeerNum("pcross00", "a")
	peerCrossB := testPeerNum("pcrossb0", "b")
	peerSame := testPeerNum("psame000", "c")
	peerUnknown := testPeerNum("punkn000", "d")

	t.Run("rounding_and_effective_max_slots", func(t *testing.T) {
		ps := &PeerPolicySet{
			Schema:                PeerPolicySchema,
			LocalReservedFraction: 0.14,
			Peers: map[string]PeerInboundPolicy{
				peerCross: {CrossOwner: true, MaxSlotFraction: 0.29},
				peerSame:  {CrossOwner: false, MaxSlotFraction: 0.01, MaxSlots: 10},
				peerCrossB: {
					CrossOwner: true, MaxSlotFraction: 0.5, MaxSlots: 12,
				},
			},
		}
		must(t, ps.Validate())
		// 0.14*100 must ceil to 14 (not 15 due to float64 representation); 0.29*100 must floor to 29 (not 28).
		check(t, ps.LocalReservedForTotal(100) == 14, "expected reserved=14, got %d", ps.LocalReservedForTotal(100))
		check(t, ps.Peers[peerCross].EffectiveMaxSlots(100) == 29, "expected peerCross max=29, got %d", ps.Peers[peerCross].EffectiveMaxSlots(100))
		// Non-zero MaxSlotFraction < 1/totalCap clamps floor to >=1, then min with MaxSlots=10 => 1.
		check(t, ps.Peers[peerSame].EffectiveMaxSlots(10) == 1, "expected min-clamp 1, got %d", ps.Peers[peerSame].EffectiveMaxSlots(10))
		// Min of non-zero MaxSlots (12) and floor(0.5*64)=32 => 12.
		check(t, ps.Peers[peerCrossB].EffectiveMaxSlots(64) == 12, "expected min(12,32)=12, got %d", ps.Peers[peerCrossB].EffectiveMaxSlots(64))
		// Neither MaxSlots nor MaxSlotFraction set => totalCap.
		check(t, (PeerInboundPolicy{}).EffectiveMaxSlots(64) == 64, "unset bounds must return totalCap")
	})

	t.Run("fifty_fifty_split_64_slots_capacity_projection", func(t *testing.T) {
		ps := &PeerPolicySet{
			Schema:                PeerPolicySchema,
			LocalReservedFraction: 0.5,
			Peers: map[string]PeerInboundPolicy{
				peerCross:  {Label: "cross-a", CrossOwner: true, MaxSlotFraction: 0.5},
				peerCrossB: {Label: "cross-b", CrossOwner: true, MaxSlotFraction: 0.5},
				peerSame:   {Label: "same-owner", CrossOwner: false, MaxSlots: 48},
			},
		}
		must(t, ps.Validate())

		// Owner idle: 64 free total -> peerCross sees 32/32.
		capIdle := ApplyPeerPolicyToCapacity(ps, peerCross, true, 64, 0, 0, HostCapacity{
			MaxLocalWorkers: 64, ActiveWorkers: 0, FreeSlots: 64, AcceptsSelf: true,
		})
		check(t, capIdle.MaxLocalWorkers == 32 && capIdle.InboundMax == 32 && capIdle.InboundActive == 0 && capIdle.FreeSlots == 32 && capIdle.AcceptsSelf,
			"owner idle projection mismatch: %+v", capIdle)

		// Owner using 20 slots (base FreeSlots=44): peer still gets full 32!
		capOwner20 := ApplyPeerPolicyToCapacity(ps, peerCross, true, 64, 0, 0, HostCapacity{
			MaxLocalWorkers: 64, ActiveWorkers: 20, FreeSlots: 44, AcceptsSelf: true,
		})
		check(t, capOwner20.FreeSlots == 32 && capOwner20.MaxLocalWorkers == 32 && capOwner20.AcceptsSelf,
			"owner=20 projection mismatch: %+v", capOwner20)

		// Owner bursting to 40 slots (base FreeSlots=24): peer sees remaining 24!
		capOwner40 := ApplyPeerPolicyToCapacity(ps, peerCross, true, 64, 0, 0, HostCapacity{
			MaxLocalWorkers: 64, ActiveWorkers: 40, FreeSlots: 24, AcceptsSelf: true,
		})
		check(t, capOwner40.FreeSlots == 24 && capOwner40.AcceptsSelf,
			"owner=40 burst projection mismatch: %+v", capOwner40)

		// Owner using 20, peerCross using 10 (crossOwnerActive=10, base FreeSlots=34):
		// peerCross sees InboundActive=10, FreeSlots=min(34, 32-10, 64-32-10)=22.
		capPeer10 := ApplyPeerPolicyToCapacity(ps, peerCross, true, 64, 10, 10, HostCapacity{
			MaxLocalWorkers: 64, ActiveWorkers: 30, FreeSlots: 34, AcceptsSelf: true,
		})
		check(t, capPeer10.InboundActive == 10 && capPeer10.FreeSlots == 22 && capPeer10.MaxLocalWorkers == 32,
			"peer=10 projection mismatch: %+v", capPeer10)

		// Peer A using 20 cross-owner slots; peer B idle sees shared cross-owner headroom 32-20=12.
		capPeerB := ApplyPeerPolicyToCapacity(ps, peerCrossB, true, 64, 0, 20, HostCapacity{
			MaxLocalWorkers: 64, ActiveWorkers: 20, FreeSlots: 44, AcceptsSelf: true,
		})
		check(t, capPeerB.InboundActive == 0 && capPeerB.FreeSlots == 12 && capPeerB.AcceptsSelf,
			"peerB shared headroom mismatch: %+v", capPeerB)

		// CrossOwner=true with allowCrossOwner=false -> AcceptsSelf=false and FreeSlots=0.
		capDisabled := ApplyPeerPolicyToCapacity(ps, peerCross, false, 64, 0, 0, HostCapacity{
			MaxLocalWorkers: 64, FreeSlots: 64, AcceptsSelf: true,
		})
		check(t, !capDisabled.AcceptsSelf && capDisabled.FreeSlots == 0,
			"fail-closed cross-owner capacity mismatch: %+v", capDisabled)

		// Same-owner peer is NOT gated by allowCrossOwner and NOT reduced by localReserved.
		capSame := ApplyPeerPolicyToCapacity(ps, peerSame, false, 64, 4, 20, HostCapacity{
			MaxLocalWorkers: 64, FreeSlots: 40, AcceptsSelf: true,
		})
		check(t, capSame.AcceptsSelf && capSame.MaxLocalWorkers == 48 && capSame.InboundActive == 4 && capSame.FreeSlots == 40,
			"same-owner peer capacity mismatch: %+v", capSame)

		// Unknown peer returns baseCap unchanged.
		baseUnknown := HostCapacity{MaxLocalWorkers: 64, ActiveWorkers: 5, InboundActive: 2, FreeSlots: 59, AcceptsSelf: true}
		capUnk := ApplyPeerPolicyToCapacity(ps, peerUnknown, false, 64, 0, 0, baseUnknown)
		check(t, reflect.DeepEqual(capUnk, baseUnknown), "unknown peer must preserve baseCap, got %+v", capUnk)
	})

	t.Run("handler_and_federation_capacity_for_peer_and_heartbeat_ack", func(t *testing.T) {
		t.Setenv("NECTERE_MAX_LOCAL_ACTIVE", "64")
		t.Setenv(EnvAllowCrossOwnerDispatch, "1")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		selfNum := testPeerNum("selfhb00", "h")
		peerID, peerPub := mustID(t)
		selfID, selfPub := mustID(t)

		var replies []string
		var repMu sync.Mutex
		ep := startDuplexEndpoint(t, selfNum, peerContacts("cross-a", peerCross))
		pEP := startDuplexEndpoint(t, peerCross, peerContacts("selfhb", selfNum))
		wireDuplexMesh(func(from, to, text string) {
			if from == selfNum && to == peerCross {
				repMu.Lock()
				replies = append(replies, text)
				repMu.Unlock()
			}
		}, ep, pEP)

		dataDir, mgr := newDaemonMgr(t, "cap64")
		pDataDir, pMgr := newDaemonMgr(t, "peer64")
		mockLS := newInboundRunnerMockLS("cap64")
		br := startTestBridge(t, ep.client, nil, "", mgr, FederationOptions{
			DataDir:           dataDir,
			SelfNumber:        selfNum,
			DaemonIdentity:    &selfID,
			AllowedParentsRaw: fmt.Sprintf("%s=%s", peerCross, peerPub.ID()),
		})
		pBr := startTestBridge(t, pEP.client, nil, "", pMgr, FederationOptions{
			DataDir:           pDataDir,
			SelfNumber:        peerCross,
			DaemonIdentity:    &peerID,
			AllowedParentsRaw: fmt.Sprintf("%s=%s", selfNum, selfPub.ID()),
		})
		ps := &PeerPolicySet{
			Schema:                PeerPolicySchema,
			LocalReservedFraction: 0.5,
			Peers: map[string]PeerInboundPolicy{
				peerCross: {Label: "cross-a", CrossOwner: true, MaxSlotFraction: 0.5},
			},
		}
		dh, err := AttachInboundDaemonHandler(br, mgr, InboundDaemonOptions{
			DataDir:                dataDir,
			LS:                     mockLS,
			PeerPolicies:           ps,
			CompletionPollInterval: -1,
		})
		must(t, err)
		defer dh.Close()

		projected := br.Federation.CapacityForPeer(peerCross, HostCapacity{
			MaxLocalWorkers: 64, FreeSlots: 64, AcceptsSelf: true,
		})
		check(t, projected.MaxLocalWorkers == 32 && projected.FreeSlots == 32 && projected.AcceptsSelf,
			"Federation.CapacityForPeer mismatch: %+v", projected)

		// Establish live v2 circuit and trigger OpHostHeartbeat ack projection via Wire.
		mustRegMember(t, pBr.Federation, "sw-hb", "m-hb", swarm.RoleWorker, "selfhb")
		waitCircuitOnline(t, br.Federation, peerCross, ComlinkProtoV2, true)
		cInfo, okC := br.Federation.CircuitInfo(peerCross)
		check(t, okC && cInfo.CallID != "", "expected active circuit CallID")

		sentAt := time.Now().UnixMilli()
		br.Federation.handleHeartbeatOrCapacity(ctx, peerCross, cInfo.CallID, remoteOpMessage{
			NectereOp:    OpHostHeartbeat,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        "hb-req-1",
			SentAtUnixMs: sentAt,
		})

		var ackedMsg *remoteOpMessage
		waitUntil(t, 2*time.Second, "heartbeat ack received over wire", func() bool {
			repMu.Lock()
			defer repMu.Unlock()
			for _, r := range replies {
				var op remoteOpMessage
				if json.Unmarshal([]byte(r), &op) == nil && op.NectereOp == OpHostHeartbeat && op.HeartbeatAck && op.EchoSentAtUnixMs == sentAt && op.Capacity != nil {
					ackedMsg = &op
					return true
				}
			}
			return false
		})
		check(t, ackedMsg != nil && ackedMsg.AcceptsSelf != nil && *ackedMsg.AcceptsSelf &&
			ackedMsg.Capacity.MaxLocalWorkers == 32 && ackedMsg.Capacity.InboundMax == 32 &&
			ackedMsg.Capacity.FreeSlots == 32 && ackedMsg.Capacity.AcceptsSelf,
			"heartbeat ack capacity must be peer-projected 32/32, got %+v", ackedMsg)
	})
}

type policyTestHarness struct {
	ctx          context.Context
	parentA      string
	parentB      string
	pubA         nex.Public
	pubB         nex.Public
	ls           *inboundRunnerMockLS
	mgr          *swarm.Manager
	bridge       *Bridge
	handler      *InboundDaemonHandler
	childCoordFn func(swarm.DelegationGrant) *nex.Identity
}

func newPolicyTestHarness(t *testing.T, policySet *PeerPolicySet, hostCeiling string, allowCross *bool, repoDir string) *policyTestHarness {
	t.Helper()
	dir, mgr := newDaemonMgr(t, "policy-host")
	ls := newInboundRunnerMockLS("pol")
	selfNum := testPeerNum("self0000", "s")
	parentA := testPeerNum("parenta0", "a")
	parentB := testPeerNum("parentb0", "b")
	_, pubA := mustID(t)
	_, pubB := mustID(t)
	selfID, _ := mustID(t)

	ep := startDuplexEndpoint(t, selfNum, peerContacts("peer-a", parentA, "peer-b", parentB))
	br := startTestBridge(t, ep.client, nil, "", mgr, FederationOptions{
		DataDir:           dir,
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedParentsRaw: fmt.Sprintf("%s=%s,%s=%s", parentA, pubA.ID(), parentB, pubB.ID()),
	})

	h := &policyTestHarness{
		ctx:     context.Background(),
		parentA: parentA,
		parentB: parentB,
		pubA:    pubA,
		pubB:    pubB,
		ls:      ls,
		mgr:     mgr,
		bridge:  br,
	}
	dh, err := AttachInboundDaemonHandler(br, mgr, InboundDaemonOptions{
		DataDir:                 dir,
		DefaultGitDir:           repoDir,
		LS:                      ls,
		PermissionPolicy:        hostCeiling,
		PeerPolicies:            policySet,
		AllowCrossOwnerDispatch: allowCross,
		TaskTimeout:             10 * time.Second,
		WaitPollInterval:        5 * time.Millisecond,
		CompletionPollInterval:  -1,
		ChildCoordinatorIdentityFn: func(g swarm.DelegationGrant) *nex.Identity {
			if h.childCoordFn != nil {
				return h.childCoordFn(g)
			}
			return nil
		},
	})
	must(t, err)
	t.Cleanup(dh.Close)
	h.handler = dh
	return h
}

func (h *policyTestHarness) metaA(msgID string) InboundMessageContext {
	return InboundMessageContext{
		PeerNumber:   h.parentA,
		PeerPubID:    h.pubA.ID(),
		ProtoVersion: ComlinkProtoV2,
		MsgID:        msgID,
	}
}

func TestPeerPolicyCrossOwnerFailClosedAndOptIn(t *testing.T) {
	isolatePolicyTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	parentA := testPeerNum("parenta0", "a")
	ps := &PeerPolicySet{
		Schema: PeerPolicySchema,
		Peers: map[string]PeerInboundPolicy{
			parentA: {Label: "external-org", CrossOwner: true, MaxSlots: 4},
		},
	}

	t.Run("fail_closed_when_allow_cross_owner_unset", func(t *testing.T) {
		t.Setenv(EnvAllowCrossOwnerDispatch, "")
		h := newPolicyTestHarness(t, ps, schema.PermissionPolicyYOLO, nil, "")
		h.parentA = parentA

		err := h.handler.HandleTaskDispatch(ctx, h.metaA("cross-deny-task"), remoteOpMessage{
			NectereOp: OpTaskDispatch, SwarmID: "sw-x-1", MemberName: "w1", TaskName: "t1", Generation: 1,
		})
		check(t, errors.Is(err, ErrCrossOwnerDispatchDisabled), "task_dispatch expected ErrCrossOwnerDispatchDisabled, got %v", err)

		err = h.handler.HandleReviewRequest(ctx, h.metaA("cross-deny-rev"), remoteOpMessage{
			NectereOp: OpReviewRequest, SwarmID: "sw-x-1", MemberName: "v1", TaskName: "t1", Generation: 1,
		})
		check(t, errors.Is(err, ErrCrossOwnerDispatchDisabled), "review_request expected ErrCrossOwnerDispatchDisabled, got %v", err)

		coordID, coordPub := mustID(t)
		_, delPub := mustID(t)
		grant := makeSignedGrant(coordID, "sw-p-1", "goal-p-1", "t1", "sw-child-deny", delPub.ID(), 1, 4, nil, time.Now().UTC().Add(time.Hour))
		err = h.handler.HandleChildSwarmDispatch(ctx, h.metaA("cross-deny-child"), "sw-p-1", "t1", "sw-child-deny", marshalGrantPayload(grant, &coordPub, "denied child"), nil, nil)
		check(t, errors.Is(err, ErrCrossOwnerDispatchDisabled), "child_swarm_dispatch expected ErrCrossOwnerDispatchDisabled, got %v", err)
		check(t, h.ls.startCount() == 0, "expected 0 StartCascade calls when cross-owner rejected")
	})

	t.Run("admitted_when_env_allow_cross_owner_is_1", func(t *testing.T) {
		t.Setenv(EnvAllowCrossOwnerDispatch, "1")
		h := newPolicyTestHarness(t, ps, schema.PermissionPolicyYOLO, nil, "")
		h.parentA = parentA
		h.ls.replyFn = func(_ string, _ lsclient.StartCascadeParams, send lsclient.SendMessageParams) string {
			if strings.Contains(send.Prompt, "member=v1") || strings.Contains(send.Prompt, "witness") {
				return `{"dissent":false,"assessment":"verified"}`
			}
			return `{"summary":"ok","outcome":"completed","content":"done"}`
		}

		must(t, h.handler.HandleTaskDispatch(ctx, h.metaA("cross-ok-task"), withTestDispatchGuide(remoteOpMessage{
			NectereOp: OpTaskDispatch, SwarmID: "sw-x-2", MemberName: "w1", TaskName: "t1", Generation: 1,
		}, false)))
		mustRecv(t, h.ls.startedCh, 3*time.Second, "task StartCascade")
		waitUntil(t, 3*time.Second, "task completes before review", func() bool {
			return h.handler.PeerActiveCount(parentA) == 0
		})

		must(t, h.handler.HandleReviewRequest(ctx, h.metaA("cross-ok-rev"), withTestDispatchGuide(remoteOpMessage{
			NectereOp: OpReviewRequest, SwarmID: "sw-x-2", MemberName: "v1", TaskName: "t1", Generation: 1,
		}, true)))
		mustRecv(t, h.ls.startedCh, 3*time.Second, "review StartCascade")
		waitUntil(t, 3*time.Second, "review completes", func() bool {
			return h.handler.PeerActiveCount(parentA) == 0
		})

		coordID, coordPub := mustID(t)
		delID, delPub := mustID(t)
		grant := makeSignedGrant(coordID, "sw-p-2", "goal-p-2", "t_ch", "sw-child-allow", delPub.ID(), 1, 4, nil, time.Now().UTC().Add(time.Hour))
		h.childCoordFn = func(swarm.DelegationGrant) *nex.Identity { return &delID }
		must(t, h.handler.HandleChildSwarmDispatch(ctx, h.metaA("cross-ok-child"), "sw-p-2", "t_ch", "sw-child-allow", marshalGrantPayload(grant, &coordPub, "allowed child"), nil, nil))
		childSnap, ok := h.mgr.GetSwarm("sw-child-allow")
		check(t, ok && childSnap != nil, "expected child swarm sw-child-allow initialized")
	})

	t.Run("unset_policy_keeps_behavior_unchanged_and_bad_env_fails_closed", func(t *testing.T) {
		isolateComlinkEnv(t)
		t.Setenv(EnvPeerPolicies, "")
		t.Setenv(EnvAllowCrossOwnerDispatch, "")
		h := newPolicyTestHarness(t, nil, schema.PermissionPolicyYOLO, nil, "")
		must(t, h.handler.HandleTaskDispatch(ctx, h.metaA("unset-ok"), withTestDispatchGuide(remoteOpMessage{
			NectereOp: OpTaskDispatch, SwarmID: "sw-unset", MemberName: "w1", TaskName: "t1", Generation: 1,
		}, false)))
		mustRecv(t, h.ls.startedCh, 3*time.Second, "unset policy StartCascade")

		// Invalid NECTERE_COMLINK_PEER_POLICIES must fail closed in NewInboundDaemonHandler and Start().
		badPath := writeTestPeerPolicyFile(t, `{"schema":"wrong"}`, 0o644)
		t.Setenv(EnvPeerPolicies, badPath)
		dir, mgr := newDaemonMgr(t, "bad-cfg")
		_, err := NewInboundDaemonHandler(mgr, nil, InboundDaemonOptions{DataDir: dir, LS: h.ls, CompletionPollInterval: -1})
		check(t, errors.Is(err, ErrInvalidPeerPolicy), "NewInboundDaemonHandler expected fail-closed, got %v", err)

		exe, err := os.Executable()
		must(t, err)
		tmpDir := t.TempDir()
		stateDir := filepath.Join(tmpDir, "state")
		must(t, os.MkdirAll(stateDir, 0o700))
		selfNum := testPeerNum("badmgr00", "m")
		t.Setenv("NECTERE_TEST_FAKE_HANDSET", "1")
		t.Setenv("NECTERE_TEST_FAKE_HANDSET_NUM", selfNum)
		wrapper := filepath.Join(tmpDir, "fake-handset.sh")
		script := fmt.Sprintf("#!/bin/sh\nexec %q -test.v=false -test.run=^TestOperatorRead_FakeHandsetHelper$\n", exe)
		must(t, os.WriteFile(wrapper, []byte(script), 0o700))

		_, err = Start(ctx, Config{
			HandsetBinary: wrapper,
			StateDir:      stateDir,
			DataDir:       stateDir,
			MaxCalls:      16,
		}, mgr)
		check(t, errors.Is(err, ErrInvalidPeerPolicy), "Start() expected fail-closed on invalid policy, got %v", err)
	})
}

func TestPeerPolicyMaxPolicyAllowedReposAndChildSwarms(t *testing.T) {
	isolatePolicyTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	t.Run("max_policy_clamping", func(t *testing.T) {
		check(t, clampInboundPermissionPolicyWithPeer(schema.PermissionPolicyYOLO, schema.PermissionPolicyYOLO, schema.PermissionPolicyStrict, false, false) == schema.PermissionPolicyStrict, "yolo/yolo/strict must clamp to strict")
		check(t, clampInboundPermissionPolicyWithPeer(schema.PermissionPolicyYOLO, schema.PermissionPolicyYOLO, schema.PermissionPolicyBoundedResearch, false, false) == schema.PermissionPolicyBoundedResearch, "yolo/yolo/bounded must clamp to bounded_research")
		check(t, clampInboundPermissionPolicyWithPeer(schema.PermissionPolicyStrict, schema.PermissionPolicyYOLO, schema.PermissionPolicyYOLO, false, false) == schema.PermissionPolicyStrict, "requested strict must stay strict")
		check(t, clampInboundPermissionPolicyWithPeer(schema.PermissionPolicyYOLO, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyYOLO, false, false) == schema.PermissionPolicyBoundedResearch, "hostCeiling bounded_research must hold")
		check(t, clampInboundPermissionPolicyWithPeer(schema.PermissionPolicyYOLO, schema.PermissionPolicyYOLO, schema.PermissionPolicyYOLO, true, true) == schema.PermissionPolicyBoundedResearch, "verifier must remain capped at bounded_research")
		check(t, clampInboundPermissionPolicyWithPeer(schema.PermissionPolicyYOLO, schema.PermissionPolicyYOLO, schema.PermissionPolicyStrict, true, true) == schema.PermissionPolicyStrict, "verifier with strict peer max must clamp to strict")

		// End-to-end worker HandleTaskDispatch + child_swarm_dispatch policy clamping.
		parentA := testPeerNum("parenta0", "a")
		ps := &PeerPolicySet{
			Schema: PeerPolicySchema,
			Peers: map[string]PeerInboundPolicy{
				parentA: {Label: "strict-peer", CrossOwner: true, MaxPolicy: schema.PermissionPolicyStrict},
			},
		}
		h := newPolicyTestHarness(t, ps, schema.PermissionPolicyYOLO, boolPtr(true), "")
		h.parentA = parentA
		h.ls.pendingPermSpec = map[string]any{"tool": "run_command", "command": "rm -rf /tmp/nonexistent"}

		must(t, h.handler.HandleTaskDispatch(ctx, h.metaA("clamp-worker-1"), withTestDispatchGuide(remoteOpMessage{
			NectereOp: OpTaskDispatch, SwarmID: "sw-clamp", MemberName: "w1", TaskName: "t_clamp", Generation: 1,
			PermissionPolicy: schema.PermissionPolicyYOLO,
		}, false)))
		perm := mustRecv(t, h.ls.permCh, 3*time.Second, "worker HandlePermission")
		check(t, !perm.Allow, "expected worker run_command denied under peer.MaxPolicy=strict, got %+v", perm)

		// Child swarm initialization must also clamp PermissionPolicy to peer.MaxPolicy.
		coordID, coordPub := mustID(t)
		delID, delPub := mustID(t)
		grant := makeSignedGrant(coordID, "sw-p-clamp", "goal-p-clamp", "t_c", "sw-child-clamp", delPub.ID(), 1, 4, nil, time.Now().UTC().Add(time.Hour))
		h.childCoordFn = func(swarm.DelegationGrant) *nex.Identity { return &delID }
		payload := marshalGrantPayload(grant, &coordPub, "yolo-child")
		var childReq RemoteChildDispatchPayload
		must(t, json.Unmarshal(payload, &childReq))
		childReq.PermissionPolicy = schema.PermissionPolicyYOLO
		clampedPayload, _ := json.Marshal(childReq)
		must(t, h.handler.HandleChildSwarmDispatch(ctx, h.metaA("clamp-child-1"), "sw-p-clamp", "t_c", "sw-child-clamp", clampedPayload, nil, nil))
		childSnap, ok := h.mgr.GetSwarm("sw-child-clamp")
		check(t, ok && childSnap.PermissionPolicy == schema.PermissionPolicyStrict, "expected child PermissionPolicy clamped to strict, got %q", childSnap.PermissionPolicy)
	})

	t.Run("allowed_repos_and_allow_child_swarms", func(t *testing.T) {
		reposRoot := t.TempDir()
		allowedRepo := filepath.Join(reposRoot, "alpha-repo")
		disallowedRepo := filepath.Join(reposRoot, "beta-repo")
		must(t, os.MkdirAll(allowedRepo, 0o755))
		must(t, os.MkdirAll(disallowedRepo, 0o755))
		runTestGit(t, allowedRepo, "init", "-b", "main")
		gitCommitFile(t, allowedRepo, "README.md", "alpha\n", "init alpha")
		runTestGit(t, disallowedRepo, "init", "-b", "main")
		gitCommitFile(t, disallowedRepo, "README.md", "beta\n", "init beta")

		alphaFP, err := ComputeRepoFingerprint(ctx, allowedRepo)
		must(t, err)
		betaFP, err := ComputeRepoFingerprint(ctx, disallowedRepo)
		must(t, err)
		check(t, alphaFP != "" && betaFP != "" && alphaFP != betaFP, "expected distinct repo fingerprints")

		parentA := testPeerNum("parenta0", "a")
		parentB := testPeerNum("parentb0", "b")
		ps := &PeerPolicySet{
			Schema: PeerPolicySchema,
			Peers: map[string]PeerInboundPolicy{
				parentA: {
					Label:            "by-name-and-fp",
					CrossOwner:       true,
					AllowedRepos:     []string{"alpha-repo", alphaFP},
					AllowChildSwarms: boolPtr(false),
				},
				parentB: {
					Label:        "by-fp-only",
					CrossOwner:   true,
					AllowedRepos: []string{alphaFP},
				},
			},
		}
		h := newPolicyTestHarness(t, ps, schema.PermissionPolicyYOLO, boolPtr(true), allowedRepo)
		h.parentA = parentA
		h.parentB = parentB

		// 1. Clean basename match via WorkspaceURIs -> allowed.
		must(t, h.handler.HandleTaskDispatch(ctx, h.metaA("repo-ok-name"), withTestDispatchGuide(remoteOpMessage{
			NectereOp: OpTaskDispatch, SwarmID: "sw-repo-1", MemberName: "w1", TaskName: "t1", Generation: 1,
			WorkspaceURIs: []string{fmt.Sprintf("file://%s", filepath.ToSlash(allowedRepo))},
		}, false)))
		mustRecv(t, h.ls.startedCh, 3*time.Second, "allowed-repo task started")

		// 2. Fingerprint match from peer B -> allowed.
		metaB := InboundMessageContext{PeerNumber: h.parentB, PeerPubID: h.pubB.ID(), ProtoVersion: ComlinkProtoV2, MsgID: "repo-ok-fp"}
		must(t, h.handler.HandleTaskDispatch(ctx, metaB, withTestDispatchGuide(remoteOpMessage{
			NectereOp: OpTaskDispatch, SwarmID: "sw-repo-2", MemberName: "w1", TaskName: "t2", Generation: 1,
			RepoFingerprint: alphaFP,
		}, false)))
		mustRecv(t, h.ls.startedCh, 3*time.Second, "allowed-fp task started")

		// 3. Mismatched repo & missing repo metadata -> ErrPeerRepoNotAllowed.
		err = h.handler.HandleTaskDispatch(ctx, h.metaA("repo-bad-dir"), remoteOpMessage{
			NectereOp: OpTaskDispatch, SwarmID: "sw-repo-3", MemberName: "w1", TaskName: "t3", Generation: 1,
			WorkspaceURIs: []string{fmt.Sprintf("file://%s", filepath.ToSlash(disallowedRepo))},
		})
		check(t, errors.Is(err, ErrPeerRepoNotAllowed), "disallowed repo expected ErrPeerRepoNotAllowed, got %v", err)

		err = h.handler.HandleTaskDispatch(ctx, h.metaA("repo-missing"), remoteOpMessage{
			NectereOp: OpTaskDispatch, SwarmID: "sw-repo-4", MemberName: "w1", TaskName: "t4", Generation: 1,
		})
		check(t, errors.Is(err, ErrPeerRepoNotAllowed), "missing repo info expected ErrPeerRepoNotAllowed, got %v", err)

		// 4. allow_child_swarms=false on peer A -> ErrPeerChildSwarmsDisabled.
		coordID, coordPub := mustID(t)
		delID, delPub := mustID(t)
		grantA := makeSignedGrant(coordID, "sw-p-repo", "goal-p-repo", "t_no_child", "sw-no-child", delPub.ID(), 1, 4, nil, time.Now().UTC().Add(time.Hour))
		h.childCoordFn = func(swarm.DelegationGrant) *nex.Identity { return &delID }
		err = h.handler.HandleChildSwarmDispatch(ctx, h.metaA("child-disabled"), "sw-p-repo", "t_no_child", "sw-no-child", marshalGrantPayload(grantA, &coordPub, "no child"), nil, nil)
		check(t, errors.Is(err, ErrPeerChildSwarmsDisabled), "allow_child_swarms=false expected ErrPeerChildSwarmsDisabled, got %v", err)

		// 5. peer B (AllowChildSwarms nil -> true) rejected on disallowed RepoDir, accepted on allowed RepoDir.
		grantB1 := makeSignedGrant(coordID, "sw-p-repo-b", "goal-b", "t_cb1", "sw-child-badrepo", delPub.ID(), 1, 4, nil, time.Now().UTC().Add(time.Hour))
		var cpBad RemoteChildDispatchPayload
		must(t, json.Unmarshal(marshalGrantPayload(grantB1, &coordPub, "bad-repo child"), &cpBad))
		cpBad.RepoDir = disallowedRepo
		cpBadRaw, _ := json.Marshal(cpBad)
		metaB.MsgID = "child-bad-repo"
		err = h.handler.HandleChildSwarmDispatch(ctx, metaB, "sw-p-repo-b", "t_cb1", "sw-child-badrepo", cpBadRaw, nil, nil)
		check(t, errors.Is(err, ErrPeerRepoNotAllowed), "child disallowed repo expected ErrPeerRepoNotAllowed, got %v", err)

		grantB2 := makeSignedGrant(coordID, "sw-p-repo-b", "goal-b", "t_cb2", "sw-child-okrepo", delPub.ID(), 2, 4, nil, time.Now().UTC().Add(time.Hour))
		var cpOK RemoteChildDispatchPayload
		must(t, json.Unmarshal(marshalGrantPayload(grantB2, &coordPub, "ok-repo child"), &cpOK))
		cpOK.RepoDir = allowedRepo
		cpOKRaw, _ := json.Marshal(cpOK)
		metaB.MsgID = "child-ok-repo"
		must(t, h.handler.HandleChildSwarmDispatch(ctx, metaB, "sw-p-repo-b", "t_cb2", "sw-child-okrepo", cpOKRaw, nil, nil))
		childSnap, ok := h.mgr.GetSwarm("sw-child-okrepo")
		check(t, ok && childSnap != nil, "expected sw-child-okrepo initialized")
	})
}

func TestPeerPolicySlotCapBackpressureAndCancelRelease(t *testing.T) {
	isolatePolicyTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	t.Setenv("NECTERE_MAX_LOCAL_ACTIVE", "4")
	t.Setenv(EnvAllowCrossOwnerDispatch, "1")

	parentA := testPeerNum("parenta0", "a")
	ps := &PeerPolicySet{
		Schema:             PeerPolicySchema,
		LocalReservedSlots: 2, // leaves max(0, 4-2)=2 cross-owner slots even though peer MaxSlots=3
		Peers: map[string]PeerInboundPolicy{
			parentA: {Label: "capped", CrossOwner: true, MaxSlots: 3},
		},
	}
	h := newPolicyTestHarness(t, ps, schema.PermissionPolicyYOLO, nil, "")
	h.parentA = parentA
	h.ls.blockUntilCancel = true

	// Admit 2 blocking tasks -> consumes full 2 cross-owner headroom slots.
	must(t, h.handler.HandleTaskDispatch(ctx, h.metaA("slot-1"), withTestDispatchGuide(remoteOpMessage{
		NectereOp: OpTaskDispatch, SwarmID: "sw-cap", MemberName: "w1", TaskName: "t1", Generation: 1,
	}, false)))
	cid1 := mustRecv(t, h.ls.waitEnterCh, 3*time.Second, "task 1 running")

	// Redelivery of active task must deduplicate without consuming a second slot!
	must(t, h.handler.HandleTaskDispatch(ctx, h.metaA("slot-1-dup"), withTestDispatchGuide(remoteOpMessage{
		NectereOp: OpTaskDispatch, SwarmID: "sw-cap", MemberName: "w1", TaskName: "t1", Generation: 1,
	}, false)))
	check(t, h.handler.PeerActiveCount(parentA) == 1, "dedup must keep PeerActiveCount=1, got %d", h.handler.PeerActiveCount(parentA))

	must(t, h.handler.HandleTaskDispatch(ctx, h.metaA("slot-2"), withTestDispatchGuide(remoteOpMessage{
		NectereOp: OpTaskDispatch, SwarmID: "sw-cap", MemberName: "w2", TaskName: "t2", Generation: 1,
	}, false)))
	cid2 := mustRecv(t, h.ls.waitEnterCh, 3*time.Second, "task 2 running")
	check(t, h.handler.PeerActiveCount(parentA) == 2 && h.handler.CrossOwnerActiveCount() == 2,
		"expected active=2/2, got peer=%d cross=%d", h.handler.PeerActiveCount(parentA), h.handler.CrossOwnerActiveCount())
	liveCap := h.handler.CapacityForPeer(parentA, h.handler.LocalCapacity())
	check(t, liveCap.InboundActive == 2 && liveCap.InboundMax == 2 && liveCap.FreeSlots == 0,
		"live CapacityForPeer at full quota mismatch: %+v", liveCap)

	// 3rd dispatch and review must fail with ErrPeerQuotaExceeded!
	err := h.handler.HandleTaskDispatch(ctx, h.metaA("slot-3"), remoteOpMessage{
		NectereOp: OpTaskDispatch, SwarmID: "sw-cap", MemberName: "w3", TaskName: "t3", Generation: 1,
	})
	check(t, errors.Is(err, ErrPeerQuotaExceeded), "3rd task expected ErrPeerQuotaExceeded, got %v", err)

	err = h.handler.HandleReviewRequest(ctx, h.metaA("slot-3-rev"), remoteOpMessage{
		NectereOp: OpReviewRequest, SwarmID: "sw-cap", MemberName: "v1", TaskName: "t1", Generation: 1,
	})
	check(t, errors.Is(err, ErrPeerQuotaExceeded), "3rd review expected ErrPeerQuotaExceeded, got %v", err)

	// Cancel task 1 via HandleTaskCancel -> slot releases atomically so another task can enter.
	must(t, h.handler.HandleTaskCancel(ctx, h.metaA("cancel-1"), remoteOpMessage{
		NectereOp: OpTaskCancel, SwarmID: "sw-cap", MemberName: "w1", TaskName: "t1", Generation: 1, Reason: "slot release test",
	}))
	waitUntil(t, 3*time.Second, "canceled task 1 releases peer slot", func() bool {
		return h.handler.PeerActiveCount(parentA) == 1 && h.handler.CrossOwnerActiveCount() == 1
	})

	// Now 1 slot is free again; dispatch t4 cleanly and then complete t2 + t4 normally.
	must(t, h.handler.HandleTaskDispatch(ctx, h.metaA("slot-4"), withTestDispatchGuide(remoteOpMessage{
		NectereOp: OpTaskDispatch, SwarmID: "sw-cap", MemberName: "w4", TaskName: "t4", Generation: 1,
	}, false)))
	cid4 := mustRecv(t, h.ls.waitEnterCh, 3*time.Second, "task 4 running")

	h.ls.mu.Lock()
	h.ls.blockUntilCancel = false
	for _, cid := range []string{cid1, cid2, cid4} {
		if st := h.ls.cascades[cid]; st != nil {
			st.status = "CORTEX_STEP_STATUS_DONE"
			if st.blockCh != nil && !st.blockClosed {
				st.blockClosed = true
				close(st.blockCh)
			}
		}
	}
	h.ls.mu.Unlock()

	waitUntil(t, 3*time.Second, "all peer slots released after exit", func() bool {
		return h.handler.PeerActiveCount(parentA) == 0 && h.handler.CrossOwnerActiveCount() == 0
	})
}

func TestPeerPolicyConcurrentAdmissionRace(t *testing.T) {
	isolatePolicyTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	t.Setenv("NECTERE_MAX_LOCAL_ACTIVE", "8")
	t.Setenv(EnvAllowCrossOwnerDispatch, "1")

	peerA := testPeerNum("racea000", "a")
	peerB := testPeerNum("raceb000", "b")
	peerSame := testPeerNum("racesame", "s")
	ps := &PeerPolicySet{
		Schema:             PeerPolicySchema,
		LocalReservedSlots: 4, // total cross-owner headroom = 4
		Peers: map[string]PeerInboundPolicy{
			peerA:    {Label: "race-a", CrossOwner: true, MaxSlots: 3},
			peerB:    {Label: "race-b", CrossOwner: true, MaxSlots: 3},
			peerSame: {Label: "race-same", CrossOwner: false, MaxSlots: 2},
		},
	}

	dir, mgr := newDaemonMgr(t, "race-host")
	ls := newInboundRunnerMockLS("race")
	var peerAActive, peerBActive, sameActive, crossActive atomic.Int32
	var maxCross, maxPeerA, maxPeerB, maxSame atomic.Int32
	recordPeak := func(cur int32, peak *atomic.Int32) {
		for {
			prev := peak.Load()
			if cur <= prev || peak.CompareAndSwap(prev, cur) {
				return
			}
		}
	}
	ls.replyFn = func(_ string, _ lsclient.StartCascadeParams, send lsclient.SendMessageParams) string {
		switch {
		case strings.Contains(send.Prompt, "swarm=sw-race-a"):
			c := peerAActive.Add(1)
			cx := crossActive.Add(1)
			recordPeak(c, &maxPeerA)
			recordPeak(cx, &maxCross)
			time.Sleep(15 * time.Millisecond)
			crossActive.Add(-1)
			peerAActive.Add(-1)
		case strings.Contains(send.Prompt, "swarm=sw-race-b"):
			c := peerBActive.Add(1)
			cx := crossActive.Add(1)
			recordPeak(c, &maxPeerB)
			recordPeak(cx, &maxCross)
			time.Sleep(15 * time.Millisecond)
			crossActive.Add(-1)
			peerBActive.Add(-1)
		default:
			c := sameActive.Add(1)
			recordPeak(c, &maxSame)
			time.Sleep(15 * time.Millisecond)
			sameActive.Add(-1)
		}
		return `{"summary":"ok","outcome":"completed","content":"ok"}`
	}

	selfNum := testPeerNum("raceself", "z")
	_, pubA := mustID(t)
	_, pubB := mustID(t)
	_, pubSame := mustID(t)
	ep := startDuplexEndpoint(t, selfNum, peerContacts("a", peerA, "b", peerB, "s", peerSame))
	br := startTestBridge(t, ep.client, nil, "", mgr, FederationOptions{
		DataDir:           dir,
		SelfNumber:        selfNum,
		AllowedParentsRaw: fmt.Sprintf("%s=%s,%s=%s,%s=%s", peerA, pubA.ID(), peerB, pubB.ID(), peerSame, pubSame.ID()),
	})
	dh, err := AttachInboundDaemonHandler(br, mgr, InboundDaemonOptions{
		DataDir:                dir,
		LS:                     ls,
		PeerPolicies:           ps,
		TaskTimeout:            10 * time.Second,
		WaitPollInterval:       2 * time.Millisecond,
		CompletionPollInterval: -1,
	})
	must(t, err)
	defer dh.Close()

	var wg sync.WaitGroup
	var admitted, rejected atomic.Int32
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var pNum, pPub, sw string
			switch idx % 3 {
			case 0:
				pNum, pPub, sw = peerA, pubA.ID(), "sw-race-a"
			case 1:
				pNum, pPub, sw = peerB, pubB.ID(), "sw-race-b"
			default:
				pNum, pPub, sw = peerSame, pubSame.ID(), "sw-race-same"
			}
			err := dh.HandleTaskDispatch(ctx, InboundMessageContext{
				PeerNumber: pNum, PeerPubID: pPub, ProtoVersion: ComlinkProtoV2, MsgID: fmt.Sprintf("race-msg-%d", idx),
			}, remoteOpMessage{
				NectereOp: OpTaskDispatch, SwarmID: sw, MemberName: fmt.Sprintf("w%d", idx), TaskName: fmt.Sprintf("t%d", idx), Generation: 1,
			})
			if err == nil {
				admitted.Add(1)
			} else if errors.Is(err, ErrPeerQuotaExceeded) {
				rejected.Add(1)
			} else {
				t.Errorf("unexpected error for idx=%d: %v", idx, err)
			}
		}(i)
	}
	wg.Wait()

	waitUntil(t, 5*time.Second, "all concurrent peer slots released to 0", func() bool {
		return dh.PeerActiveCount(peerA) == 0 && dh.PeerActiveCount(peerB) == 0 && dh.PeerActiveCount(peerSame) == 0 && dh.CrossOwnerActiveCount() == 0
	})
	check(t, admitted.Load() > 0 && admitted.Load()+rejected.Load() == 30, "expected admitted+rejected=30, got %d+%d", admitted.Load(), rejected.Load())
	check(t, maxCross.Load() <= 4, "cross-owner peak exceeded headroom 4: %d", maxCross.Load())
	check(t, maxPeerA.Load() <= 3 && maxPeerB.Load() <= 3 && maxSame.Load() <= 2,
		"per-peer peaks exceeded limits: a=%d b=%d same=%d", maxPeerA.Load(), maxPeerB.Load(), maxSame.Load())
}
