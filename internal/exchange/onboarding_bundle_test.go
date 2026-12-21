package exchange

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/compute"
)

func makeBundleTestCard(t *testing.T, partyID, peerChar, daemonChar string) PeerCard {
	t.Helper()
	k, err := newKeys(partyID)
	if err != nil {
		t.Fatal(err)
	}
	pins, err := k.public()
	if err != nil {
		t.Fatal(err)
	}
	card := PeerCard{
		Schema:   PeerCardSchema,
		PartyID:  partyID,
		Peer:     strings.Repeat(peerChar, 128),
		DaemonID: strings.Repeat(daemonChar, 64),
		Pins:     pins,
	}
	if err := card.Validate(); err != nil {
		t.Fatalf("makeBundleTestCard(%q): %v", partyID, err)
	}
	return card
}

func makeBundleTestInitConfig(t *testing.T, root, machineID string) InitResult {
	t.Helper()
	baseDir := filepath.Join(root, machineID)
	res, err := initConfigWithKeygen(InitOptions{
		BaseDir:     baseDir,
		MachineID:   machineID,
		Isolation:   compute.Cooperative,
		Command:     []string{"/bin/true"},
		Outputs:     []string{"out/result.txt"},
		ProfileName: "build",
	}, func(id, cred string) (Pins, error) {
		k, err := newKeys(id)
		if err != nil {
			return Pins{}, err
		}
		// macOS supplies a Keychain reference, not a path in the fixture.
		if filepath.IsAbs(cred) {
			if err := os.WriteFile(cred, []byte("test-secret"), 0o600); err != nil {
				return Pins{}, err
			}
		}
		return k.public()
	}, func(cred string) (Pins, error) {
		return Pins{}, os.ErrNotExist
	})
	if err != nil {
		t.Fatalf("initConfigWithKeygen(%q): %v", machineID, err)
	}
	return res
}

func TestPeerBundleBuildParseAndAddToConfig(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	hostB := makeBundleTestInitConfig(t, root, "host-b")

	// Build a 4-host PeerBundle from Operator A.
	cards := []PeerCard{
		makeBundleTestCard(t, "op-a-1", "1", "a"),
		makeBundleTestCard(t, "op-a-2", "2", "b"),
		makeBundleTestCard(t, "op-a-3", "3", "c"),
		makeBundleTestCard(t, "op-a-4", "4", "d"),
	}
	bundle, err := BuildPeerBundle(" operator-a ", cards)
	if err != nil {
		t.Fatalf("BuildPeerBundle failed: %v", err)
	}
	if bundle.Schema != PeerBundleSchema || bundle.Operator != "operator-a" || len(bundle.Cards) != 4 {
		t.Fatalf("unexpected bundle: %+v", bundle)
	}

	rawBundle, err := json.MarshalIndent(bundle, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParsePeerBundle(rawBundle)
	if err != nil {
		t.Fatalf("ParsePeerBundle failed: %v", err)
	}
	if len(parsed.Cards) != 4 || parsed.Operator != "operator-a" {
		t.Fatalf("unexpected parsed bundle: %+v", parsed)
	}

	// Pair the 4-card bundle with asymmetric reciprocity (generous lending).
	asymPolicy := &compute.ReciprocityPolicy{
		LocalCreditLimit: 1000,
		PeerCreditLimit:  100,
		Resource:         "compute",
	}
	updated, err := AddPeerBundleToConfig(hostB.ConfigPath, parsed, asymPolicy)
	if err != nil {
		t.Fatalf("AddPeerBundleToConfig failed: %v", err)
	}
	if len(updated.AllPeers()) != 4 {
		t.Fatalf("expected 4 peers, got %d", len(updated.AllPeers()))
	}
	for i, pc := range updated.AllPeers() {
		if pc.Reciprocity == nil || pc.Reciprocity.LocalCreditLimit != 1000 || pc.Reciprocity.PeerCreditLimit != 100 || pc.Reciprocity.Resource != "compute" {
			t.Fatalf("peer[%d] unexpected reciprocity: %+v", i, pc.Reciprocity)
		}
	}
	st, err := os.Lstat(hostB.ConfigPath)
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 provider.json, got mode=%v err=%v", st.Mode().Perm(), err)
	}

	// Single-card AddPeerToConfig also works alongside existing bundle peers.
	singleCard := makeBundleTestCard(t, "op-c-1", "5", "e")
	rawCard, _ := json.Marshal(singleCard)
	parsedCard, err := ParsePeerCard(rawCard)
	if err != nil {
		t.Fatalf("ParsePeerCard failed: %v", err)
	}
	updated, err = AddPeerToConfig(hostB.ConfigPath, parsedCard, &compute.ReciprocityPolicy{
		LocalCreditLimit: 500,
		PeerCreditLimit:  0,
	})
	if err != nil {
		t.Fatalf("AddPeerToConfig failed: %v", err)
	}
	if len(updated.AllPeers()) != 5 || updated.AllPeers()[4].Reciprocity.LocalCreditLimit != 500 || updated.AllPeers()[4].Reciprocity.PeerCreditLimit != 0 {
		t.Fatalf("unexpected 5th single-card peer: %+v", updated.AllPeers())
	}
}

func TestPeerBundleRejectsDuplicatesSelfSymlinksAndPrivateKeys(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	host := makeBundleTestInitConfig(t, root, "host-self")

	c1 := makeBundleTestCard(t, "peer-1", "1", "a")
	c2 := makeBundleTestCard(t, "peer-2", "2", "b")

	// Duplicate inside bundle must fail.
	if _, err := BuildPeerBundle("op-a", []PeerCard{c1, c1}); err == nil {
		t.Fatal("expected duplicate peer in BuildPeerBundle to fail")
	}
	dupBundle := PeerBundle{Schema: PeerBundleSchema, Cards: []PeerCard{c1, c1}}
	dupRaw, _ := json.Marshal(dupBundle)
	if _, err := ParsePeerBundle(dupRaw); err == nil {
		t.Fatal("expected duplicate peer in ParsePeerBundle to fail")
	}

	// Pair c1 first, then bundle containing [c2, c1] must fail atomically without adding c2.
	if _, err := AddPeerToConfig(host.ConfigPath, c1, nil); err != nil {
		t.Fatalf("AddPeerToConfig(c1) failed: %v", err)
	}
	if _, err := AddPeerBundleToConfig(host.ConfigPath, PeerBundle{Schema: PeerBundleSchema, Cards: []PeerCard{c2, c1}}, nil); err == nil {
		t.Fatal("expected duplicate against existing peer in AddPeerBundleToConfig to fail")
	}
	reloaded, err := Load(host.ConfigPath)
	if err != nil || len(reloaded.AllPeers()) != 1 || reloaded.AllPeers()[0].Pins.Party.PartyID != "peer-1" {
		t.Fatalf("failed bundle mutated config atomicity: %+v, %v", reloaded.AllPeers(), err)
	}

	// Self party_id inside bundle must fail atomically without adding c2.
	selfCard := makeBundleTestCard(t, "host-self", "9", "f")
	if _, err := AddPeerBundleToConfig(host.ConfigPath, PeerBundle{Schema: PeerBundleSchema, Cards: []PeerCard{c2, selfCard}}, nil); err == nil {
		t.Fatal("expected self party_id in bundle to fail")
	}
	reloaded, err = Load(host.ConfigPath)
	if err != nil || len(reloaded.AllPeers()) != 1 {
		t.Fatalf("self bundle mutated config: %+v, %v", reloaded.AllPeers(), err)
	}

	// Symlink config target must fail.
	symCfg := filepath.Join(root, "sym-provider.json")
	if err := os.Symlink(host.ConfigPath, symCfg); err != nil {
		t.Fatal(err)
	}
	if _, err := AddPeerBundleToConfig(symCfg, PeerBundle{Schema: PeerBundleSchema, Cards: []PeerCard{c2}}, nil); err == nil {
		t.Fatal("expected symlink config path to fail")
	}

	// Private-key and secret fields must be rejected in both ParsePeerCard and ParsePeerBundle.
	for _, secretKey := range []string{"private_key", "signing", "secret", "access_token", "client_key", "credential"} {
		cardDoc := map[string]any{}
		cardBytes, _ := json.Marshal(c2)
		_ = json.Unmarshal(cardBytes, &cardDoc)
		cardDoc[secretKey] = "SENSITIVE_MATERIAL"
		badCardRaw, _ := json.Marshal(cardDoc)
		if _, err := ParsePeerCard(badCardRaw); err == nil || !strings.Contains(err.Error(), "private/secret") {
			t.Fatalf("ParsePeerCard did not reject secret field %q cleanly: %v", secretKey, err)
		}

		bundleDoc := map[string]any{
			"schema": PeerBundleSchema,
			"cards":  []any{cardDoc},
		}
		badBundleRaw, _ := json.Marshal(bundleDoc)
		if _, err := ParsePeerBundle(badBundleRaw); err == nil || !strings.Contains(err.Error(), "private/secret") {
			t.Fatalf("ParsePeerBundle did not reject secret field %q cleanly: %v", secretKey, err)
		}
	}
}

func TestPolicyMergePreservesFieldsAndNeverFlipsAllowUnknown(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	existingPeer := strings.Repeat("a", 128)
	blockedPeer := strings.Repeat("b", 128)
	newPeer1 := strings.Repeat("c", 128)
	newPeer2 := strings.Repeat("d", 128)

	inPath := filepath.Join(root, "existing-policy.json")
	initial := ComlinkPolicy{
		Incoming:     false,
		AllowUnknown: false,
		Allowed:      []string{existingPeer},
		Blocked:      []string{blockedPeer},
	}
	rawInit, _ := json.MarshalIndent(initial, "", "  ")
	if err := os.WriteFile(inPath, rawInit, 0o600); err != nil {
		t.Fatal(err)
	}

	// Merge preserving incoming=false and allow_unknown=false, deduplicating existingPeer.
	outPath := filepath.Join(root, "merged-policy.json")
	merged, err := PolicyMerge(inPath, outPath, []string{existingPeer, newPeer1, newPeer2, newPeer1}, false)
	if err != nil {
		t.Fatalf("PolicyMerge failed: %v", err)
	}
	if merged.Incoming || merged.AllowUnknown {
		t.Fatalf("expected incoming=false, allow_unknown=false, got %+v", merged)
	}
	if len(merged.Allowed) != 3 || merged.Allowed[0] != existingPeer || merged.Allowed[1] != newPeer1 || merged.Allowed[2] != newPeer2 {
		t.Fatalf("unexpected merged allowed list: %+v", merged.Allowed)
	}
	if len(merged.Blocked) != 1 || merged.Blocked[0] != blockedPeer {
		t.Fatalf("blocked list was altered: %+v", merged.Blocked)
	}
	st, err := os.Lstat(outPath)
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 merged policy output, got %v %v", st.Mode().Perm(), err)
	}

	// Merge with enableIncoming=true sets incoming=true while NEVER setting allow_unknown=true.
	outIncoming := filepath.Join(root, "merged-incoming.json")
	mergedInc, err := PolicyMerge(inPath, outIncoming, []string{newPeer1}, true)
	if err != nil {
		t.Fatalf("PolicyMerge(enableIncoming=true) failed: %v", err)
	}
	if !mergedInc.Incoming || mergedInc.AllowUnknown {
		t.Fatalf("expected incoming=true and allow_unknown=false, got %+v", mergedInc)
	}

	// Ensure shared temp directory outputs (e.g. /tmp) work without chmod-ing parent directory.
	sharedTmpOut, err := os.CreateTemp("", "policy-merge-test-*.json")
	if err != nil {
		t.Fatal(err)
	}
	sharedTmpPath := sharedTmpOut.Name()
	_ = sharedTmpOut.Close()
	defer os.Remove(sharedTmpPath)
	if _, err := PolicyMerge(inPath, sharedTmpPath, []string{newPeer2}, false); err != nil {
		t.Fatalf("PolicyMerge to shared temp file failed: %v", err)
	}

	// Invalid peer number must be rejected.
	if _, err := PolicyMerge(inPath, "", []string{"too-short"}, false); err == nil {
		t.Fatal("expected invalid peer number to be rejected")
	}
	if _, err := PolicyMerge(inPath, "", []string{strings.Repeat("A", 128)}, false); err == nil {
		t.Fatal("expected uppercase peer number to be rejected")
	}

	// Symlink input or output must be rejected.
	symIn := filepath.Join(root, "sym-in.json")
	if err := os.Symlink(inPath, symIn); err != nil {
		t.Fatal(err)
	}
	if _, err := PolicyMerge(symIn, "", []string{newPeer1}, false); err == nil {
		t.Fatal("expected symlink input to fail")
	}
	symOut := filepath.Join(root, "sym-out.json")
	if err := os.Symlink(outPath, symOut); err != nil {
		t.Fatal(err)
	}
	if _, err := PolicyMerge(inPath, symOut, []string{newPeer1}, false); err == nil {
		t.Fatal("expected symlink output to fail")
	}

	// Original inPath remains untouched.
	afterInitRaw, err := os.ReadFile(inPath)
	if err != nil || string(afterInitRaw) != string(rawInit) {
		t.Fatalf("input policy file was modified")
	}
}
