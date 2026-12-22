package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/exchange"
)

func initTestHostAndCard(t *testing.T, root, id string, peerChar string, opts runOptions) (cfgPath string, cardFile string, card exchange.PeerCard) {
	t.Helper()
	base := filepath.Join(root, id)
	dataDir := filepath.Join(base, "data")
	var out, errBuf bytes.Buffer
	if err := runCLI(t.Context(), []string{
		"init",
		"--base-dir", base,
		"--machine-id", id,
		"--data-dir", dataDir,
	}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("init %s failed: %v (%s)", id, err, errBuf.String())
	}
	cfgPath = filepath.Join(base, "provider.json")

	num := "m0ther00" + strings.Repeat(peerChar, 120)
	out.Reset()
	if err := runCLI(t.Context(), []string{
		"-config", cfgPath,
		"export-card",
		"--handset-number", num,
		"--data-dir", dataDir,
	}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("export-card %s failed: %v (%s)", id, err, errBuf.String())
	}
	if err := json.Unmarshal(out.Bytes(), &card); err != nil {
		t.Fatalf("decode card %s: %v", id, err)
	}
	cardFile = filepath.Join(root, id+".card.json")
	if err := os.WriteFile(cardFile, out.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return cfgPath, cardFile, card
}

func TestCLIExportBundleAndMultiHostPairWithAsymmetricReciprocity(t *testing.T) {
	root := evalTestTempDir(t)
	opts := testOnboardingOpts(t)

	// Operator A has 4 hosts (a1..a4); Operator B has 1 host (b1).
	cfgA1, cardA1File, cardA1 := initTestHostAndCard(t, root, "op-a-1", "1", opts)
	_, cardA2File, _ := initTestHostAndCard(t, root, "op-a-2", "2", opts)
	_, cardA3File, _ := initTestHostAndCard(t, root, "op-a-3", "3", opts)
	_, cardA4File, _ := initTestHostAndCard(t, root, "op-a-4", "4", opts)
	cfgB1, cardB1File, cardB1 := initTestHostAndCard(t, root, "op-b-1", "b", opts)

	// Export local handset from op-a-1 (--handset-file) + combine 3 other card files into PeerBundle.
	handsetA1 := filepath.Join(root, "handset-a1.json")
	hsRaw, _ := json.Marshal(map[string]any{
		"identity":   map[string]any{"signing": "DO_NOT_LEAK_HANDSET_KEY"},
		"credential": map[string]any{"number": cardA1.Peer},
	})
	if err := os.WriteFile(handsetA1, hsRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	var out, errBuf bytes.Buffer
	bundleOutFile := filepath.Join(root, "operator-a.bundle.json")
	if err := runCLI(t.Context(), []string{
		"-config", cfgA1,
		"export-bundle",
		"--operator", "operator-a",
		"--handset-file", handsetA1,
		"--data-dir", filepath.Join(root, "op-a-1", "data"),
		"--out", bundleOutFile,
		cardA2File, cardA3File, cardA4File,
	}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("export-bundle failed: %v (%s)", err, errBuf.String())
	}
	bundleRaw, err := os.ReadFile(bundleOutFile)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(bundleRaw), "DO_NOT_LEAK_HANDSET_KEY") {
		t.Fatalf("export-bundle leaked private handset key")
	}
	bundle, err := exchange.ParsePeerBundle(bundleRaw)
	if err != nil {
		t.Fatalf("ParsePeerBundle on exported bundle: %v", err)
	}
	if bundle.Operator != "operator-a" || len(bundle.Cards) != 4 {
		t.Fatalf("unexpected exported bundle: %+v", bundle)
	}

	// Also verify export-bundle reading concatenated cards from stdin '-'.
	raw1, _ := os.ReadFile(cardA1File)
	raw2, _ := os.ReadFile(cardA2File)
	stdinStream := append(append([]byte{}, raw1...), raw2...)
	out.Reset()
	if err := runCLI(t.Context(), []string{"export-bundle", "--operator", "stream-op", "-"}, bytes.NewReader(stdinStream), &out, &errBuf, opts); err != nil {
		t.Fatalf("export-bundle stdin stream failed: %v", err)
	}
	streamBundle, err := exchange.ParsePeerBundle(out.Bytes())
	if err != nil || len(streamBundle.Cards) != 2 || streamBundle.Operator != "stream-op" {
		t.Fatalf("unexpected stdin stream bundle: %+v, %v", streamBundle, err)
	}

	// Prepare Operator B's existing Comlink policy backup with an existing allowed and blocked peer.
	existingAllowed := strings.Repeat("x", 128)
	existingBlocked := strings.Repeat("y", 128)
	policyIn := filepath.Join(root, "b-policy-backup.json")
	policyMerged := filepath.Join(root, "b-policy-merged.json")
	polInitRaw, _ := json.MarshalIndent(exchange.ComlinkPolicy{
		Incoming:     false,
		AllowUnknown: false,
		Allowed:      []string{existingAllowed},
		Blocked:      []string{existingBlocked},
	}, "", "  ")
	if err := os.WriteFile(policyIn, polInitRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	// Operator B pairs Operator A's 4-host bundle with asymmetric reciprocity + policy-in/policy-out.
	out.Reset()
	if err := runCLI(t.Context(), []string{
		"-config", cfgB1,
		"pair",
		"--reciprocity-local", "1000",
		"--reciprocity-peer", "100",
		"--resource", "compute",
		"--policy-in", policyIn,
		"--policy-out", policyMerged,
		bundleOutFile,
	}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("pair bundle failed: %v (%s)", err, errBuf.String())
	}
	var pairRes struct {
		Paired       bool                    `json:"paired"`
		Operator     string                  `json:"operator"`
		PairedCount  int                     `json:"paired_count"`
		PeersCount   int                     `json:"peers_count"`
		PartyIDs     []string                `json:"party_ids"`
		PolicyMerged bool                    `json:"policy_merged"`
		PolicyOut    string                  `json:"policy_out"`
		MergedPolicy *exchange.ComlinkPolicy `json:"merged_policy"`
	}
	if err := json.Unmarshal(out.Bytes(), &pairRes); err != nil {
		t.Fatalf("decode pair bundle output: %v", err)
	}
	if !pairRes.Paired || pairRes.Operator != "operator-a" || pairRes.PairedCount != 4 || pairRes.PeersCount != 4 || !pairRes.PolicyMerged || pairRes.PolicyOut != policyMerged {
		t.Fatalf("unexpected pair bundle output: %+v", pairRes)
	}
	reloadedB, err := exchange.Load(cfgB1)
	if err != nil || len(reloadedB.AllPeers()) != 4 {
		t.Fatalf("expected 4 paired peers on host B, got %+v, err=%v", reloadedB.AllPeers(), err)
	}
	for i, pc := range reloadedB.AllPeers() {
		if pc.Reciprocity == nil || pc.Reciprocity.LocalCreditLimit != 1000 || pc.Reciprocity.PeerCreditLimit != 100 || pc.Reciprocity.Resource != "compute" {
			t.Fatalf("peer[%d] reciprocity mismatch: %+v", i, pc.Reciprocity)
		}
	}

	// Verify merged Comlink policy preserved existing entries and never set allow_unknown=true.
	mergedRaw, err := os.ReadFile(policyMerged)
	if err != nil {
		t.Fatal(err)
	}
	mergedPol, err := exchange.ParseComlinkPolicy(mergedRaw)
	if err != nil {
		t.Fatalf("ParseComlinkPolicy: %v", err)
	}
	if mergedPol.AllowUnknown || mergedPol.Incoming || len(mergedPol.Allowed) != 5 || len(mergedPol.Blocked) != 1 || mergedPol.Blocked[0] != existingBlocked {
		t.Fatalf("unexpected merged policy: %+v", mergedPol)
	}

	// Single-card pair with generous lending (peer-credit-limit=0) on op-a-1 -> op-b-1.
	out.Reset()
	if err := runCLI(t.Context(), []string{
		"-config", cfgA1,
		"pair",
		"--reciprocity-local", "100",
		"--reciprocity-peer", "0",
		cardB1File,
	}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("single-card pair with asymmetric reciprocity failed: %v (%s)", err, errBuf.String())
	}
	reloadedA1, err := exchange.Load(cfgA1)
	if err != nil || len(reloadedA1.AllPeers()) != 1 || reloadedA1.AllPeers()[0].Pins.Party.PartyID != cardB1.PartyID {
		t.Fatalf("unexpected op-a-1 peers: %+v, %v", reloadedA1.AllPeers(), err)
	}
	if reloadedA1.AllPeers()[0].Reciprocity == nil || reloadedA1.AllPeers()[0].Reciprocity.LocalCreditLimit != 100 || reloadedA1.AllPeers()[0].Reciprocity.PeerCreditLimit != 0 {
		t.Fatalf("unexpected op-a-1 asymmetric reciprocity: %+v", reloadedA1.AllPeers()[0].Reciprocity)
	}
}

func TestCLIPolicyMergeSubcommand(t *testing.T) {
	root := evalTestTempDir(t)
	opts := testOnboardingOpts(t)

	_, card1File, card1 := initTestHostAndCard(t, root, "pm-1", "1", opts)
	_, card2File, card2 := initTestHostAndCard(t, root, "pm-2", "2", opts)

	bundleFile := filepath.Join(root, "pm.bundle.json")
	var out, errBuf bytes.Buffer
	if err := runCLI(t.Context(), []string{"export-bundle", "--out", bundleFile, card1File, card2File}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("export-bundle failed: %v", err)
	}

	rawNum := strings.Repeat("z", 128)
	existingAllowed := card1.Peer
	blockedNum := strings.Repeat("q", 128)

	inFile := filepath.Join(root, "existing-policy.json")
	outFile := filepath.Join(root, "merged-policy.json")
	initPol, _ := json.MarshalIndent(exchange.ComlinkPolicy{
		Incoming:     false,
		AllowUnknown: false,
		Allowed:      []string{existingAllowed},
		Blocked:      []string{blockedNum},
	}, "", "  ")
	if err := os.WriteFile(inFile, initPol, 0o600); err != nil {
		t.Fatal(err)
	}

	out.Reset()
	if err := runCLI(t.Context(), []string{
		"policy-merge",
		"--in", inFile,
		"--out", outFile,
		"--incoming",
		"--add", rawNum,
		"--add", bundleFile,
	}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("policy-merge failed: %v (%s)", err, errBuf.String())
	}

	mergedRaw, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatal(err)
	}
	pol, err := exchange.ParseComlinkPolicy(mergedRaw)
	if err != nil {
		t.Fatalf("ParseComlinkPolicy: %v", err)
	}
	if !pol.Incoming || pol.AllowUnknown {
		t.Fatalf("expected incoming=true and allow_unknown=false, got %+v", pol)
	}
	if len(pol.Allowed) != 3 || pol.Allowed[0] != existingAllowed || pol.Allowed[1] != rawNum || pol.Allowed[2] != card2.Peer {
		t.Fatalf("unexpected deduplicated allowed list: %+v", pol.Allowed)
	}
	if len(pol.Blocked) != 1 || pol.Blocked[0] != blockedNum {
		t.Fatalf("blocked list modified: %+v", pol.Blocked)
	}
}

func TestCLIBundleAndPolicySecurityRejections(t *testing.T) {
	root := evalTestTempDir(t)
	opts := testOnboardingOpts(t)

	cfgA, cardAFile, _ := initTestHostAndCard(t, root, "sec-a", "a", opts)
	_, cardBFile, _ := initTestHostAndCard(t, root, "sec-b", "b", opts)

	var out, errBuf bytes.Buffer

	// Private-key field in card/bundle rejected by export-bundle, pair, and policy-merge.
	var badMap map[string]any
	rawB, _ := os.ReadFile(cardBFile)
	_ = json.Unmarshal(rawB, &badMap)
	badMap["private_key"] = "SECRET_LEAK"
	badCardFile := filepath.Join(root, "bad-secret.card.json")
	badRaw, _ := json.Marshal(badMap)
	if err := os.WriteFile(badCardFile, badRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := runCLI(t.Context(), []string{"export-bundle", badCardFile}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("export-bundle accepted private_key field")
	}
	if err := runCLI(t.Context(), []string{"-config", cfgA, "pair", badCardFile}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("pair accepted private_key field")
	}

	polIn := filepath.Join(root, "pol.json")
	_ = os.WriteFile(polIn, []byte(`{"incoming":false,"allow_unknown":false,"allowed":[],"blocked":[]}`), 0o600)
	polOut := filepath.Join(root, "pol.out.json")
	if err := runCLI(t.Context(), []string{"policy-merge", "--in", polIn, "--out", polOut, "--add", badCardFile}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("policy-merge accepted card with private_key field")
	}

	// Self bundle pair fails cleanly without mutating provider.json.
	selfBundleFile := filepath.Join(root, "self-bundle.json")
	if err := runCLI(t.Context(), []string{"export-bundle", "--out", selfBundleFile, cardBFile, cardAFile}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("export-bundle failed: %v", err)
	}
	if err := runCLI(t.Context(), []string{"-config", cfgA, "pair", selfBundleFile}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("expected pair with self-containing bundle to fail")
	}
	reloadedA, err := exchange.Load(cfgA)
	if err != nil || len(reloadedA.AllPeers()) != 0 {
		t.Fatalf("failed self-bundle mutated peers: %+v, %v", reloadedA.AllPeers(), err)
	}

	// Symlink rejected across export-bundle, pair, and policy-merge.
	symCard := filepath.Join(root, "sym.card.json")
	_ = os.Symlink(cardBFile, symCard)
	if err := runCLI(t.Context(), []string{"export-bundle", symCard}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("export-bundle accepted symlink")
	}
	if err := runCLI(t.Context(), []string{"-config", cfgA, "pair", symCard}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("pair accepted symlink")
	}
	if err := runCLI(t.Context(), []string{"policy-merge", "--in", polIn, "--out", polOut, "--add", symCard}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("policy-merge accepted symlink --add")
	}

	// Mismatched --policy-in without --policy-out or conflicting reciprocity aliases must fail.
	if err := runCLI(t.Context(), []string{"-config", cfgA, "pair", "--policy-in", polIn, cardBFile}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("pair accepted --policy-in without --policy-out")
	}
	if err := runCLI(t.Context(), []string{"-config", cfgA, "pair", "--local-credit-limit", "10", "--reciprocity-local", "20", cardBFile}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("pair accepted conflicting --local-credit-limit and --reciprocity-local")
	}
}
