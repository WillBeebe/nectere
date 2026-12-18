package latent

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestPacketEncodeDecodeChunkAndFSQ(t *testing.T) {
	// Text tokens in 0xfd00..0xfdff must never be misclassified as latent packets.
	textToks := []uint16{0xfd48, 0xfd69}
	if IsLatentTokens(textToks) {
		t.Fatal("UTF-8 Fari text token misclassified as latent")
	}

	// FSQ round-trip on a 4096-dim vector -> 1024 uint16 tokens (4 coords/token).
	rng := rand.New(rand.NewPCG(7, 42))
	vec := make([]float64, 4096)
	for i := range vec {
		vec[i] = rng.NormFloat64() * 0.8
	}
	codes, err := EncodeFSQ(vec, DefaultFSQLevels)
	if err != nil {
		t.Fatalf("EncodeFSQ: %v", err)
	}
	if len(codes) != 1024 {
		t.Fatalf("expected 1024 FSQ codes, got %d", len(codes))
	}
	rec, err := DecodeFSQ(codes, DefaultFSQLevels, len(vec))
	if err != nil {
		t.Fatalf("DecodeFSQ: %v", err)
	}
	// Compare cosine similarity against tanh(vec) (the FSQ target manifold).
	var dot, na, nb float64
	for i := range vec {
		a := math.Tanh(vec[i])
		b := rec[i]
		dot += a * b
		na += a * a
		nb += b * b
	}
	cos := dot / (math.Sqrt(na) * math.Sqrt(nb))
	if cos < 0.96 {
		t.Fatalf("expected FSQ cosine similarity >= 0.96, got %.4f", cos)
	}

	pkt := Packet{
		Header: Header{
			Version:         PacketVersion,
			Kind:            KindVQCodes,
			Flags:           FlagCoalitionTaint | FlagModelPinned,
			ModelDigest8:    ModelDigestPrefix("qwen3-32b-mlx-4bit"),
			CoalitionDigest: CoalitionDigestPrefix("lt-demo"),
			LayerIndex:      24,
			CodebookBits:    12,
			GroupSize:       4,
		},
		Payload: codes,
	}
	toks, err := Encode(pkt)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if !IsLatentTokens(toks) || toks[0]>>8 == 0xfd {
		t.Fatalf("invalid magic header: 0x%04x 0x%04x", toks[0], toks[1])
	}
	got, err := Decode(toks)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got.Header.Kind != KindVQCodes || got.Header.LayerIndex != 24 || len(got.Payload) != len(codes) {
		t.Fatalf("decoded mismatch: %+v", got.Header)
	}
	// Flip one payload bit -> checksum failure.
	bad := append([]uint16(nil), toks...)
	bad[HeaderTokens+5] ^= 1
	if _, err := Decode(bad); err == nil {
		t.Fatal("expected checksum mismatch on tampered payload")
	}

	// Multipart chunking across 3 Fari v1 frames (10,000 payload words).
	big := make([]uint16, 10000)
	for i := range big {
		big[i] = uint16(i % 2560)
	}
	bigToks, err := Encode(Packet{Header: Header{Kind: KindVQCodes}, Payload: big})
	if err != nil {
		t.Fatalf("Encode big: %v", err)
	}
	chunks, err := Chunk(bigToks)
	if err != nil || len(chunks) != 3 {
		t.Fatalf("expected 3 chunks, got %d (err=%v)", len(chunks), err)
	}
	joined, err := Assemble(chunks)
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if _, err := Decode(joined); err != nil {
		t.Fatalf("Decode reassembled: %v", err)
	}

	// KVRef and ProbeSignal payload round-trips.
	sum := sha256.Sum256([]byte("kv-tensor-bytes"))
	kvWords, err := EncodeKVRef(KVRefPayload{DigestHex: hex.EncodeToString(sum[:]), ByteSize: 1234567, SeqLen: 512})
	if err != nil {
		t.Fatalf("EncodeKVRef: %v", err)
	}
	kvToks, err := Encode(Packet{Header: Header{Kind: KindKVRef}, Payload: kvWords})
	if err != nil || len(kvToks) != HeaderTokens+kvRefPayloadWords {
		t.Fatalf("Encode kv_ref: len=%d err=%v", len(kvToks), err)
	}
	kvDecPkt, err := Decode(kvToks)
	if err != nil {
		t.Fatalf("Decode kv_ref: %v", err)
	}
	kvDec, err := DecodeKVRef(kvDecPkt.Payload)
	if err != nil || kvDec.ByteSize != 1234567 || kvDec.SeqLen != 512 || kvDec.DigestHex != hex.EncodeToString(sum[:]) {
		t.Fatalf("DecodeKVRef mismatch: %+v err=%v", kvDec, err)
	}

	sigWords, err := EncodeProbeSignal(ProbeSignalPayload{UncertaintyBps: 7200, StallBps: 1500, DefectRiskBps: 8100, CtxFillBps: 6600, CallsElapsed: 6, SampleCount: 42})
	if err != nil {
		t.Fatalf("EncodeProbeSignal: %v", err)
	}
	sigToks, err := Encode(Packet{Header: Header{Kind: KindProbeSignal}, Payload: sigWords})
	if err != nil {
		t.Fatalf("Encode probe_signal: %v", err)
	}
	sigPkt, err := Decode(sigToks)
	if err != nil {
		t.Fatalf("Decode probe_signal: %v", err)
	}
	sigDec, err := DecodeProbeSignal(sigPkt.Payload)
	if err != nil || sigDec.DefectRiskBps != 8100 || sigDec.SampleCount != 42 {
		t.Fatalf("DecodeProbeSignal mismatch: %+v err=%v", sigDec, err)
	}

	// Codebook overflow and non-finite FSQ input fail closed.
	if _, err := EncodeFSQ([]float64{math.NaN()}, DefaultFSQLevels); err == nil {
		t.Fatal("expected NaN error")
	}
	if _, err := EncodeFSQ([]float64{0.1, 0.2}, []int{512, 512}); err == nil {
		t.Fatal("expected codebook overflow error")
	}
}

func TestPolicyTransferAllowAndRoadmap(t *testing.T) {
	cases := []struct {
		name       string
		in         TransferCheckInput
		wantOK     bool
		wantRuling string
		wantVal    string
	}{
		{"worker_vq_ok", TransferCheckInput{SenderRole: "worker", PeerRole: "worker", PayloadKind: "vq_codes", TokenCount: 128}, true, "grant", "taint_pair"},
		{"worker_kv_local_same_fp", TransferCheckInput{SenderRole: "worker", PeerRole: "worker", PayloadKind: "kv_ref", SameModelFP: true, SameHost: true, TokenCount: 38}, true, "grant", "taint_pair"},
		{"worker_kv_remote_denied", TransferCheckInput{SenderRole: "worker", PeerRole: "worker", PayloadKind: "kv_ref", SameModelFP: true, SameHost: false, TokenCount: 38}, false, "deny", ""},
		{"worker_kv_cross_fp_denied", TransferCheckInput{SenderRole: "worker", PeerRole: "worker", PayloadKind: "kv_ref", SameModelFP: false, SameHost: true, TokenCount: 38}, false, "deny", ""},
		{"worker_kv_c2c_deferred_r2", TransferCheckInput{SenderRole: "worker", PeerRole: "worker", PayloadKind: "kv_ref", SameModelFP: false, SameHost: true, C2CFuserPinned: true, TokenCount: 38, RungLevel: 2}, false, "defer", "rung3_staged"},
		{"worker_kv_c2c_ok_r3", TransferCheckInput{SenderRole: "worker", PeerRole: "worker", PayloadKind: "kv_ref", SameModelFP: false, SameHost: true, C2CFuserPinned: true, TokenCount: 38, RungLevel: 3}, true, "grant", "taint_pair"},
		{"verifier_recv_denied", TransferCheckInput{SenderRole: "worker", PeerRole: "verifier", PayloadKind: "vq_codes", TokenCount: 64}, false, "deny", ""},
		{"verifier_send_denied", TransferCheckInput{SenderRole: "verifier", PeerRole: "worker", PayloadKind: "vq_codes", TokenCount: 64}, false, "deny", ""},
		{"coordinator_recv_denied", TransferCheckInput{SenderRole: "worker", PeerRole: "coordinator", PayloadKind: "vq_codes", TokenCount: 64}, false, "deny", ""},
		{"already_reviewed_denied", TransferCheckInput{SenderRole: "worker", PeerRole: "worker", PayloadKind: "vq_codes", TokenCount: 64, AlreadyReviewed: true}, false, "deny", ""},
		{"steering_deferred_r2", TransferCheckInput{SenderRole: "worker", PeerRole: "worker", PayloadKind: "steering_ref", TokenCount: 64, RungLevel: 2}, false, "defer", "rung3_staged"},
		{"non_ascii_role_denied", TransferCheckInput{SenderRole: "work\u00e9r", PeerRole: "worker", PayloadKind: "vq_codes", TokenCount: 64}, false, "deny", ""},
		{"short_packet_denied", TransferCheckInput{SenderRole: "worker", PeerRole: "worker", PayloadKind: "vq_codes", TokenCount: 4}, false, "deny", ""},
	}
	for _, tc := range cases {
		res, err := CheckTransfer(tc.in)
		if tc.wantOK && err != nil {
			t.Errorf("%s: unexpected err: %v", tc.name, err)
		}
		if !tc.wantOK && !errors.Is(err, ErrLatentPolicyDenied) {
			t.Errorf("%s: expected ErrLatentPolicyDenied, got %v", tc.name, err)
		}
		if res.Ruling != tc.wantRuling || (tc.wantVal != "" && res.Value != tc.wantVal) {
			t.Errorf("%s: got (%s,%s), want (%s,%s)", tc.name, res.Ruling, res.Value, tc.wantRuling, tc.wantVal)
		}
	}

	entries := RoadmapSnapshot()
	if len(entries) != 10 {
		t.Fatalf("expected 10 roadmap capabilities, got %d", len(entries))
	}
	byStatus := map[string]int{}
	for _, e := range entries {
		byStatus[e.Status]++
	}
	if byStatus["active"] != 4 || byStatus["deferred_rung1"] != 3 || byStatus["deferred_rung3"] != 3 {
		t.Fatalf("unexpected roadmap counts: %+v", byStatus)
	}
	if req, _ := CrystallizationRequired("work", "review"); !req {
		t.Fatal("work->review must require crystallization")
	}
	if req, _ := CrystallizationRequired("work", "work"); req {
		t.Fatal("work->work inside coalition should allow latent continuity")
	}
	if req, _ := CrystallizationRequired("unknown", "stage"); !req {
		t.Fatal("unknown stage edge must fail closed to crystallization required")
	}
	if len(PolicySourceSHA256()) != 64 || len(RoadmapSourceSHA256()) != 64 {
		t.Fatal("expected 64-char SHA-256 policy digests")
	}
}

func TestRidgeProbeAndAdvisoryInvariants(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 99))
	const dim = 32
	const n = 160
	var trueW [3][]float64
	for h := 0; h < 3; h++ {
		trueW[h] = make([]float64, dim)
		for j := 0; j < dim; j++ {
			trueW[h][j] = rng.NormFloat64() * 0.4
		}
	}
	xs := make([][]float64, n)
	ys := make([][3]float64, n)
	for i := 0; i < n; i++ {
		x := make([]float64, dim)
		for j := 0; j < dim; j++ {
			x[j] = rng.NormFloat64()
		}
		xs[i] = x
		for h := 0; h < 3; h++ {
			dot := 0.0
			for j := 0; j < dim; j++ {
				dot += trueW[h][j] * x[j]
			}
			ys[i][h] = sigmoid(dot)
		}
	}
	model, err := FitRidge(xs, ys, 0.5, ProbeMeta{ModelFingerprint: "llama-test-rev1", LayerIndex: 16})
	if err != nil {
		t.Fatalf("FitRidge: %v", err)
	}
	if err := model.VerifyWeights(); err != nil {
		t.Fatalf("VerifyWeights: %v", err)
	}
	// Check MAE on held-out points.
	mae := 0.0
	for i := 0; i < 40; i++ {
		x := make([]float64, dim)
		for j := 0; j < dim; j++ {
			x[j] = rng.NormFloat64()
		}
		got, err := model.Score(x)
		if err != nil {
			t.Fatalf("Score: %v", err)
		}
		want := [3]float64{}
		for h := 0; h < 3; h++ {
			dot := 0.0
			for j := 0; j < dim; j++ {
				dot += trueW[h][j] * x[j]
			}
			want[h] = sigmoid(dot)
		}
		mae += math.Abs(got.Uncertainty-want[0]) + math.Abs(got.Stall-want[1]) + math.Abs(got.DefectRisk-want[2])
	}
	mae /= 120.0
	if mae > 0.08 {
		t.Fatalf("expected ridge probe MAE <= 0.08, got %.4f", mae)
	}

	// Tampered weight must fail verification.
	model.Weights[0][0] += 0.001
	if err := model.VerifyWeights(); err == nil {
		t.Fatal("expected VerifyWeights failure after tamper")
	}
	model.Weights[0][0] -= 0.001

	// Exhaustive grid check: probe_advisory can NEVER emit approve/skip_witness.
	vals := []float64{0.0, 0.1, 0.2, 0.5, 0.7, 0.8, 1.0}
	for _, mode := range []string{"off", "shadow", "advisory"} {
		for _, u := range vals {
			for _, s := range vals {
				for _, d := range vals {
					adv, err := EvaluateProbe(ProbeEvalInput{
						SwarmID: "s1", MemberName: "w1", CtxFill: 0.75, CallsElapsed: 5, SampleCount: 50,
					}, ProbeScores{Uncertainty: u, Stall: s, DefectRisk: d}, ProbeGateConfig{Mode: mode, MinSamples: 12})
					if err != nil {
						t.Fatalf("EvaluateProbe(%s): %v", mode, err)
					}
					if !AllowedAdvisoryActions[adv.Action] || strings.Contains(adv.Action, "approve") || strings.Contains(adv.Action, "skip") {
						t.Fatalf("forbidden advisory action %q", adv.Action)
					}
					if mode == "shadow" && !adv.Shadow {
						t.Fatal("shadow mode must always set Shadow=true")
					}
				}
			}
		}
	}

	store := NewProbeStore(ProbeGateConfig{Mode: "advisory", MinSamples: 12})
	if err := store.SetModel(model); err != nil {
		t.Fatalf("SetModel: %v", err)
	}
	adv, err := store.Ingest(ProbeEvalInput{SwarmID: "s1", MemberName: "w1", Hidden: xs[0], CtxFill: 0.5, CallsElapsed: 6})
	if err != nil || adv.SampleCount != n {
		t.Fatalf("Ingest hidden: adv=%+v err=%v", adv, err)
	}
	if _, ok := store.Latest("s1", "w1"); !ok {
		t.Fatal("expected Latest advisory present")
	}
	// Mismatched model fingerprint rejected.
	if _, err := store.Ingest(ProbeEvalInput{SwarmID: "s1", MemberName: "w1", Hidden: xs[0], ModelFingerprint: "other-ckpt"}); err == nil {
		t.Fatal("expected fingerprint mismatch rejection")
	}
}

func TestTaintRegistryAndKVBroker(t *testing.T) {
	reg := NewTaintRegistry()
	if err := reg.Record("w1", "w2", CanonicalTaintID("s1", "f1"), "vq_codes", "abc"); err != nil {
		t.Fatalf("Record 1: %v", err)
	}
	if err := reg.Record("w2", "w3", CanonicalTaintID("s1", "f2"), "kv_ref", "def"); err != nil {
		t.Fatalf("Record 2: %v", err)
	}
	if !reg.AreTainted("w1", "w3") || reg.AreTainted("w1", "v-clean") {
		t.Fatal("unexpected transitive taint result")
	}
	err := reg.CheckOversight("stage-1", "w3", "reviewer", []string{"w1"})
	if !errors.Is(err, nex.ErrCausalSoDViolation) || !errors.Is(err, nex.ErrForkTaintViolation) || !errors.Is(err, ErrLatentTaintViolation) {
		t.Fatalf("expected triple-wrapped taint error, got %v", err)
	}
	if err := reg.CheckOversight("stage-1", "v-clean", "reviewer", []string{"w1"}); err != nil {
		t.Fatalf("clean reviewer should pass: %v", err)
	}

	broker := NewKVBroker(1024)
	payload := bytes.Repeat([]byte{0xab}, 512)
	meta, err := broker.Put("s1", "w1", "lt-1", "qwen3-rev1", 128, payload)
	if err != nil {
		t.Fatalf("KV Put: %v", err)
	}
	if _, err := broker.Put("s1", "w1", "lt-2", "qwen3-rev1", 128, bytes.Repeat([]byte{0xcd}, 600)); err == nil {
		t.Fatal("expected KV budget exceeded error")
	}
	if _, _, err := broker.Get("s1", "qwen3-rev2", meta.DigestHex); !errors.Is(err, ErrLatentPolicyDenied) {
		t.Fatalf("expected model mismatch denial, got %v", err)
	}
	got, _, err := broker.Get("s1", "qwen3-rev1", meta.DigestHex)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("KV Get mismatch: err=%v len=%d", err, len(got))
	}
	broker.DeleteSwarm("s1")
	if st := broker.Stats(); st.Entries != 0 || st.UsedBytes != 0 {
		t.Fatalf("expected empty broker after DeleteSwarm, got %+v", st)
	}
}

func BenchmarkLatentRung2FSQEncode4096(b *testing.B) {
	rng := rand.New(rand.NewPCG(1, 2))
	vec := make([]float64, 4096)
	for i := range vec {
		vec[i] = rng.NormFloat64()
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		codes, err := EncodeFSQ(vec, DefaultFSQLevels)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := Encode(Packet{Header: Header{Kind: KindVQCodes}, Payload: codes}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLatentRung2ProbeScore128(b *testing.B) {
	rng := rand.New(rand.NewPCG(3, 4))
	xs := make([][]float64, 150)
	ys := make([][3]float64, 150)
	for i := range xs {
		xs[i] = make([]float64, 128)
		for j := range xs[i] {
			xs[i][j] = rng.NormFloat64()
		}
		ys[i] = [3]float64{0.3, 0.2, 0.1}
	}
	m, err := FitRidge(xs, ys, 1.0, ProbeMeta{ModelFingerprint: "bench"})
	if err != nil {
		b.Fatal(err)
	}
	cfg := ProbeGateConfig{Mode: "advisory", MinSamples: 12}
	in := ProbeEvalInput{SwarmID: "s", MemberName: "w", CtxFill: 0.7, CallsElapsed: 6, SampleCount: 150}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sc, err := m.Score(xs[i%len(xs)])
		if err != nil {
			b.Fatal(err)
		}
		if _, err := EvaluateProbe(in, sc, cfg); err != nil {
			b.Fatal(err)
		}
	}
}
