package comlinkbridge

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge/internal/fedw5"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge/internal/pktw5"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func TestWave5PacketRLEAndBitsetBoundaries(t *testing.T) {
	// Empty & round-trip canonical encoding at byte and multi-byte boundaries.
	for _, n := range []uint64{0, 1, 7, 8, 9, 64, 513} {
		var seqs []uint64
		for i := uint64(0); i < n; i += 3 {
			seqs = append(seqs, 100+i)
		}
		bs, err := EncodeBitsetFromSeqs(100, n, seqs)
		if err != nil {
			t.Fatalf("EncodeBitsetFromSeqs(n=%d): %v", n, err)
		}
		rle, err := EncodeBitsetRLE(bs, n)
		if err != nil {
			t.Fatalf("EncodeBitsetRLE(n=%d): %v", n, err)
		}
		dec, bitCount, err := DecodeBitsetRLE(rle, MaxPacketStreamCount)
		if err != nil {
			t.Fatalf("DecodeBitsetRLE(n=%d): %v", n, err)
		}
		if bitCount != n || !bytes.Equal(dec, bs) {
			t.Fatalf("n=%d mismatch: got count=%d bs=%x want count=%d bs=%x", n, bitCount, dec, n, bs)
		}
	}

	// Exact ef4a68e7 DecodeBitsetRLE rejection & empty rules (header = packetRLEVersion1 | startBit).
	if bs, bc, err := DecodeBitsetRLE([]byte{packetRLEVersion1 | 1, 0x00}, 64); err != nil || bc != 0 || bs != nil {
		t.Fatalf("empty bitCount with startBit=1 must match ef4a68e7 (nil, 0, nil), got (%x, %d, %v)", bs, bc, err)
	}
	badRLE := map[string][]byte{
		"empty":                  {},
		"invalid_version":        {0x04, 0x00},
		"zero_bitcount_nonempty": {packetRLEVersion1, 0x00, 0x01},
		"noncanonical_zero_run":  {packetRLEVersion1, 0x04, 0x00, 0x04},
		"truncated_varint":       {packetRLEVersion1, 0x80},
		"varint_overflow_64bit":  {packetRLEVersion1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02},
		"trailing_bytes":         {packetRLEVersion1, 0x04, 0x04, 0x00},
		"underflow_runs":         {packetRLEVersion1, 0x05, 0x04},
		"overflow_runs":          {packetRLEVersion1, 0x04, 0x05},
	}
	over := make([]byte, 1+binary.MaxVarintLen64)
	over[0] = packetRLEVersion1
	k := binary.PutUvarint(over[1:], 100)
	badRLE["exceeds_max_bits"] = append(over[:1+k], 0x64)

	for name, raw := range badRLE {
		if _, _, err := DecodeBitsetRLE(raw, 64); err == nil {
			t.Errorf("DecodeBitsetRLE(%s) expected error, got nil", name)
		}
	}

	// Range normalization, PacketKindPolicy, and envelope control-byte rejection.
	norm, err := NormalizePacketRanges([]PacketRange{{Start: 10, End: 12}, {Start: 5, End: 8}, {Start: 8, End: 11}})
	if err != nil || len(norm) != 1 || norm[0].Start != 5 || norm[0].End != 12 {
		t.Fatalf("NormalizePacketRanges got (%v, %v), want [{5 12}]", norm, err)
	}
	pol := PacketKindPolicy{AllowedKinds: []PacketKind{PacketKindArtifact}, DeniedKinds: []PacketKind{PacketKindArtifact}}
	if err := pol.Allows(PacketKindArtifact); err == nil {
		t.Fatalf("deny must override allow in PacketKindPolicy")
	}
	if err := (PacketWireEnvelope{NectereOp: OpPacketAck, ProtoVersion: ComlinkProtoV3, StreamID: "s1", Ack: &PacketAck{StreamID: "s1", Error: "bad\x00ctrl"}}).Validate(); err == nil {
		t.Fatalf("control byte in PacketAck error must fail validation")
	}

	// Regression boundary: valid alternating 0x55 bitset with 262,144 runs exceeds pktw5's
	// 128*2048 hex-token buffer and must seamlessly fall back to exact ef4a68e7 RLE parity.
	const highRunBits uint64 = 262144
	altBitset := bytes.Repeat([]byte{0x55}, int(highRunBits/8))
	rle262k, err := EncodeBitsetRLE(altBitset, highRunBits)
	if err != nil {
		t.Fatalf("EncodeBitsetRLE(262144 alternating) unexpected error: %v", err)
	}
	if wantLen := 1 + 3 + int(highRunBits); len(rle262k) != wantLen {
		t.Fatalf("EncodeBitsetRLE(262144 alternating) len=%d, want %d", len(rle262k), wantLen)
	}
	dec262k, bc262k, err := DecodeBitsetRLE(rle262k, MaxPacketStreamCount)
	if err != nil || bc262k != highRunBits || !bytes.Equal(dec262k, altBitset) {
		t.Fatalf("DecodeBitsetRLE(262144 alternating) failed: bc=%d err=%v equal=%v", bc262k, err, bytes.Equal(dec262k, altBitset))
	}
	present262k := make([]uint64, 0, highRunBits/2)
	for seq := uint64(0); seq < highRunBits; seq += 2 {
		present262k = append(present262k, seq)
	}
	haveAuto, err := NewPacketHaveAuto("stream-262k", "swarm-1", 0, highRunBits, present262k)
	if err != nil {
		t.Fatalf("NewPacketHaveAuto(262144 alternating) unexpected error: %v", err)
	}
	if haveAuto.Encoding != BitsetEncodingBitset || !bytes.Equal(haveAuto.Data, altBitset) {
		t.Fatalf("NewPacketHaveAuto(262144 alternating) got encoding=%q len=%d, want bitset len=%d", haveAuto.Encoding, len(haveAuto.Data), len(altBitset))
	}
	// Invalid bitset inputs must still fail closed with ErrInvalidPacketOp.
	if _, err := EncodeBitsetRLE(nil, MaxPacketStreamCount+1); !errors.Is(err, ErrInvalidPacketOp) {
		t.Fatalf("EncodeBitsetRLE(>MaxPacketStreamCount) got %v, want ErrInvalidPacketOp", err)
	}
	if _, err := EncodeBitsetRLE([]byte{0xff}, 3); !errors.Is(err, ErrInvalidPacketOp) {
		t.Fatalf("EncodeBitsetRLE(non-zero padding) got %v, want ErrInvalidPacketOp", err)
	}
	// MaxPacketStreamCount alternating bitset: EncodeBitsetRLE & NewPacketHaveAuto succeed (choosing raw bitset),
	// while NewPacketHaveRLE fails closed because RLE exceeds MaxPacketBitsetBytes (1,048,580 > 1,048,576).
	maxAlt := bytes.Repeat([]byte{0x55}, int(MaxPacketStreamCount/8))
	maxRLE, err := EncodeBitsetRLE(maxAlt, MaxPacketStreamCount)
	if err != nil || len(maxRLE) != int(MaxPacketStreamCount)+4 {
		t.Fatalf("EncodeBitsetRLE(MaxPacketStreamCount alternating) got len=%d err=%v", len(maxRLE), err)
	}
	if _, err := newPacketHaveFromBitset("stream-max-rle", "swarm-1", 0, MaxPacketStreamCount, maxAlt, BitsetEncodingRLE); !errors.Is(err, ErrInvalidPacketOp) {
		t.Fatalf("NewPacketHaveRLE(>MaxPacketBitsetBytes) got %v, want ErrInvalidPacketOp", err)
	}
	if hMaxAuto, err := newPacketHaveFromBitset("stream-max-auto", "swarm-1", 0, MaxPacketStreamCount, maxAlt, BitsetEncodingAuto); err != nil || hMaxAuto.Encoding != BitsetEncodingBitset {
		t.Fatalf("NewPacketHaveAuto(MaxPacketStreamCount alternating) got enc=%q err=%v", hMaxAuto.Encoding, err)
	}
}

func TestWave5FastTailStealAndSchedulerBounds(t *testing.T) {
	initRTT := int64(250 * time.Millisecond)
	now := int64(10 * time.Second)
	disp := int64(9 * time.Second)

	// Fast tail-steal requires candSRTT*2 <= attSRTT across ALL active attempts.
	okAll, err := pktw5.TryCheckFastTailSteal(50, initRTT, 1.5, now, []int64{100, 140}, []int64{disp, disp})
	if err != nil || !okAll {
		t.Fatalf("expected fast tail-steal true when 50*2 <= {100,140}, got (%v, %v)", okAll, err)
	}
	okOneFast, err := pktw5.TryCheckFastTailSteal(50, initRTT, 1.5, now, []int64{99, 500}, []int64{disp, disp})
	if err != nil || okOneFast {
		t.Fatalf("expected fast tail-steal false when one attempt has attSRTT=99 (<100), got (%v, %v)", okOneFast, err)
	}
	okZeroCand, err := pktw5.TryCheckFastTailSteal(0, initRTT, 1.5, now, []int64{500}, []int64{disp})
	if err != nil || okZeroCand {
		t.Fatalf("expected fast tail-steal false when candSRTT=0, got (%v, %v)", okZeroCand, err)
	}
	// RTO respects hedgeFloor = srtt*(mult+0.5) when > srtt+4*rttvar, and srtt+4*rttvar when larger.
	rtoFloor, err := pktw5.TryComputeRtoNs(int64(100*time.Millisecond), int64(20*time.Millisecond), initRTT, 1.5, int64(50*time.Millisecond), int64(2*time.Second))
	if err != nil || rtoFloor != int64(200*time.Millisecond) {
		t.Fatalf("TryComputeRtoNs hedgeFloor got (%v, %v), want 200ms", time.Duration(rtoFloor), err)
	}
	rtoVar, err := pktw5.TryComputeRtoNs(int64(100*time.Millisecond), int64(30*time.Millisecond), initRTT, 1.5, int64(50*time.Millisecond), int64(2*time.Second))
	if err != nil || rtoVar != int64(220*time.Millisecond) {
		t.Fatalf("TryComputeRtoNs srtt+4*rttvar got (%v, %v), want 220ms", time.Duration(rtoVar), err)
	}
	clampedMax, err := pktw5.TryComputeRtoNs(int64(5*time.Second), int64(1*time.Second), initRTT, 1.5, int64(50*time.Millisecond), int64(2*time.Second))
	if err != nil || clampedMax != int64(2*time.Second) {
		t.Fatalf("TryComputeRtoNs max clamp got (%v, %v), want 2s", time.Duration(clampedMax), err)
	}
}

func TestWave5FederationScoringBoundaries(t *testing.T) {
	if got := emaInt64(100, 0); got != 70 {
		t.Fatalf("emaInt64(100,0) = %d, want 70", got)
	}
	if got := emaInt64(-10, -20); got != -13 {
		t.Fatalf("emaInt64(-10,-20) = %d, want -13", got)
	}
	inc := HostCapacity{Load1mMilli: 1000, CPUIdlePct: 120, CPUPressureSomeAvg10Milli: 100, RTTMs: 40, FreeSlots: 3, MemAvailBytes: 8 << 30}
	applyCapacityEMA(&inc, HostCapacity{Load1mMilli: 2000, CPUIdlePct: 100, CPUPressureSomeAvg10Milli: 200, RTTMs: 20, FreeSlots: 99})
	if inc.Load1mMilli != 1700 || inc.CPUIdlePct != 100 || inc.RTTMs != 26 || inc.FreeSlots != 3 {
		t.Fatalf("applyCapacityEMA unexpected result: %+v", inc)
	}
	if !IsHostDegraded(HostCapacity{CPUCores: 4, Load1mMilli: 6001}, false) || IsHostDegraded(HostCapacity{CPUCores: 4, Load1mMilli: 6000}, false) {
		t.Fatalf("IsHostDegraded load threshold mismatch")
	}

	// Oversized custom role (>32 bytes) must preserve exact role match without trapping.
	longRole := strings.Repeat("custom_role_", 4)
	now := time.Now().UTC()
	local := HostCandidate{IsLocal: true, PeerID: "local", Capacity: HostCapacity{CPUCores: 8, FreeSlots: 4, CPUIdlePct: 90, MemTotalBytes: 16 << 30, MemAvailBytes: 12 << 30, RoleHint: longRole, UpdatedAt: now}}
	peer := HostCandidate{PeerID: "peer-1", Online: true, ProtoVersion: ComlinkProtoV2, HelloVerified: true, Allowed: true, Capacity: HostCapacity{CPUCores: 8, FreeSlots: 4, CPUIdlePct: 90, MemTotalBytes: 16 << 30, MemAvailBytes: 12 << 30, RoleHint: "other", UpdatedAt: now}}
	res := ScoreHost(local, []HostCandidate{peer}, TaskProfile{PreferredRole: longRole, TaskKind: strings.Repeat("k", 40), Now: now})
	if res.Winner == nil || res.Winner.PeerID != "local" {
		t.Fatalf("ScoreHost with >32-byte role/kind failed: %+v", res)
	}

	// Sticky hysteresis hold vs release on prefer_mesh.
	pickHold, err := fedw5.TrySelectStickyWinner([]fedw5.CandRankIn{
		{OrigIdx: 0, Score: 400},
		{OrigIdx: 1, IsLocal: true, Score: 401, IsSticky: true},
	}, true, PlacementPolicyAutoResource)
	if err != nil || pickHold.WinnerIdx != 1 || !pickHold.RetainedSticky || pickHold.Switched {
		t.Fatalf("expected sticky hold, got (%+v, %v)", pickHold, err)
	}
	pickRelease, err := fedw5.TrySelectStickyWinner([]fedw5.CandRankIn{
		{OrigIdx: 0, Score: 400},
		{OrigIdx: 1, IsLocal: true, Score: 401, IsSticky: true},
	}, true, PlacementPolicyPreferMesh)
	if err != nil || pickRelease.WinnerIdx != 0 || pickRelease.RetainedSticky || !pickRelease.Switched {
		t.Fatalf("expected sticky release on prefer_mesh, got (%+v, %v)", pickRelease, err)
	}

	if p95 := estimateDurationHistP95Ms(telemetry.DurationHistSnapshot{Count: 20, Buckets: map[string]uint64{"<=5ms": 18, "<=25ms": 2}}); p95 != 25 {
		t.Fatalf("estimateDurationHistP95Ms got %d, want 25", p95)
	}

	// Regression boundary: Int64 overflow traps in fedw5 (huge CPUCores / InboundMax / AvoidPeerCounts)
	// must fall back cleanly to ef4a68e7 behavior instead of panicking.
	hugeCores := math.MaxInt64 / 100
	localHuge := HostCandidate{
		IsLocal: true, PeerID: "local",
		Capacity: HostCapacity{
			CPUCores: hugeCores, FreeSlots: 4, CPUIdlePct: 90, Load1mMilli: 1000,
			MemTotalBytes: 16 << 30, MemAvailBytes: 12 << 30, UpdatedAt: now,
		},
	}
	peerHugeQueue := HostCandidate{
		PeerID: "peer-huge-queue", Online: true, ProtoVersion: ComlinkProtoV2, HelloVerified: true, Allowed: true,
		Capacity: HostCapacity{
			CPUCores: 8, FreeSlots: 4, CPUIdlePct: 90,
			InboundMax: math.MaxInt64, InboundActive: 1,
			MemTotalBytes: 16 << 30, MemAvailBytes: 12 << 30, UpdatedAt: now,
		},
	}
	ovfRes := ScoreHost(localHuge, []HostCandidate{peerHugeQueue}, TaskProfile{
		SpreadBatch:     true,
		MaxQueueFactor:  2,
		AvoidPeerCounts: map[string]int{"local": math.MaxInt64 / 10},
		Now:             now,
	})
	if ovfRes.Winner == nil || ovfRes.Winner.PeerID != "local" {
		t.Fatalf("ScoreHost overflow fallback failed: winner=%+v rejected=%+v err=%q", ovfRes.Winner, ovfRes.Rejected, ovfRes.FailClosedError)
	}
	foundQueueReject := false
	for _, r := range ovfRes.Rejected {
		if r.PeerID == "peer-huge-queue" && r.Reason == "inbound_queue_full" {
			foundQueueReject = true
		}
	}
	if !foundQueueReject {
		t.Fatalf("expected peer-huge-queue to be rejected with inbound_queue_full without panic, got rejected=%+v", ovfRes.Rejected)
	}
}

func TestWave5HostMetricsAndGoWorkBoundaries(t *testing.T) {
	if got := formatGoMinorToolTag("  GO1.24rc1 "); got != "go1.24" {
		t.Fatalf("formatGoMinorToolTag got %q, want go1.24", got)
	}
	if got := formatGoMinorToolTag(strings.Repeat(" ", 140) + "go1.25.0"); got != "go1.25" {
		t.Fatalf("formatGoMinorToolTag fallback got %q, want go1.25", got)
	}
	if !isTwoHexName("0f") || isTwoHexName("0F") || isTwoHexName(strings.Repeat("a", 70)) {
		t.Fatalf("isTwoHexName boundary mismatch")
	}
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	if !metricsTTLExpired(time.Time{}, now, time.Second) ||
		!metricsTTLExpired(now.Add(time.Second), now, time.Second) ||
		!metricsTTLExpired(now.Add(-time.Second), now, time.Second) ||
		metricsTTLExpired(now.Add(-500*time.Millisecond), now, time.Second) {
		t.Fatalf("metricsTTLExpired boundary mismatch")
	}
	if got := mergeRepoFingerprints([]string{" b ", "a", "a"}, []string{"c", ""}, 2); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("mergeRepoFingerprints got %v", got)
	}

	// git_sync_gowork comment stripping, tokenizing, local replace, version compare.
	if got := stripGoModComment(`replace "a//b" => "../c" // tail`); got != `replace "a//b" => "../c" ` {
		t.Fatalf("stripGoModComment got %q", got)
	}
	toks := splitGoModTokens(`"a \"b\"" "" ` + "`c//d`" + ` plain`)
	if len(toks) != 4 || toks[0] != `a "b"` || toks[1] != "" || toks[2] != "c//d" || toks[3] != "plain" {
		t.Fatalf("splitGoModTokens got %#v", toks)
	}
	if !isLocalGoModReplaceTarget(`../foo`) || !isLocalGoModReplaceTarget(`C:\repo`) || isLocalGoModReplaceTarget(`example.com/mod`) {
		t.Fatalf("isLocalGoModReplaceTarget mismatch")
	}
	if compareGoVersions("go1.23rc1", "1.22.9") != 1 || compareGoVersions("1.23", "1.23.0") != 0 || compareGoVersions("99999999999999999999.1", "0.1") != 0 {
		t.Fatalf("compareGoVersions boundary mismatch")
	}
}

func TestWave5GitRefCooldownHalfOpenInvariant(t *testing.T) {
	resetGitRefRemoteCooldownForTest()
	defer resetGitRefRemoteCooldownForTest()

	t0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	entered, dur := recordPeerGitRefFetchFailure("peer-h", t0)
	if !entered || dur != defaultPeerGitRefFailureCooldown {
		t.Fatalf("recordPeerGitRefFetchFailure = (%v, %v)", entered, dur)
	}
	// CRITICAL INVARIANT: isPeerGitRefHealthyAt MUST remain false even AFTER expiry until half-open probe succeeds.
	tExpired := t0.Add(dur + time.Hour)
	if isPeerGitRefHealthyAt("peer-h", tExpired) {
		t.Fatalf("isPeerGitRefHealthyAt must stay false after cooldown expiry until probe succeeds")
	}
	if acquirePeerGitRefProbe("peer-h", "probe-1", t0.Add(time.Minute)) {
		t.Fatalf("probe must be denied inside active cooldown")
	}
	if !acquirePeerGitRefProbe("peer-h", "probe-1", tExpired) {
		t.Fatalf("first half-open probe after expiry must be allowed")
	}
	if acquirePeerGitRefProbe("peer-h", "probe-2", tExpired.Add(time.Minute)) {
		t.Fatalf("second concurrent probe must be denied during probe timeout")
	}
	if notePeerGitRefProbeSuccess("peer-h", "probe-2") {
		t.Fatalf("non-holder probe success must be ignored")
	}
	if !notePeerGitRefProbeSuccess("peer-h", "probe-1") {
		t.Fatalf("holder probe success must clear entry")
	}
	if !isPeerGitRefHealthyAt("peer-h", tExpired.Add(2*time.Minute)) {
		t.Fatalf("peer must be healthy after probe success clears entry")
	}

	// Scoped remote failure & aggregate grace window (excluding local filesystem URL).
	entered, rDur := recordGitRefRemoteFailure("scope-1", "origin", "https://example.com/repo.git", t0)
	if !entered || rDur != defaultGitRefFailureCooldown {
		t.Fatalf("recordGitRefRemoteFailure = (%v, %v)", entered, rDur)
	}
	if isGitRefRemoteHealthyAt("", "origin", t0.Add(rDur+10*time.Second)) {
		t.Fatalf("aggregate remote health must stay false during advertise grace window")
	}
	if !isGitRefRemoteHealthyAt("", "origin", t0.Add(rDur+gitRefAdvertiseGrace)) {
		t.Fatalf("aggregate remote health should recover after advertise grace window")
	}
}
