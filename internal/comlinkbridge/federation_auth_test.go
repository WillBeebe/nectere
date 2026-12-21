package comlinkbridge

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestHostCapacityAuthFieldsJSONAndClone(t *testing.T) {
	// Zero/legacy peer payload omits auth fields and unmarshals with zero AuthCheckedAt.
	rawLegacy, err := json.Marshal(HostCapacity{MaxLocalWorkers: 8, FreeSlots: 6})
	if err != nil {
		t.Fatalf("marshal legacy HostCapacity: %v", err)
	}
	legacyStr := string(rawLegacy)
	for _, field := range []string{"auth_ok", "auth_checked_at", "auth_expires_at"} {
		if strings.Contains(legacyStr, field) {
			t.Fatalf("expected unconfigured HostCapacity JSON to omit %q, got %s", field, legacyStr)
		}
	}

	var decodedLegacy HostCapacity
	if err := json.Unmarshal([]byte(`{"max_local_workers":8,"free_slots":6}`), &decodedLegacy); err != nil {
		t.Fatalf("unmarshal legacy JSON: %v", err)
	}
	if !decodedLegacy.AuthCheckedAt.IsZero() || !decodedLegacy.AuthExpiresAt.IsZero() || decodedLegacy.AuthOK {
		t.Fatalf("legacy unmarshal populated auth fields: %+v", decodedLegacy)
	}

	// Populated auth fields round-trip cleanly through JSON and cloneHostCapacity.
	checkedAt := time.Date(2026, 12, 14, 18, 0, 0, 0, time.UTC)
	expiresAt := checkedAt.Add(20 * time.Minute)
	orig := HostCapacity{
		MaxLocalWorkers: 16,
		FreeSlots:       12,
		UpdatedAt:       checkedAt,
		AuthOK:          true,
		AuthCheckedAt:   checkedAt,
		AuthExpiresAt:   expiresAt,
	}
	cloned := cloneHostCapacity(orig)
	if !cloned.AuthOK || !cloned.AuthCheckedAt.Equal(checkedAt) || !cloned.AuthExpiresAt.Equal(expiresAt) {
		t.Fatalf("cloneHostCapacity dropped auth fields: got %+v", cloned)
	}

	rawPopulated, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("marshal populated HostCapacity: %v", err)
	}
	var decodedPopulated HostCapacity
	if err := json.Unmarshal(rawPopulated, &decodedPopulated); err != nil {
		t.Fatalf("unmarshal populated HostCapacity: %v", err)
	}
	if !decodedPopulated.AuthOK || !decodedPopulated.AuthCheckedAt.Equal(checkedAt) || !decodedPopulated.AuthExpiresAt.Equal(expiresAt) {
		t.Fatalf("round-trip auth mismatch: got %+v", decodedPopulated)
	}
}

func TestDaemonHandlerLocalCapacityAuthProbe(t *testing.T) {
	t.Setenv(EnvComlinkAuthProbeCmd, "")
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)

	fixedNow := time.Date(2026, 12, 14, 18, 30, 0, 0, time.UTC)
	fed := newTestFedBridge(t, nil, mgr, FederationOptions{SelfNumber: syntheticPeerNumber(50)})

	// 1. Unconfigured probe leaves AuthCheckedAt zero (legacy/unchecked mode).
	dhUnconfigured, err := NewInboundDaemonHandler(mgr, fed, InboundDaemonOptions{
		DataDir:                dir,
		DefaultGitDir:          dir,
		CompletionPollInterval: -1,
		Clock:                  func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewInboundDaemonHandler: %v", err)
	}
	t.Cleanup(dhUnconfigured.Close)

	capUnchecked := dhUnconfigured.LocalCapacity()
	if !capUnchecked.AuthCheckedAt.IsZero() || !capUnchecked.AuthExpiresAt.IsZero() || capUnchecked.AuthOK {
		t.Fatalf("unconfigured LocalCapacity should leave auth unchecked, got ok=%v checked=%v expires=%v",
			capUnchecked.AuthOK, capUnchecked.AuthCheckedAt, capUnchecked.AuthExpiresAt)
	}

	// 2. Pluggable AuthProbeFunc populates AuthOK, AuthCheckedAt, and AuthExpiresAt.
	exp := fixedNow.Add(45 * time.Minute)
	dhUnconfigured.SetAuthProbeFunc(func() (bool, time.Time) {
		return true, exp
	})
	capHealthy := dhUnconfigured.LocalCapacity()
	if !capHealthy.AuthOK || !capHealthy.AuthCheckedAt.Equal(fixedNow) || !capHealthy.AuthExpiresAt.Equal(exp) {
		t.Fatalf("configured probe mismatch: ok=%v checked=%v expires=%v",
			capHealthy.AuthOK, capHealthy.AuthCheckedAt, capHealthy.AuthExpiresAt)
	}

	// 3. Probe returning !ok populates AuthCheckedAt with AuthOK=false.
	dhUnconfigured.SetAuthProbeFunc(func() (bool, time.Time) {
		return false, time.Time{}
	})
	capFailed := dhUnconfigured.LocalCapacity()
	if capFailed.AuthOK || !capFailed.AuthCheckedAt.Equal(fixedNow) || !capFailed.AuthExpiresAt.IsZero() {
		t.Fatalf("failed probe mismatch: ok=%v checked=%v expires=%v",
			capFailed.AuthOK, capFailed.AuthCheckedAt, capFailed.AuthExpiresAt)
	}

	// 4. Clearing probe returns to unchecked legacy mode.
	dhUnconfigured.SetAuthProbeFunc(nil)
	capCleared := dhUnconfigured.LocalCapacity()
	if !capCleared.AuthCheckedAt.IsZero() || capCleared.AuthOK {
		t.Fatalf("cleared probe should revert to unchecked, got ok=%v checked=%v", capCleared.AuthOK, capCleared.AuthCheckedAt)
	}
}

func TestDaemonHandlerLocalCapacityEnvAuthProbeCmd(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell script fixture requires unix")
	}

	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)

	fixedNow := time.Date(2026, 12, 14, 19, 0, 0, 0, time.UTC)
	fed := newTestFedBridge(t, nil, mgr, FederationOptions{SelfNumber: syntheticPeerNumber(51)})
	dh, err := NewInboundDaemonHandler(mgr, fed, InboundDaemonOptions{
		DataDir:                dir,
		DefaultGitDir:          dir,
		CompletionPollInterval: -1,
		Clock:                  func() time.Time { return fixedNow },
		AuthProbeTimeout:       150 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewInboundDaemonHandler: %v", err)
	}
	t.Cleanup(dh.Close)

	writeScript := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body+"\n"), 0o700); err != nil {
			t.Fatalf("write script %s: %v", name, err)
		}
		return p
	}

	// JSON output with expires_at and extraneous secret field (must never be relayed).
	wantExp := fixedNow.Add(25 * time.Minute)
	okScript := writeScript("probe_ok.sh", `printf '{"ok":true,"expires_at":"`+wantExp.Format(time.RFC3339)+`","secret_token":"do-not-relay"}'`)
	t.Setenv(EnvComlinkAuthProbeCmd, okScript)
	capOK := dh.LocalCapacity()
	if !capOK.AuthOK || !capOK.AuthCheckedAt.Equal(fixedNow) || !capOK.AuthExpiresAt.Equal(wantExp) {
		t.Fatalf("env JSON probe mismatch: ok=%v checked=%v expires=%v", capOK.AuthOK, capOK.AuthCheckedAt, capOK.AuthExpiresAt)
	}
	rawJSON, err := json.Marshal(capOK)
	if err != nil {
		t.Fatalf("marshal capOK: %v", err)
	}
	if strings.Contains(string(rawJSON), "do-not-relay") || strings.Contains(string(rawJSON), "secret_token") {
		t.Fatalf("HostCapacity leaked probe token bytes: %s", string(rawJSON))
	}

	// Plain empty stdout with exit 0 -> AuthOK=true, zero AuthExpiresAt.
	emptyOKScript := writeScript("probe_empty.sh", `exit 0`)
	t.Setenv(EnvComlinkAuthProbeCmd, emptyOKScript)
	capEmpty := dh.LocalCapacity()
	if !capEmpty.AuthOK || !capEmpty.AuthCheckedAt.Equal(fixedNow) || !capEmpty.AuthExpiresAt.IsZero() {
		t.Fatalf("empty stdout probe mismatch: ok=%v checked=%v expires=%v", capEmpty.AuthOK, capEmpty.AuthCheckedAt, capEmpty.AuthExpiresAt)
	}

	// Non-zero exit code -> fail-closed AuthOK=false with AuthCheckedAt populated.
	failScript := writeScript("probe_fail.sh", `exit 1`)
	t.Setenv(EnvComlinkAuthProbeCmd, failScript)
	capFail := dh.LocalCapacity()
	if capFail.AuthOK || !capFail.AuthCheckedAt.Equal(fixedNow) {
		t.Fatalf("non-zero exit probe should set AuthOK=false and AuthCheckedAt, got ok=%v checked=%v", capFail.AuthOK, capFail.AuthCheckedAt)
	}

	// Timeout -> fail-closed AuthOK=false promptly.
	slowScript := writeScript("probe_slow.sh", `sleep 2`)
	t.Setenv(EnvComlinkAuthProbeCmd, slowScript)
	start := time.Now()
	capTimeout := dh.LocalCapacity()
	if capTimeout.AuthOK || !capTimeout.AuthCheckedAt.Equal(fixedNow) {
		t.Fatalf("timed-out probe should fail closed, got ok=%v checked=%v", capTimeout.AuthOK, capTimeout.AuthCheckedAt)
	}
	if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
		t.Fatalf("auth probe timeout took too long: %v", elapsed)
	}

	// Malformed quoting in env command -> fail-closed without executing a shell.
	t.Setenv(EnvComlinkAuthProbeCmd, `"`+okScript)
	capBadQuote := dh.LocalCapacity()
	if capBadQuote.AuthOK || !capBadQuote.AuthCheckedAt.Equal(fixedNow) {
		t.Fatalf("malformed env cmd should fail closed, got ok=%v checked=%v", capBadQuote.AuthOK, capBadQuote.AuthCheckedAt)
	}
}

func TestSelectionAdvertisedAuthHealthGates(t *testing.T) {
	now := time.Date(2026, 12, 14, 18, 0, 0, 0, time.UTC)

	selectBoth := func(fed *FederationBridge) (string, bool) {
		p1, ok1 := fed.SelectBestRemotePeer(PeerSelectionRequest{Now: now})
		p2, ok2 := fed.SelectBestRemotePeerForTask(swarm.RemotePeerSelectionRequest{Now: now})
		if p1 != p2 || ok1 != ok2 {
			t.Fatalf("SelectBestRemotePeer=(%q,%v) != SelectBestRemotePeerForTask=(%q,%v)", p1, ok1, p2, ok2)
		}
		return p1, ok1
	}

	t.Run("LegacyUncheckedPeerAllowed", func(t *testing.T) {
		fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(100)})
		legacyPeer := syntheticPeerNumber(1)
		seedAutoRoutingCircuit(fed, legacyPeer, "c-legacy", HostCapacity{
			FreeSlots: 16,
			UpdatedAt: now,
			AuthOK:    false, // AuthCheckedAt is zero => legacy/unconfigured peer stays allowed
		})
		got, ok := selectBoth(fed)
		if !ok || got != legacyPeer {
			t.Fatalf("legacy unchecked peer should be allowed, got (%q, %v)", got, ok)
		}
	})

	t.Run("AuthNotOKRejected", func(t *testing.T) {
		fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(100)})
		badPeer := syntheticPeerNumber(1)
		seedAutoRoutingCircuit(fed, badPeer, "c-bad", HostCapacity{
			FreeSlots:     64,
			UpdatedAt:     now,
			AuthOK:        false,
			AuthCheckedAt: now.Add(-5 * time.Second),
			AuthExpiresAt: now.Add(30 * time.Minute),
		})
		if got, ok := selectBoth(fed); ok || got != "" {
			t.Fatalf("!AuthOK peer should be rejected, got (%q, %v)", got, ok)
		}
	})

	t.Run("NearExpiryUnder5mRejectedAndBoundary5mAllowed", func(t *testing.T) {
		fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(100)})
		expiringPeer := syntheticPeerNumber(1)
		seedAutoRoutingCircuit(fed, expiringPeer, "c-exp", HostCapacity{
			FreeSlots:     64,
			UpdatedAt:     now,
			AuthOK:        true,
			AuthCheckedAt: now.Add(-5 * time.Second),
			AuthExpiresAt: now.Add(5*time.Minute - time.Second),
		})
		if got, ok := selectBoth(fed); ok || got != "" {
			t.Fatalf("near-expiry (<5m) peer should be rejected, got (%q, %v)", got, ok)
		}

		// Exact 5m boundary is allowed (!Before(now+5m)).
		boundaryPeer := syntheticPeerNumber(2)
		seedAutoRoutingCircuit(fed, boundaryPeer, "c-boundary", HostCapacity{
			FreeSlots:     8,
			UpdatedAt:     now,
			AuthOK:        true,
			AuthCheckedAt: now.Add(-30 * time.Second), // exact 30s staleness boundary is allowed
			AuthExpiresAt: now.Add(5 * time.Minute),
		})
		got, ok := selectBoth(fed)
		if !ok || got != boundaryPeer {
			t.Fatalf("exact 5m/30s boundary peer should be selected, got (%q, %v)", got, ok)
		}
	})

	t.Run("StaleProbeOver30sRejected", func(t *testing.T) {
		fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(100)})
		stalePeer := syntheticPeerNumber(1)
		seedAutoRoutingCircuit(fed, stalePeer, "c-stale", HostCapacity{
			FreeSlots:     64,
			UpdatedAt:     now, // capacity heartbeat itself is fresh, but auth probe is >30s old
			AuthOK:        true,
			AuthCheckedAt: now.Add(-31 * time.Second),
			AuthExpiresAt: now.Add(30 * time.Minute),
		})
		if got, ok := selectBoth(fed); ok || got != "" {
			t.Fatalf("stale auth probe (>30s) peer should be rejected, got (%q, %v)", got, ok)
		}
	})

	t.Run("HealthyPeerWithoutExpiryAllowedOverUnhealthyHigherScorePeer", func(t *testing.T) {
		fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(100)})
		unhealthyHigh := syntheticPeerNumber(1)
		healthyNoExp := syntheticPeerNumber(2)
		seedAutoRoutingCircuit(fed, unhealthyHigh, "c-hi", HostCapacity{
			FreeSlots:     64,
			CPUCores:      64,
			UpdatedAt:     now,
			AuthOK:        false,
			AuthCheckedAt: now.Add(-2 * time.Second),
		})
		seedAutoRoutingCircuit(fed, healthyNoExp, "c-ok", HostCapacity{
			FreeSlots:     8,
			CPUCores:      8,
			UpdatedAt:     now,
			AuthOK:        true,
			AuthCheckedAt: now.Add(-10 * time.Second),
		})
		got, ok := selectBoth(fed)
		if !ok || got != healthyNoExp {
			t.Fatalf("expected healthy peer %q over unhealthy high-score peer, got (%q, %v)", healthyNoExp, got, ok)
		}
	})
}

func TestPeerAuthBreakerTripBackoffHalfOpenAndReset(t *testing.T) {
	now := time.Date(2026, 12, 14, 18, 0, 0, 0, time.UTC)
	var clkMu sync.Mutex
	curTime := func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clkMu.Lock()
		now = now.Add(d)
		clkMu.Unlock()
	}

	fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(100)})
	fed.SetAuthBreakerClock(curTime)

	peerA := syntheticPeerNumber(1)
	peerB := syntheticPeerNumber(2)
	seedAutoRoutingCircuit(fed, peerA, "c-a", HostCapacity{FreeSlots: 64, CPUCores: 32, UpdatedAt: curTime()})
	seedAutoRoutingCircuit(fed, peerB, "c-b", HostCapacity{FreeSlots: 8, CPUCores: 8, UpdatedAt: curTime()})

	// 1st and 2nd failures do NOT trip.
	fed.RecordPeerAuthFailure(peerA)
	fed.RecordPeerAuthFailure(peerA)
	if fed.PeerAuthQuarantined(peerA) || !fed.AllowPeerAuth(peerA) {
		t.Fatalf("2 failures should not quarantine peerA")
	}
	if got, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{Now: curTime()}); !ok || got != peerA {
		t.Fatalf("expected peerA selectable before 3rd failure, got (%q, %v)", got, ok)
	}

	// A success resets the consecutive failure streak (so 2 more failures still won't trip).
	fed.RecordPeerAuthSuccess(peerA)
	fed.RecordPeerAuthFailure(peerA)
	fed.RecordPeerAuthFailure(peerA)
	if fed.PeerAuthQuarantined(peerA) {
		t.Fatalf("success should have reset consecutive failure count")
	}

	// 3rd consecutive failure trips open quarantine for 60s.
	fed.RecordPeerAuthFailure(peerA)
	if !fed.PeerAuthQuarantined(peerA) || fed.AllowPeerAuth(peerA) {
		t.Fatalf("3rd consecutive failure must quarantine peerA")
	}
	// PeerB remains unaffected and is selected by both selection APIs.
	if fed.PeerAuthQuarantined(peerB) || !fed.AllowPeerAuth(peerB) {
		t.Fatalf("peerB must remain unaffected by peerA quarantine")
	}
	if got, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{Now: curTime()}); !ok || got != peerB {
		t.Fatalf("SelectBestRemotePeer should fall back to peerB, got (%q, %v)", got, ok)
	}
	if got, ok := fed.SelectBestRemotePeerForTask(swarm.RemotePeerSelectionRequest{Now: curTime()}); !ok || got != peerB {
		t.Fatalf("SelectBestRemotePeerForTask should fall back to peerB, got (%q, %v)", got, ok)
	}
	if res := fed.SelectHostForProfile(TaskProfile{PlacementPolicy: PlacementPolicyMeshOnly, Now: curTime()}); res.Winner == nil || res.Winner.PeerID != peerB {
		t.Fatalf("SelectHostForProfile should select peerB when peerA is quarantined, got %+v", res.Winner)
	}

	// Overlapping failure inside the active 60s quarantine window must NOT skip backoff steps.
	advance(10 * time.Second)
	fed.RecordPeerAuthFailure(peerA)

	// Verify exponential backoff progression: 60s -> 120s -> 240s -> 300s (cap) -> 300s (cap).
	// Already 10s elapsed into the initial 60s quarantine: check 59s total is still quarantined.
	advance(49 * time.Second)
	if !fed.PeerAuthQuarantined(peerA) || fed.AllowPeerAuth(peerA) {
		t.Fatalf("peerA must still be quarantined at 59s")
	}
	// Cross 60s -> single half-open probe allowed, fails -> 120s backoff.
	advance(1 * time.Second)
	if fed.PeerAuthQuarantined(peerA) {
		t.Fatalf("peerA should exit open quarantine at 60s")
	}
	if !fed.AllowPeerAuth(peerA) {
		t.Fatalf("first half-open probe at 60s should be admitted")
	}
	if fed.AllowPeerAuth(peerA) || !fed.PeerAuthQuarantined(peerA) {
		t.Fatalf("second concurrent caller during half-open probe must be denied/quarantined")
	}
	fed.RecordPeerAuthFailure(peerA) // re-opens for 120s

	for _, wantDelay := range []time.Duration{
		120 * time.Second,
		240 * time.Second,
		DefaultAuthBreakerMaxDelay, // capped at DefaultAuthBreakerMaxDelay (5m)
		300 * time.Second,          // stays capped at 5m
	} {
		advance(wantDelay - time.Second)
		if !fed.PeerAuthQuarantined(peerA) || fed.AllowPeerAuth(peerA) {
			t.Fatalf("peerA should remain quarantined 1s before %v backoff elapses", wantDelay)
		}
		advance(1 * time.Second)
		if fed.PeerAuthQuarantined(peerA) {
			t.Fatalf("peerA should become eligible for half-open probe after %v", wantDelay)
		}
		if !fed.AllowPeerAuth(peerA) {
			t.Fatalf("expected single half-open probe allowed after %v", wantDelay)
		}
		if fed.AllowPeerAuth(peerA) {
			t.Fatalf("expected competing half-open probe rejected after %v", wantDelay)
		}
		fed.RecordPeerAuthFailure(peerA)
	}

	// After the 5m cooldown elapses, probe succeeds -> complete reset.
	advance(DefaultAuthBreakerMaxDelay)
	if !fed.AllowPeerAuth(peerA) {
		t.Fatalf("expected half-open probe after final 5m cooldown")
	}
	fed.RecordPeerAuthSuccess(peerA)

	if fed.PeerAuthQuarantined(peerA) || !fed.AllowPeerAuth(peerA) || !fed.AllowPeerAuth(peerA) {
		t.Fatalf("RecordPeerAuthSuccess must fully reset peerA to closed state")
	}
	// Refresh peerA capacity timestamp and confirm peerA wins selection again.
	seedAutoRoutingCircuit(fed, peerA, "c-a", HostCapacity{FreeSlots: 64, CPUCores: 32, UpdatedAt: curTime()})
	if got, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{Now: curTime()}); !ok || got != peerA {
		t.Fatalf("peerA should win selection again after reset, got (%q, %v)", got, ok)
	}

	// Next trip requires 3 fresh consecutive failures and restarts at 60s (not 300s).
	fed.RecordPeerAuthFailure(peerA)
	fed.RecordPeerAuthFailure(peerA)
	if fed.PeerAuthQuarantined(peerA) {
		t.Fatalf("2 failures after reset should not trip")
	}
	fed.RecordPeerAuthFailure(peerA)
	if !fed.PeerAuthQuarantined(peerA) {
		t.Fatalf("3rd failure after reset should trip at 60s")
	}
	advance(60 * time.Second)
	if fed.PeerAuthQuarantined(peerA) {
		t.Fatalf("backoff should have reset to 60s after success")
	}
}

func TestPeerAuthBreakerHalfOpenSingleProbeConcurrency(t *testing.T) {
	now := time.Date(2026, 12, 14, 20, 0, 0, 0, time.UTC)
	var clkMu sync.Mutex
	breaker := NewPeerAuthBreaker(func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return now
	})
	peer := syntheticPeerNumber(7)

	breaker.RecordFailure(peer)
	breaker.RecordFailure(peer)
	breaker.RecordFailure(peer)
	if !breaker.IsQuarantined(peer) {
		t.Fatalf("expected peer quarantined after 3 failures")
	}

	clkMu.Lock()
	now = now.Add(DefaultAuthBreakerBaseDelay)
	clkMu.Unlock()

	const workers = 64
	var admitted atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if breaker.Allow(peer) {
				admitted.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := admitted.Load(); got != 1 {
		t.Fatalf("expected exactly 1 half-open probe admitted across %d concurrent callers, got %d", workers, got)
	}
	if !breaker.IsQuarantined(peer) {
		t.Fatalf("peer must report quarantined while single half-open probe is in flight")
	}

	breaker.RecordSuccess(peer)
	var postSuccessAdmitted atomic.Int32
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if breaker.Allow(peer) {
				postSuccessAdmitted.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := postSuccessAdmitted.Load(); got != workers {
		t.Fatalf("expected all %d callers admitted after RecordSuccess, got %d", workers, got)
	}
}

func TestPeerAuthBreakerNilSafety(t *testing.T) {
	var nilBreaker *PeerAuthBreaker
	nilBreaker.RecordFailure("p1")
	nilBreaker.RecordSuccess("p1")
	if !nilBreaker.Allow("p1") || nilBreaker.IsQuarantined("p1") {
		t.Fatalf("nil PeerAuthBreaker must be fail-open and non-panicking")
	}

	var nilSessions *PeerSessions
	nilSessions.RecordPeerAuthFailure("p1")
	nilSessions.RecordPeerAuthSuccess("p1")
	nilSessions.SetAuthBreakerClock(nil)
	if !nilSessions.AllowPeerAuth("p1") || nilSessions.PeerAuthQuarantined("p1") {
		t.Fatalf("nil PeerSessions auth breaker methods must be safe")
	}
}

func TestIsAuthFailureError(t *testing.T) {
	positive := []string{
		"401",
		"403",
		"HTTP 401 Unauthorized",
		"upstream returned status=403 Forbidden",
		"rpc error: code = Unauthenticated desc = missing credentials",
		"auth_expired",
		"AUTH_EXPIRED: refresh required",
		"request failed: expired credentials",
		"credentials expired on remote peer",
		"token expired while refreshing session",
		"authentication failed for endpoint",
		"invalid_token in authorization header",
		"http_401_error",
		"403: access rejected",
		"port 14012 closed; retry returned HTTP 401",
	}
	for _, msg := range positive {
		if !IsAuthFailureError(msg) {
			t.Errorf("IsAuthFailureError(%q) = false, want true", msg)
		}
	}

	negative := []string{
		"",
		"   ",
		"context deadline exceeded",
		"connection refused",
		"HTTP 429 too many requests",
		"HTTP 500 internal server error",
		"HTTP 503 service unavailable",
		"dial tcp 127.0.0.1:14012: connect refused",
		"request latency 403ms exceeded budget",
		"0x401 invalid opcode",
		"commit 401deadbeef not found",
		"open /tmp/file: permission denied",
	}
	for _, msg := range negative {
		if IsAuthFailureError(msg) {
			t.Errorf("IsAuthFailureError(%q) = true, want false", msg)
		}
	}
}
