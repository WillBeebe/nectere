package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	evapply "github.com/WillBeebe/eventum/adapter/vestigium/apply"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/trigger"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/vestigium"
)

type seededProvDBSnapshot struct {
	rawBytes  []byte
	sha256Hex string
	modTime   time.Time
}

func seedPrimaryProvenanceDB(t *testing.T, dbPath string, clk contract.Clock) seededProvDBSnapshot {
	t.Helper()
	st, err := evapply.OpenSQLite(context.Background(), dbPath, evapply.SQLiteOptions{Clock: clk})
	if err != nil {
		t.Fatalf("seed OpenSQLite(%s): %v", dbPath, err)
	}
	if err := st.UpsertObservation(context.Background(), defaultProvenanceNamespace, "swm-seed", 1, contract.ClaimView{
		ID:             "claim-seed",
		Revision:       1,
		EvidenceSHA256: contract.Digest(vestigium.DigestString("seed-v1")),
		Statement:      "seed",
		Author:         "nectere/nexum",
	}, clk.Now()); err != nil {
		_ = st.Close()
		t.Fatalf("seed UpsertObservation: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("seed Close: %v", err)
	}
	for _, sc := range []string{dbPath + "-wal", dbPath + "-shm"} {
		if _, err := os.Stat(sc); !os.IsNotExist(err) {
			t.Fatalf("expected closed sidecar %s absent, err=%v", sc, err)
		}
	}
	raw, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return seededProvDBSnapshot{rawBytes: raw, sha256Hex: hex.EncodeToString(sum[:]), modTime: fi.ModTime()}
}

func assertProvDBUnchanged(t *testing.T, dbPath string, want seededProvDBSnapshot) {
	t.Helper()
	for _, sc := range []string{dbPath + "-wal", dbPath + "-shm"} {
		if _, err := os.Stat(sc); !os.IsNotExist(err) {
			t.Fatalf("sidecar %s must not be created on rejected open (err=%v)", sc, err)
		}
	}
	fi, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if !fi.ModTime().Equal(want.modTime) {
		t.Fatalf("DB %s mtime changed from %s to %s on rejected open", dbPath, want.modTime, fi.ModTime())
	}
	raw, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != want.sha256Hex || !bytes.Equal(raw, want.rawBytes) {
		t.Fatalf("DB %s bytes modified on rejected open", dbPath)
	}
}

type pathAwareWakePort struct {
	trigger.WakePort
	path string
}

func (p *pathAwareWakePort) DBPath() string { return p.path }

// TestEventumProvenanceDBIsolation_RejectsAllAliasesBeforeOpen verifies strict pre-open
// DB isolation across all active and reserved DB roles (legacy review, legacy provenance,
// shadow, host, wake) covering normalized/relative/unclean paths, canonicalized ancestor
// symlinks, leaf/sidecar/dangling symlinks, hardlinks (os.SameFile), implicit default
// collisions in both directions, -wal/-shm sidecars, URIs, directories, cross-reconciler
// validation, and self-store guards.
func TestEventumProvenanceDBIsolation_RejectsAllAliasesBeforeOpen(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 4, 50, 0, 0, time.UTC)
	clk := newWakeTestClock(t0)

	t.Run("exact_unclean_relative_and_implicit_defaults", func(t *testing.T) {
		dir := t.TempDir()
		primDB := filepath.Join(dir, "eventum", "provenance_recheck.db")
		seed := seedPrimaryProvenanceDB(t, primDB, clk)
		hostDB := filepath.Join(dir, "eventum", "p_host.db")
		wakeDB := filepath.Join(dir, "eventum", "p_wake.db")

		for _, tc := range []struct {
			name string
			cfg  eventumProvenanceConfig
		}{
			{
				name: "shadow_equals_primary",
				cfg: eventumProvenanceConfig{
					DataDir: dir, DBPath: primDB, Clock: clk, Mode: eventumProvenanceModeShadow,
					Wake: &eventumProvenanceWakeOptions{ShadowDBPath: primDB, HostDBPath: hostDB, WakeDBPath: wakeDB},
				},
			},
			{
				name: "host_equals_primary_unclean_dotdot",
				cfg: eventumProvenanceConfig{
					DataDir: dir, DBPath: primDB, Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
					Wake: &eventumProvenanceWakeOptions{HostDBPath: filepath.Join(dir, "eventum", "sub", "..", "provenance_recheck.db"), WakeDBPath: wakeDB},
				},
			},
			{
				name: "wake_equals_host",
				cfg: eventumProvenanceConfig{
					DataDir: dir, DBPath: primDB, Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
					Wake: &eventumProvenanceWakeOptions{HostDBPath: hostDB, WakeDBPath: hostDB},
				},
			},
			{
				name: "implicit_default_primary_vs_explicit_host",
				cfg: eventumProvenanceConfig{
					DataDir: dir, Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
					Wake: &eventumProvenanceWakeOptions{HostDBPath: primDB},
				},
			},
			{
				name: "explicit_primary_vs_implicit_default_shadow",
				cfg: eventumProvenanceConfig{
					DataDir: dir, DBPath: filepath.Join(dir, "eventum", "provenance_shadow.db"), Clock: clk, Mode: eventumProvenanceModeShadow,
				},
			},
			{
				name: "scheduler_plus_shadow_shared_explicit_host",
				cfg: eventumProvenanceConfig{
					DataDir: dir, DBPath: primDB, Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
					Wake: &eventumProvenanceWakeOptions{EnableShadow: true, HostDBPath: hostDB, WakeDBPath: wakeDB},
				},
			},
			{
				name: "cross_role_provenance_host_hits_reserved_review_default",
				cfg: eventumProvenanceConfig{
					DataDir: dir, Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
					Wake: &eventumProvenanceWakeOptions{HostDBPath: filepath.Join(dir, "eventum", "reviewwatch.db")},
				},
			},
			{
				name: "cross_role_provenance_wake_hits_reserved_review_host_default",
				cfg: eventumProvenanceConfig{
					DataDir: dir, Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
					Wake: &eventumProvenanceWakeOptions{WakeDBPath: filepath.Join(dir, "eventum", "review_host.db")},
				},
			},
			{
				name: "cross_role_legacy_provenance_hits_reserved_review_default",
				cfg: eventumProvenanceConfig{
					DataDir: dir, DBPath: filepath.Join(dir, "eventum", "reviewwatch.db"), Clock: clk,
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := newEventumProvenanceReconciler(tc.cfg); err == nil {
					t.Fatalf("%s: expected DB isolation rejection", tc.name)
				}
				assertPathsAbsent(t, hostDB, wakeDB, filepath.Join(dir, "eventum", "provenance_host.db"), filepath.Join(dir, "eventum", "provenance_wake.db"), filepath.Join(dir, "eventum", "provenance_shadow.db"))
				assertProvDBUnchanged(t, primDB, seed)
			})
		}

		// Reverse cross-role: review reconciler hitting reserved provenance default.
		memPort := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{Clock: clk, SourceID: "rev-iso"})
		if _, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: dir, Port: memPort, Clock: clk, Mode: eventumReviewModeShadow,
			Wake: &eventumReviewWakeOptions{ShadowDBPath: primDB},
		}); err == nil {
			t.Fatal("expected review shadow hitting provenance_recheck.db to be rejected")
		}
		assertProvDBUnchanged(t, primDB, seed)

		// Relative vs absolute alias.
		relDir := filepath.Join(dir, "rel")
		if err := os.MkdirAll(relDir, 0o755); err != nil {
			t.Fatal(err)
		}
		relDB := filepath.Join(relDir, "prov.db")
		relSeed := seedPrimaryProvenanceDB(t, relDB, clk)
		t.Chdir(relDir)
		if _, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DBPath: "prov.db", Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{HostDBPath: "./prov.db", WakeDBPath: filepath.Join(relDir, "w.db")},
		}); err == nil {
			t.Fatal("expected relative ./prov.db alias rejected")
		}
		assertPathsAbsent(t, filepath.Join(relDir, "w.db"))
		assertProvDBUnchanged(t, relDB, relSeed)
	})

	t.Run("hardlinks_symlinks_ancestors_sidecars_uris_and_dirs", func(t *testing.T) {
		dir := t.TempDir()
		realSub := filepath.Join(dir, "real")
		if err := os.MkdirAll(realSub, 0o755); err != nil {
			t.Fatal(err)
		}
		linkSub := filepath.Join(dir, "link")
		if err := os.Symlink(realSub, linkSub); err != nil {
			t.Fatal(err)
		}
		primDB := filepath.Join(realSub, "nested", "provenance.db")
		seed := seedPrimaryProvenanceDB(t, primDB, clk)
		hostDB := filepath.Join(dir, "h.db")
		wakeDB := filepath.Join(dir, "w.db")

		hardlinkDB := filepath.Join(dir, "hardlink.db")
		if err := os.Link(primDB, hardlinkDB); err != nil {
			t.Fatal(err)
		}
		leafLink := filepath.Join(dir, "leaf_link.db")
		if err := os.Symlink(primDB, leafLink); err != nil {
			t.Fatal(err)
		}
		danglingLink := filepath.Join(dir, "dangling_link.db")
		if err := os.Symlink(filepath.Join(dir, "nonexistent.db"), danglingLink); err != nil {
			t.Fatal(err)
		}
		asDir := filepath.Join(dir, "is_a_dir.db")
		if err := os.MkdirAll(asDir, 0o755); err != nil {
			t.Fatal(err)
		}

		// Sidecar symlink & sidecar hardlink.
		walTarget := filepath.Join(dir, "wal_target")
		if err := os.WriteFile(walTarget, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		symlinkWalHost := filepath.Join(dir, "symwal.db")
		if err := os.Symlink(walTarget, symlinkWalHost+"-wal"); err != nil {
			t.Fatal(err)
		}
		hardlinkShmHost := filepath.Join(dir, "hlshm.db")
		hardlinkShmWake := filepath.Join(dir, "hlshm_wake.db")
		if err := os.Link(walTarget, hardlinkShmHost+"-shm"); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(walTarget, hardlinkShmWake+"-shm"); err != nil {
			t.Fatal(err)
		}

		badHosts := []string{
			hardlinkDB,
			leafLink,
			danglingLink,
			asDir,
			asDir + "/",
			symlinkWalHost,
			filepath.Join(linkSub, "nested", "provenance.db"),
			primDB + "-wal",
			primDB + "-shm",
			"file:" + primDB,
			"FILE://" + primDB,
			primDB + "?cache=shared",
			":memory:",
			filepath.Join(dir, "bad\x00.db"),
		}
		for _, bad := range badHosts {
			if _, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
				DBPath: primDB, Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
				Wake: &eventumProvenanceWakeOptions{HostDBPath: bad, WakeDBPath: wakeDB},
			}); err == nil {
				t.Fatalf("expected bad host DB path %q to be rejected", bad)
			}
			assertPathsAbsent(t, wakeDB)
			assertProvDBUnchanged(t, primDB, seed)
		}

		// Hardlinked -shm sidecars between host and wake rejected.
		if _, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DBPath: primDB, Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{HostDBPath: hardlinkShmHost, WakeDBPath: hardlinkShmWake},
		}); err == nil {
			t.Fatal("expected hardlinked -shm sidecar collision rejected")
		}
		assertProvDBUnchanged(t, primDB, seed)

		// Uncreated subpath under symlinked ancestor rejected without creating directory.
		uncreatedReal := filepath.Join(realSub, "uncreated", "p.db")
		uncreatedLink := filepath.Join(linkSub, "uncreated", "p.db")
		if _, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DBPath: uncreatedReal, Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{HostDBPath: uncreatedLink, WakeDBPath: wakeDB},
		}); err == nil {
			t.Fatal("expected symlinked ancestor uncreated subpath alias rejected")
		}
		assertPathsAbsent(t, filepath.Join(realSub, "uncreated"), wakeDB)

		// Explicit WakeDBPath or path-aware WakePort colliding with primary DB rejected.
		wp := openTestProvWakePort(t, ctx, filepath.Join(dir, "real_shared_wake.db"), defaultProvenanceNamespace, "iso", clk, []string{"provenance."})
		defer wp.Close()
		if _, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DBPath: primDB, Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{WakePort: wp, WakeDBPath: primDB, HostDBPath: hostDB},
		}); err == nil {
			t.Fatal("expected explicit WakeDBPath colliding with primary DB rejected even with WakePort")
		}
		if _, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DBPath: primDB, Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{WakePort: &pathAwareWakePort{WakePort: wp, path: primDB}, HostDBPath: hostDB},
		}); err == nil {
			t.Fatal("expected injected path-aware WakePort colliding with primary DB rejected")
		}
		assertPathsAbsent(t, hostDB)
		assertProvDBUnchanged(t, primDB, seed)

		// validateEventumAllDBIsolation across custom review & provenance paths outside DataDir.
		memPort := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{Clock: clk, SourceID: "all-iso"})
		revCfg := &eventumReviewConfig{
			DBPath: filepath.Join(dir, "custom_rev.db"), Port: memPort, Clock: clk, Mode: eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{HostDBPath: filepath.Join(dir, "custom_rev_host.db"), WakeDBPath: filepath.Join(dir, "custom_shared_bad.db")},
		}
		provCfg := &eventumProvenanceConfig{
			DBPath: primDB, Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
			Wake: &eventumProvenanceWakeOptions{HostDBPath: filepath.Join(dir, "custom_prov_host.db"), WakeDBPath: filepath.Join(dir, "custom_shared_bad.db")},
		}
		if err := validateEventumAllDBIsolation(revCfg, provCfg); err == nil {
			t.Fatal("expected validateEventumAllDBIsolation to reject shared custom WakeDBPath")
		}
		// Sharing an injected path-aware WakePort (with distinct DBs elsewhere) is allowed.
		sharedWP := &pathAwareWakePort{WakePort: wp, path: filepath.Join(dir, "real_shared_wake.db")}
		revCfg.Wake.WakeDBPath = ""
		revCfg.Wake.WakePort = sharedWP
		provCfg.Wake.WakeDBPath = ""
		provCfg.Wake.WakePort = sharedWP
		if err := validateEventumAllDBIsolation(revCfg, provCfg); err != nil {
			t.Fatalf("expected shared injected WakePort with distinct host/domain DBs to pass, got %v", err)
		}
	})

	t.Run("self_store_and_shadow_parity_guards", func(t *testing.T) {
		clk, fix, graphPath, _, downID, _ := setupStaleProvenanceWakeFixture(t, t0)
		dbPath := filepath.Join(fix.dir, "eventum", "provenance_recheck.db")
		st1, err := evapply.OpenSQLite(ctx, dbPath, evapply.SQLiteOptions{Clock: clk})
		if err != nil {
			t.Fatal(err)
		}
		defer st1.Close()
		if _, err := CompareProvenanceStores(ctx, st1, st1, defaultProvenanceNamespace, fix.swarmID, nil); err == nil {
			t.Fatal("expected CompareProvenanceStores to reject identical store pointers")
		}
		st2, err := evapply.OpenSQLite(ctx, dbPath, evapply.SQLiteOptions{Clock: clk})
		if err != nil {
			t.Fatal(err)
		}
		defer st2.Close()
		if _, err := CompareProvenanceStores(ctx, st1, st2, defaultProvenanceNamespace, fix.swarmID, nil); err == nil || !strings.Contains(err.Error(), "isolated") {
			t.Fatalf("expected CompareProvenanceStores to reject distinct handles to same DB path, got %v", err)
		}
		_ = st1.Close()
		_ = st2.Close()

		// Shadow mode: read-only, no actuator, zero graph mutation, parity matches primary.
		rec, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: fix.dir, Clock: clk, SwarmMgr: fix.mgr, Mode: eventumProvenanceModeShadow,
			AutoVerify: func(_ context.Context, _ string, _ swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
				return provenanceAutoVerifyResult{}, nil
			},
		})
		if err != nil {
			t.Fatalf("newEventumProvenanceReconciler(shadow): %v", err)
		}
		defer rec.Stop()
		if rec.shadow == nil || rec.wakeBridge != nil {
			t.Fatalf("expected shadow runner only in shadow mode, got shadow=%v wake=%v", rec.shadow != nil, rec.wakeBridge != nil)
		}
		if _, err := rec.ReconcileLegacySwarm(ctx, fix.swarmID); err != nil {
			t.Fatalf("legacy reconcile in shadow mode: %v", err)
		}
		_, parity, err := rec.ReconcileShadow(ctx, fix.swarmID)
		if err != nil || !parity.Matched || parity.ShadowActuatorCalls != 0 || parity.ShadowClaims != 2 {
			t.Fatalf("shadow parity mismatch: parity=%+v err=%v", parity, err)
		}
		g, _ := vestigium.Load(graphPath)
		c, _ := g.Get(downID)
		if c.Revision != 1 || !c.Stale {
			t.Fatalf("shadow mode must not mutate vestigium.json: rev=%d stale=%t", c.Revision, c.Stale)
		}

		// Shadow parity detects divergence when primary advances without shadow catching up.
		if err := rec.store.UpsertObservation(ctx, defaultProvenanceNamespace, sanitizeProvenanceGraphID(fix.swarmID), 1, contract.ClaimView{
			ID:             "claim-diverged",
			Revision:       1,
			EvidenceSHA256: contract.Digest(vestigium.DigestString("div-v1")),
		}, clk.Now()); err != nil {
			t.Fatal(err)
		}
		divParity, err := CompareProvenanceStores(ctx, rec.store, rec.shadow.store, defaultProvenanceNamespace, fix.swarmID, rec.metrics)
		if err != nil || divParity.Matched || len(divParity.Mismatches) == 0 {
			t.Fatalf("expected shadow parity divergence detected, got parity=%+v err=%v", divParity, err)
		}

		// Dangling reserved peer symlink pointing at provenance_recheck.db is rejected before open.
		dangDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dangDir, "eventum"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(dangDir, "eventum", "provenance_recheck.db"), filepath.Join(dangDir, "eventum", "reviewwatch.db")); err != nil {
			t.Fatal(err)
		}
		if _, err := newEventumProvenanceReconciler(eventumProvenanceConfig{
			DataDir: dangDir, Clock: clk, Mode: eventumProvenanceModeEventumScheduler,
		}); err == nil {
			t.Fatal("expected dangling reserved reviewwatch.db symlink targeting provenance_recheck.db rejected")
		}
		assertPathsAbsent(t, filepath.Join(dangDir, "eventum", "provenance_recheck.db"), filepath.Join(dangDir, "eventum", "provenance_host.db"), filepath.Join(dangDir, "eventum", "provenance_wake.db"))
	})
}
