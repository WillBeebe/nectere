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
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
)

type seededLegacySnapshot struct {
	rawBytes  []byte
	sha256Hex string
	modTime   time.Time
	cursor    evnectere.ReviewCursor
	swarmID   string
	obsCount  int
	decCount  int
}

func seedLegacyReviewWatchDB(t *testing.T, dbPath string, clk contract.Clock) seededLegacySnapshot {
	t.Helper()
	ctx := context.Background()
	store, err := reviewwatch.OpenSQLite(ctx, dbPath, reviewwatch.SQLiteOptions{Clock: clk})
	if err != nil {
		t.Fatalf("seed legacy OpenSQLite(%s): %v", dbPath, err)
	}
	memPort := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{
		Clock:    clk,
		SourceID: "src-legacy-seed",
	})
	swarmID := "swm-legacy-intact"
	if _, err := memPort.RecordEvent(newWakeReviewEvent("src-legacy-seed", swarmID, "task-seed", "slot-seed", 1, 1,
		evnectere.EventSlotOpened, evnectere.SlotPending, clk.Now(), "rev-seed", "asg-seed", nil, false)); err != nil {
		_ = store.Close()
		t.Fatalf("RecordEvent 1: %v", err)
	}
	vOK := &evnectere.ReviewVerdict{
		VerdictID:      "vrd-seed",
		Decision:       evnectere.VerdictApprove,
		Approve:        true,
		SlotID:         "slot-seed",
		Epoch:          1,
		AssignmentID:   "asg-seed",
		Reviewer:       evnectere.ReviewerIdentity{MemberName: "rev-seed", Eligible: true, Active: true},
		ArtifactDigest: shortHexDigest("art|"+swarmID+"|task-seed", 64),
		IssuedAt:       clk.Now().Add(time.Second),
	}
	if _, err := memPort.RecordEvent(newWakeReviewEvent("src-legacy-seed", swarmID, "task-seed", "slot-seed", 2, 1,
		evnectere.EventVerdictRecorded, evnectere.SlotFilled, clk.Now().Add(time.Second), "rev-seed", "asg-seed", vOK, false)); err != nil {
		_ = store.Close()
		t.Fatalf("RecordEvent 2: %v", err)
	}
	rec, err := reviewwatch.NewReconciler(reviewwatch.Config{
		Clock: clk,
		Store: store,
		Port:  memPort,
	})
	if err != nil {
		_ = store.Close()
		t.Fatalf("seed NewReconciler: %v", err)
	}
	scope := evnectere.ReviewScope{SwarmID: swarmID, CallerPrincipal: defaultEventumReviewPrincipal}
	if _, err := rec.ReconcileScope(ctx, scope); err != nil {
		_ = store.Close()
		t.Fatalf("seed ReconcileScope: %v", err)
	}
	obs, err := store.ListObligations(ctx, swarmID)
	if err != nil {
		_ = store.Close()
		t.Fatalf("seed ListObligations: %v", err)
	}
	decs, err := store.ListDecisionLogs(ctx, swarmID)
	if err != nil {
		_ = store.Close()
		t.Fatalf("seed ListDecisionLogs: %v", err)
	}
	cur, ok, err := store.LoadCursor(ctx, reviewwatch.ScopeKey(scope))
	if err != nil || !ok {
		_ = store.Close()
		t.Fatalf("seed LoadCursor: ok=%t err=%v", ok, err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("seed Close: %v", err)
	}
	for _, sidecar := range []string{dbPath + "-wal", dbPath + "-shm"} {
		if _, err := os.Stat(sidecar); !os.IsNotExist(err) {
			t.Fatalf("expected closed seeded DB sidecar %s absent, stat err=%v", sidecar, err)
		}
	}
	raw, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", dbPath, err)
	}
	fi, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("Stat(%s): %v", dbPath, err)
	}
	sum := sha256.Sum256(raw)
	return seededLegacySnapshot{
		rawBytes:  raw,
		sha256Hex: hex.EncodeToString(sum[:]),
		modTime:   fi.ModTime(),
		cursor:    cur,
		swarmID:   swarmID,
		obsCount:  len(obs),
		decCount:  len(decs),
	}
}

func assertLegacyDBUnchanged(t *testing.T, dbPath string, want seededLegacySnapshot, clk contract.Clock) {
	t.Helper()
	for _, sidecar := range []string{dbPath + "-wal", dbPath + "-shm"} {
		if _, err := os.Stat(sidecar); !os.IsNotExist(err) {
			t.Fatalf("legacy DB sidecar %s must not be created/touched on rejected open (stat err=%v)", sidecar, err)
		}
	}
	fi, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("Stat(%s): %v", dbPath, err)
	}
	if !fi.ModTime().Equal(want.modTime) {
		t.Fatalf("legacy DB %s mtime changed from %s to %s on rejected open", dbPath, want.modTime, fi.ModTime())
	}
	raw, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", dbPath, err)
	}
	sum := sha256.Sum256(raw)
	gotHex := hex.EncodeToString(sum[:])
	if gotHex != want.sha256Hex || !bytes.Equal(raw, want.rawBytes) {
		t.Fatalf("legacy DB %s bytes modified on rejected open: got sha256=%s want=%s", dbPath, gotHex, want.sha256Hex)
	}

	ctx := context.Background()
	store, err := reviewwatch.OpenSQLite(ctx, dbPath, reviewwatch.SQLiteOptions{Clock: clk})
	if err != nil {
		t.Fatalf("reopen legacy DB %s: %v", dbPath, err)
	}
	defer store.Close()
	scope := evnectere.ReviewScope{SwarmID: want.swarmID, CallerPrincipal: defaultEventumReviewPrincipal}
	cur, ok, err := store.LoadCursor(ctx, reviewwatch.ScopeKey(scope))
	if err != nil || !ok || cur != want.cursor {
		t.Fatalf("legacy cursor changed: got=(%q,%t,%v) want=%q", cur, ok, err, want.cursor)
	}
	obs, err := store.ListObligations(ctx, want.swarmID)
	if err != nil || len(obs) != want.obsCount {
		t.Fatalf("legacy obligations changed: len=%d want=%d err=%v", len(obs), want.obsCount, err)
	}
	decs, err := store.ListDecisionLogs(ctx, want.swarmID)
	if err != nil || len(decs) != want.decCount {
		t.Fatalf("legacy decision log changed: len=%d want=%d err=%v", len(decs), want.decCount, err)
	}
}

func assertPathsAbsent(t *testing.T, paths ...string) {
	t.Helper()
	for _, p := range paths {
		if _, err := os.Lstat(p); !os.IsNotExist(err) {
			t.Fatalf("expected no file/dir created at %s on rejected startup (lstat err=%v)", p, err)
		}
	}
}

func TestEventumReviewShadow_RejectsAliasedStoresBeforeOpenAndPreservesLegacy(t *testing.T) {
	clk := newWakeTestClock(time.Date(2026, 12, 28, 4, 0, 0, 0, time.UTC))

	t.Run("explicit_same_path_and_unclean_relative", func(t *testing.T) {
		dir := t.TempDir()
		legacyDB := filepath.Join(dir, "eventum", "reviewwatch.db")
		seed := seedLegacyReviewWatchDB(t, legacyDB, clk)
		hostDB := filepath.Join(dir, "eventum", "shadow_host.db")
		wakeDB := filepath.Join(dir, "eventum", "shadow_wake.db")
		memPort := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{Clock: clk, SourceID: "s1"})

		for _, tc := range []struct {
			name string
			mode eventumReviewMode
			shDB string
		}{
			{name: "enable_shadow_legacy_mode_exact", mode: eventumReviewModeLegacy, shDB: legacyDB},
			{name: "shadow_mode_exact", mode: eventumReviewModeShadow, shDB: legacyDB},
			{name: "unclean_dot_dot_alias", mode: eventumReviewModeShadow, shDB: filepath.Join(dir, "eventum", "sub", "..", "reviewwatch.db")},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := newEventumReviewReconciler(eventumReviewConfig{
					DataDir: dir,
					DBPath:  legacyDB,
					Port:    memPort,
					Clock:   clk,
					Mode:    tc.mode,
					Wake: &eventumReviewWakeOptions{
						EnableShadow: true,
						ShadowDBPath: tc.shDB,
						HostDBPath:   hostDB,
						WakeDBPath:   wakeDB,
					},
				}); err == nil {
					t.Fatalf("expected error rejecting aliased legacy/shadow DB path (%s == %s)", legacyDB, tc.shDB)
				}
				assertPathsAbsent(t, hostDB, wakeDB, filepath.Join(dir, "eventum", "reviewwatch_shadow.db"))
				assertLegacyDBUnchanged(t, legacyDB, seed, clk)
			})
		}

		// Relative vs absolute path alias.
		relDir := filepath.Join(dir, "relwork")
		if err := os.MkdirAll(relDir, 0o755); err != nil {
			t.Fatal(err)
		}
		absRelDB := filepath.Join(relDir, "same.db")
		relSeed := seedLegacyReviewWatchDB(t, absRelDB, clk)
		t.Chdir(relDir)
		if _, err := newEventumReviewReconciler(eventumReviewConfig{
			DBPath: "same.db",
			Port:   memPort,
			Clock:  clk,
			Mode:   eventumReviewModeLegacy,
			Wake: &eventumReviewWakeOptions{
				EnableShadow: true,
				ShadowDBPath: "./same.db",
				HostDBPath:   filepath.Join(relDir, "sh_host.db"),
				WakeDBPath:   filepath.Join(relDir, "sh_wake.db"),
			},
		}); err == nil {
			t.Fatal("expected error rejecting relative ./same.db alias to same.db")
		}
		assertPathsAbsent(t, filepath.Join(relDir, "sh_host.db"), filepath.Join(relDir, "sh_wake.db"))
		assertLegacyDBUnchanged(t, absRelDB, relSeed, clk)
	})

	t.Run("implicit_default_collisions_both_directions", func(t *testing.T) {
		memPort := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{Clock: clk, SourceID: "s2"})

		// Direction A: legacyDB defaults to <DataDir>/eventum/reviewwatch.db, Wake.ShadowDBPath explicitly points to that default.
		dirA := t.TempDir()
		defaultLegacyA := filepath.Join(dirA, "eventum", "reviewwatch.db")
		seedA := seedLegacyReviewWatchDB(t, defaultLegacyA, clk)
		if _, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: dirA,
			Port:    memPort,
			Clock:   clk,
			Mode:    eventumReviewModeLegacy,
			Wake: &eventumReviewWakeOptions{
				EnableShadow: true,
				ShadowDBPath: defaultLegacyA,
			},
		}); err == nil {
			t.Fatal("expected implicit default legacy DB collision error when Wake.ShadowDBPath equals default legacy DB")
		}
		assertPathsAbsent(t,
			filepath.Join(dirA, "eventum", "reviewwatch_shadow.db"),
			filepath.Join(dirA, "eventum", "review_shadow_host.db"),
			filepath.Join(dirA, "eventum", "review_shadow_wake.db"),
		)
		assertLegacyDBUnchanged(t, defaultLegacyA, seedA, clk)

		// Direction B: DBPath explicitly set to <DataDir>/eventum/reviewwatch_shadow.db while Wake.ShadowDBPath uses implicit default.
		dirB := t.TempDir()
		defaultShadowB := filepath.Join(dirB, "eventum", "reviewwatch_shadow.db")
		seedB := seedLegacyReviewWatchDB(t, defaultShadowB, clk)
		if _, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: dirB,
			DBPath:  defaultShadowB,
			Port:    memPort,
			Clock:   clk,
			Mode:    eventumReviewModeLegacy,
			Wake: &eventumReviewWakeOptions{
				EnableShadow: true,
			},
		}); err == nil {
			t.Fatal("expected implicit default shadow DB collision error when DBPath equals default shadow DB")
		}
		assertPathsAbsent(t,
			filepath.Join(dirB, "eventum", "reviewwatch.db"),
			filepath.Join(dirB, "eventum", "review_shadow_host.db"),
			filepath.Join(dirB, "eventum", "review_shadow_wake.db"),
		)
		assertLegacyDBUnchanged(t, defaultShadowB, seedB, clk)
	})

	t.Run("hardlink_alias_rejected_before_open_and_legacy_untouched", func(t *testing.T) {
		dir := t.TempDir()
		legacyDB := filepath.Join(dir, "eventum", "reviewwatch.db")
		seed := seedLegacyReviewWatchDB(t, legacyDB, clk)

		hardlinkShadow := filepath.Join(dir, "eventum", "shadow_hardlink.db")
		if err := os.Link(legacyDB, hardlinkShadow); err != nil {
			t.Fatalf("os.Link: %v", err)
		}
		fiLeg, err := os.Stat(legacyDB)
		if err != nil {
			t.Fatal(err)
		}
		fiShd, err := os.Stat(hardlinkShadow)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(fiLeg, fiShd) {
			t.Fatalf("expected hardlink to satisfy os.SameFile")
		}

		hostDB := filepath.Join(dir, "eventum", "shadow_host.db")
		wakeDB := filepath.Join(dir, "eventum", "shadow_wake.db")
		memPort := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{Clock: clk, SourceID: "s3"})

		for _, mode := range []eventumReviewMode{eventumReviewModeLegacy, eventumReviewModeShadow} {
			if _, err := newEventumReviewReconciler(eventumReviewConfig{
				DataDir: dir,
				DBPath:  legacyDB,
				Port:    memPort,
				Clock:   clk,
				Mode:    mode,
				Wake: &eventumReviewWakeOptions{
					EnableShadow: true,
					ShadowDBPath: hardlinkShadow,
					HostDBPath:   hostDB,
					WakeDBPath:   wakeDB,
				},
			}); err == nil {
				t.Fatalf("mode %q: expected hardlink shadow DB alias to be rejected before opening either store", mode)
			}
			assertPathsAbsent(t, hostDB, wakeDB, hardlinkShadow+"-wal", hardlinkShadow+"-shm")
			assertLegacyDBUnchanged(t, legacyDB, seed, clk)
		}

		// Defense-in-depth: direct openEventumReviewShadowRunner call also rejects hardlink.
		if _, err := openEventumReviewShadowRunner(context.Background(), eventumReviewConfig{
			DataDir: dir,
			DBPath:  legacyDB,
			Port:    memPort,
			Clock:   clk,
			Wake: &eventumReviewWakeOptions{
				EnableShadow: true,
				ShadowDBPath: hardlinkShadow,
				HostDBPath:   hostDB,
				WakeDBPath:   wakeDB,
			},
		}, legacyDB, memPort, &eventumReviewMetrics{}); err == nil {
			t.Fatal("expected direct openEventumReviewShadowRunner call to reject hardlink alias")
		}
		assertPathsAbsent(t, hostDB, wakeDB)
		assertLegacyDBUnchanged(t, legacyDB, seed, clk)
	})

	t.Run("symlink_parent_dir_leaf_and_uri_bypass_forms", func(t *testing.T) {
		dir := t.TempDir()
		realSub := filepath.Join(dir, "real")
		if err := os.MkdirAll(realSub, 0o755); err != nil {
			t.Fatal(err)
		}
		linkSub := filepath.Join(dir, "link")
		if err := os.Symlink(realSub, linkSub); err != nil {
			t.Fatalf("os.Symlink dir: %v", err)
		}
		legacyDB := filepath.Join(realSub, "nested", "reviewwatch.db")
		seed := seedLegacyReviewWatchDB(t, legacyDB, clk)
		memPort := evnectere.NewMemoryReviewPort(evnectere.MemoryReviewPortConfig{Clock: clk, SourceID: "s4"})
		hostDB := filepath.Join(dir, "shadow_host.db")
		wakeDB := filepath.Join(dir, "shadow_wake.db")

		// Even non-existent uncreated subpath under symlinked directory resolves to same canonical target.
		uncreatedRealDB := filepath.Join(realSub, "uncreated", "rw.db")
		uncreatedLinkDB := filepath.Join(linkSub, "uncreated", "rw.db")
		if _, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: dir,
			DBPath:  uncreatedRealDB,
			Port:    memPort,
			Clock:   clk,
			Mode:    eventumReviewModeShadow,
			Wake: &eventumReviewWakeOptions{
				EnableShadow: true,
				ShadowDBPath: uncreatedLinkDB,
				HostDBPath:   hostDB,
				WakeDBPath:   wakeDB,
			},
		}); err == nil {
			t.Fatalf("expected symlinked ancestor alias for uncreated subpath (%s vs %s) to be rejected", uncreatedRealDB, uncreatedLinkDB)
		}
		assertPathsAbsent(t, filepath.Join(realSub, "uncreated"), hostDB, wakeDB)

		symlinkAliasDB := filepath.Join(linkSub, "nested", "reviewwatch.db")
		if _, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: dir,
			DBPath:  legacyDB,
			Port:    memPort,
			Clock:   clk,
			Mode:    eventumReviewModeShadow,
			Wake: &eventumReviewWakeOptions{
				EnableShadow: true,
				ShadowDBPath: symlinkAliasDB,
				HostDBPath:   hostDB,
				WakeDBPath:   wakeDB,
			},
		}); err == nil {
			t.Fatalf("expected symlinked ancestor directory alias (%s) to be rejected", symlinkAliasDB)
		}
		assertPathsAbsent(t, hostDB, wakeDB)
		assertLegacyDBUnchanged(t, legacyDB, seed, clk)

		// Leaf symlink to legacy DB rejected.
		leafSymlink := filepath.Join(dir, "leaf_shadow.db")
		if err := os.Symlink(legacyDB, leafSymlink); err != nil {
			t.Fatal(err)
		}
		if _, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: dir,
			DBPath:  legacyDB,
			Port:    memPort,
			Clock:   clk,
			Mode:    eventumReviewModeLegacy,
			Wake: &eventumReviewWakeOptions{
				EnableShadow: true,
				ShadowDBPath: leafSymlink,
				HostDBPath:   hostDB,
				WakeDBPath:   wakeDB,
			},
		}); err == nil {
			t.Fatal("expected leaf symlink shadow DB to be rejected")
		}
		assertPathsAbsent(t, hostDB, wakeDB)
		assertLegacyDBUnchanged(t, legacyDB, seed, clk)

		// SQLite URI, query parameter, :memory:, sidecar collision, host/shadow collision, and CompareReviewStores self-compare.
		for _, badShadow := range []string{
			"file:" + legacyDB,
			legacyDB + "?cache=shared",
			":memory:",
			legacyDB + "-wal",
			hostDB,
		} {
			err := func() error {
				_, e := newEventumReviewReconciler(eventumReviewConfig{
					DataDir: dir,
					DBPath:  legacyDB,
					Port:    memPort,
					Clock:   clk,
					Mode:    eventumReviewModeShadow,
					Wake: &eventumReviewWakeOptions{
						EnableShadow: true,
						ShadowDBPath: badShadow,
						HostDBPath:   hostDB,
						WakeDBPath:   wakeDB,
					},
				})
				return e
			}()
			if err == nil {
				t.Fatalf("expected shadow path %q to be rejected", badShadow)
			}
			assertPathsAbsent(t, hostDB, wakeDB)
			assertLegacyDBUnchanged(t, legacyDB, seed, clk)
		}

		// Explicit HostDBPath / WakeDBPath with scheduler + EnableShadow cannot share one DB between primary and shadow bridges.
		if _, err := newEventumReviewReconciler(eventumReviewConfig{
			DataDir: dir,
			DBPath:  legacyDB,
			Port:    memPort,
			Clock:   clk,
			Mode:    eventumReviewModeEventumScheduler,
			Wake: &eventumReviewWakeOptions{
				EnableShadow: true,
				ShadowDBPath: filepath.Join(dir, "distinct_shadow.db"),
				HostDBPath:   hostDB,
				WakeDBPath:   wakeDB,
			},
		}); err == nil || !strings.Contains(err.Error(), "host DB") {
			t.Fatalf("expected shared primary/shadow HostDBPath rejection, got %v", err)
		}
		assertPathsAbsent(t, filepath.Join(dir, "distinct_shadow.db"), hostDB, wakeDB)
		assertLegacyDBUnchanged(t, legacyDB, seed, clk)

		// Defense-in-depth: CompareReviewStores rejects comparing the same store instance to itself.
		store, err := reviewwatch.OpenSQLite(context.Background(), legacyDB, reviewwatch.SQLiteOptions{Clock: clk})
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		if _, err := CompareReviewStores(context.Background(), store, store, memPort, evnectere.ReviewScope{
			SwarmID:         seed.swarmID,
			CallerPrincipal: defaultEventumReviewPrincipal,
		}, nil); err == nil {
			t.Fatal("expected CompareReviewStores to reject identical legacy and shadow store pointers")
		}
	})
}
