package compute

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nexum/v3/chargeledger"
	_ "modernc.org/sqlite"
)

func reciprocityKeypair(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	return pub, priv
}

func openReciprocityTestDB(t *testing.T, name string) (*sql.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	db := reopenReciprocityDB(t, path)
	return db, path
}

func reopenReciprocityDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	dsn := path + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() {
		_ = db.Close()
	})
	return db
}

func assertZeroSum(t *testing.T, bal ReciprocityBalance) {
	t.Helper()
	total := bal.LocalAvailable + bal.PeerAvailable + bal.Reserved
	wantTotal := bal.InitialLocalLimit + bal.InitialPeerLimit
	if total != wantTotal {
		t.Fatalf("conservation violated for %q: local(%d)+peer(%d)+reserved(%d)=%d != %d",
			bal.PeerParty, bal.LocalAvailable, bal.PeerAvailable, bal.Reserved, total, wantTotal)
	}
	wantNet := int64(bal.LocalAvailable) - int64(bal.InitialLocalLimit)
	if bal.NetBalance != wantNet {
		t.Fatalf("net balance mismatch for %q: got %d, want %d", bal.PeerParty, bal.NetBalance, wantNet)
	}
}

func TestReciprocityReserveCommitPartialAndRelease(t *testing.T) {
	ctx := context.Background()
	db, _ := openReciprocityTestDB(t, "reciprocity.db")
	if err := EnsureReciprocitySchema(db); err != nil {
		t.Fatalf("EnsureReciprocitySchema: %v", err)
	}
	// Idempotent schema creation.
	if err := EnsureReciprocitySchema(db); err != nil {
		t.Fatalf("second EnsureReciprocitySchema: %v", err)
	}

	l, err := NewReciprocityLedger(db, "host-a")
	if err != nil {
		t.Fatalf("NewReciprocityLedger: %v", err)
	}
	pubA, privA := reciprocityKeypair(t)

	policy := ReciprocityPolicy{
		LocalCreditLimit: 200,
		PeerCreditLimit:  150,
		Resource:         "cpu-seconds",
	}
	if err := l.ConfigurePeer(ctx, "host-b", policy); err != nil {
		t.Fatalf("ConfigurePeer: %v", err)
	}
	// Idempotent identical ConfigurePeer.
	if err := l.ConfigurePeer(ctx, "host-b", policy); err != nil {
		t.Fatalf("idempotent ConfigurePeer: %v", err)
	}
	// Conflicting policy must return ErrCreditConflict.
	if err := l.ConfigurePeer(ctx, "host-b", ReciprocityPolicy{LocalCreditLimit: 200, PeerCreditLimit: 151, Resource: "cpu-seconds"}); !errors.Is(err, ErrCreditConflict) {
		t.Fatalf("conflicting ConfigurePeer got %v, want ErrCreditConflict", err)
	}

	bal, err := l.Balance(ctx, "host-b")
	if err != nil {
		t.Fatalf("Balance: %v", err)
	}
	if bal.LocalAvailable != 200 || bal.PeerAvailable != 150 || bal.Reserved != 0 || bal.NetBalance != 0 || bal.Seq != 1 || bal.Resource != "cpu-seconds" {
		t.Fatalf("unexpected initial balance: %+v", bal)
	}
	assertZeroSum(t, bal)

	// 1. Reserve 60, partial commit 35 (25 reclaimed to peer).
	res1, err := l.Reserve(ctx, "host-b", "req-1", 60, privA)
	if err != nil {
		t.Fatalf("Reserve req-1: %v", err)
	}
	if len(res1.Receipts) != 1 {
		t.Fatalf("reserve receipts = %d, want 1", len(res1.Receipts))
	}
	if err := chargeledger.VerifySignedScopeReceipt(res1.Receipts[0], pubA); err != nil {
		t.Fatalf("VerifySignedScopeReceipt reserve: %v", err)
	}
	bal, _ = l.Balance(ctx, "host-b")
	if bal.PeerAvailable != 90 || bal.Reserved != 60 || bal.LocalAvailable != 200 || bal.NetBalance != 0 {
		t.Fatalf("balance after reserve req-1: %+v", bal)
	}
	assertZeroSum(t, bal)

	com1, err := l.Commit(ctx, "host-b", "req-1", 35, privA)
	if err != nil {
		t.Fatalf("Commit req-1: %v", err)
	}
	if len(com1.Receipts) != 2 {
		t.Fatalf("partial commit receipts = %d, want 2", len(com1.Receipts))
	}
	bal, _ = l.Balance(ctx, "host-b")
	if bal.LocalAvailable != 235 || bal.PeerAvailable != 115 || bal.Reserved != 0 || bal.NetBalance != 35 {
		t.Fatalf("balance after partial commit req-1: %+v", bal)
	}
	assertZeroSum(t, bal)

	// 2. Reserve 40, full commit 40.
	if _, err := l.Reserve(ctx, "host-b", "req-2", 40, privA); err != nil {
		t.Fatalf("Reserve req-2: %v", err)
	}
	com2, err := l.Commit(ctx, "host-b", "req-2", 40, privA)
	if err != nil {
		t.Fatalf("Commit req-2: %v", err)
	}
	if len(com2.Receipts) != 1 {
		t.Fatalf("full commit receipts = %d, want 1", len(com2.Receipts))
	}
	bal, _ = l.Balance(ctx, "host-b")
	if bal.LocalAvailable != 275 || bal.PeerAvailable != 75 || bal.Reserved != 0 || bal.NetBalance != 75 {
		t.Fatalf("balance after full commit req-2: %+v", bal)
	}
	assertZeroSum(t, bal)

	// 3. Reserve 50, release full 50 back to peer.
	if _, err := l.Reserve(ctx, "host-b", "req-3", 50, privA); err != nil {
		t.Fatalf("Reserve req-3: %v", err)
	}
	bal, _ = l.Balance(ctx, "host-b")
	if bal.PeerAvailable != 25 || bal.Reserved != 50 {
		t.Fatalf("balance after reserve req-3: %+v", bal)
	}
	rel3, err := l.Release(ctx, "host-b", "req-3", privA)
	if err != nil {
		t.Fatalf("Release req-3: %v", err)
	}
	if len(rel3.Receipts) != 1 || rel3.Receipts[0].Receipt.Action != chargeledger.ScopeReclaim {
		t.Fatalf("unexpected release receipt: %+v", rel3)
	}
	bal, _ = l.Balance(ctx, "host-b")
	if bal.LocalAvailable != 275 || bal.PeerAvailable != 75 || bal.Reserved != 0 || bal.NetBalance != 75 {
		t.Fatalf("balance after release req-3: %+v", bal)
	}
	assertZeroSum(t, bal)

	// 4. Reserve 30, commit 0 (full reclaim via Commit).
	if _, err := l.Reserve(ctx, "host-b", "req-4", 30, privA); err != nil {
		t.Fatalf("Reserve req-4: %v", err)
	}
	com4, err := l.Commit(ctx, "host-b", "req-4", 0, privA)
	if err != nil {
		t.Fatalf("Commit 0 req-4: %v", err)
	}
	if len(com4.Receipts) != 1 || com4.Receipts[0].Receipt.Action != chargeledger.ScopeReclaim {
		t.Fatalf("unexpected zero-commit receipt: %+v", com4)
	}
	bal, _ = l.Balance(ctx, "host-b")
	if bal.LocalAvailable != 275 || bal.PeerAvailable != 75 || bal.Reserved != 0 {
		t.Fatalf("balance after zero-commit req-4: %+v", bal)
	}

	if err := l.Verify(ctx, "host-b"); err != nil {
		t.Fatalf("Verify: %v", err)
	}
	all, err := l.AllBalances(ctx)
	if err != nil || len(all) != 1 || all[0] != bal {
		t.Fatalf("AllBalances = (%+v, %v), want [%+v]", all, err, bal)
	}
}

func TestReciprocityIdempotentReplayAndConflicts(t *testing.T) {
	ctx := context.Background()
	db, _ := openReciprocityTestDB(t, "replay.db")
	l, err := NewReciprocityLedger(db, "host-a")
	if err != nil {
		t.Fatalf("NewReciprocityLedger: %v", err)
	}
	_, privA := reciprocityKeypair(t)

	if err := l.ConfigurePeer(ctx, "host-b", ReciprocityPolicy{
		LocalCreditLimit: 100,
		PeerCreditLimit:  100,
	}); err != nil {
		t.Fatalf("ConfigurePeer: %v", err)
	}

	// Reserve exceeds available credit.
	if _, err := l.Reserve(ctx, "host-b", "too-big", 101, privA); !errors.Is(err, ErrCreditExceeded) {
		t.Fatalf("Reserve 101 got %v, want ErrCreditExceeded", err)
	}

	// Reserve + exact replay.
	r1, err := l.Reserve(ctx, "host-b", "req-a", 60, privA)
	if err != nil {
		t.Fatalf("Reserve req-a: %v", err)
	}
	r1Replay, err := l.Reserve(ctx, "host-b", "req-a", 60, privA)
	if err != nil {
		t.Fatalf("Reserve replay req-a: %v", err)
	}
	if r1.Receipts[0].Receipt.Hash() != r1Replay.Receipts[0].Receipt.Hash() {
		t.Fatalf("reserve replay returned different receipt")
	}
	bal, _ := l.Balance(ctx, "host-b")
	if bal.PeerAvailable != 40 || bal.Reserved != 60 {
		t.Fatalf("reserve replay double-debited: %+v", bal)
	}

	// Mismatched amount on Reserve -> ErrCreditConflict.
	if _, err := l.Reserve(ctx, "host-b", "req-a", 50, privA); !errors.Is(err, ErrCreditConflict) {
		t.Fatalf("Reserve mismatched amount got %v, want ErrCreditConflict", err)
	}

	// Over-commit -> ErrCreditConflict.
	if _, err := l.Commit(ctx, "host-b", "req-a", 61, privA); !errors.Is(err, ErrCreditConflict) {
		t.Fatalf("Commit > reserved got %v, want ErrCreditConflict", err)
	}

	// Commit + exact replay.
	c1, err := l.Commit(ctx, "host-b", "req-a", 45, privA)
	if err != nil {
		t.Fatalf("Commit req-a: %v", err)
	}
	c1Replay, err := l.Commit(ctx, "host-b", "req-a", 45, privA)
	if err != nil {
		t.Fatalf("Commit replay req-a: %v", err)
	}
	if len(c1.Receipts) != len(c1Replay.Receipts) || c1.Receipts[0].Receipt.Hash() != c1Replay.Receipts[0].Receipt.Hash() {
		t.Fatalf("commit replay returned different receipt")
	}

	// Conflicting Commit amount, Release after Commit, and Reserve reuse after Commit.
	if _, err := l.Commit(ctx, "host-b", "req-a", 44, privA); !errors.Is(err, ErrCreditConflict) {
		t.Fatalf("Commit mismatched amount got %v, want ErrCreditConflict", err)
	}
	if _, err := l.Release(ctx, "host-b", "req-a", privA); !errors.Is(err, ErrCreditConflict) {
		t.Fatalf("Release after Commit got %v, want ErrCreditConflict", err)
	}
	if _, err := l.Reserve(ctx, "host-b", "req-a", 60, privA); !errors.Is(err, ErrCreditConflict) {
		t.Fatalf("Reserve after Commit got %v, want ErrCreditConflict", err)
	}

	// Release + exact replay + Commit after Release.
	if _, err := l.Reserve(ctx, "host-b", "req-b", 30, privA); err != nil {
		t.Fatalf("Reserve req-b: %v", err)
	}
	rel1, err := l.Release(ctx, "host-b", "req-b", privA)
	if err != nil {
		t.Fatalf("Release req-b: %v", err)
	}
	rel1Replay, err := l.Release(ctx, "host-b", "req-b", privA)
	if err != nil {
		t.Fatalf("Release replay req-b: %v", err)
	}
	if rel1.Receipts[0].Receipt.Hash() != rel1Replay.Receipts[0].Receipt.Hash() {
		t.Fatalf("release replay returned different receipt")
	}
	if _, err := l.Commit(ctx, "host-b", "req-b", 10, privA); !errors.Is(err, ErrCreditConflict) {
		t.Fatalf("Commit after Release got %v, want ErrCreditConflict", err)
	}
	if err := l.Verify(ctx, "host-b"); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

func TestReciprocityMutualSettlementReplenishesCredit(t *testing.T) {
	ctx := context.Background()
	dbA, _ := openReciprocityTestDB(t, "node-a.db")
	dbB, _ := openReciprocityTestDB(t, "node-b.db")

	ledgerA, err := NewReciprocityLedger(dbA, "node-a")
	if err != nil {
		t.Fatalf("NewReciprocityLedger A: %v", err)
	}
	ledgerB, err := NewReciprocityLedger(dbB, "node-b")
	if err != nil {
		t.Fatalf("NewReciprocityLedger B: %v", err)
	}

	pubA, privA := reciprocityKeypair(t)
	pubB, privB := reciprocityKeypair(t)

	policy := ReciprocityPolicy{
		LocalCreditLimit: 100,
		PeerCreditLimit:  100,
		Resource:         "gpu-sec",
	}
	if err := ledgerA.ConfigurePeer(ctx, "node-b", policy); err != nil {
		t.Fatalf("ConfigurePeer A->B: %v", err)
	}
	if err := ledgerB.ConfigurePeer(ctx, "node-a", policy); err != nil {
		t.Fatalf("ConfigurePeer B->A: %v", err)
	}

	// Node B consumes all 100 of its initial credit on Node A.
	if _, err := ledgerA.Reserve(ctx, "node-b", "job-a1", 100, privA); err != nil {
		t.Fatalf("A Reserve job-a1: %v", err)
	}
	comA1, err := ledgerA.Commit(ctx, "node-b", "job-a1", 100, privA)
	if err != nil {
		t.Fatalf("A Commit job-a1: %v", err)
	}
	if _, err := ledgerA.Reserve(ctx, "node-b", "job-a2", 1, privA); !errors.Is(err, ErrCreditExceeded) {
		t.Fatalf("A Reserve job-a2 got %v, want ErrCreditExceeded", err)
	}

	// Now Node B runs compute for Node A: reserves 80, commits 65 (reclaims 15).
	resB, err := ledgerB.Reserve(ctx, "node-a", "job-b1", 80, privB)
	if err != nil {
		t.Fatalf("B Reserve job-b1: %v", err)
	}
	comB, err := ledgerB.Commit(ctx, "node-a", "job-b1", 65, privB)
	if err != nil {
		t.Fatalf("B Commit job-b1: %v", err)
	}

	// Node A records the remote settlement from Node B, replenishing Node B's credit on A by 65.
	settledA, err := ledgerA.RecordRemoteSettlement(ctx, "node-b", comB, pubB, privA)
	if err != nil {
		t.Fatalf("A RecordRemoteSettlement: %v", err)
	}
	if err := VerifyBilateralReceipt(settledA, pubB, pubA); err != nil {
		t.Fatalf("VerifyBilateralReceipt settledA: %v", err)
	}

	balA, _ := ledgerA.Balance(ctx, "node-b")
	if balA.LocalAvailable != 135 || balA.PeerAvailable != 65 || balA.Reserved != 0 || balA.NetBalance != 35 {
		t.Fatalf("unexpected A balance after settlement: %+v", balA)
	}
	assertZeroSum(t, balA)

	// Replaying the exact same settlement must be idempotent (no double replenishment).
	settledReplay, err := ledgerA.RecordRemoteSettlement(ctx, "node-b", comB, pubB, privA)
	if err != nil {
		t.Fatalf("A RecordRemoteSettlement replay: %v", err)
	}
	if settledReplay.CounterSigner != settledA.CounterSigner {
		t.Fatalf("settlement replay countersigner mismatch")
	}
	balA2, _ := ledgerA.Balance(ctx, "node-b")
	if balA2.PeerAvailable != 65 || balA2.LocalAvailable != 135 {
		t.Fatalf("settlement replay modified balance: %+v", balA2)
	}

	// Re-packaging the same commit receipt with its reserve receipt must fail with ErrCreditConflict.
	combined := BilateralReceipt{
		Receipts: append(append([]chargeledger.SignedScopeReceipt{}, resB.Receipts...), comB.Receipts...),
	}
	if _, err := ledgerA.RecordRemoteSettlement(ctx, "node-b", combined, pubB, privA); !errors.Is(err, ErrCreditConflict) {
		t.Fatalf("overlapping settlement bundle got %v, want ErrCreditConflict", err)
	}

	// Node B can now reserve against its replenished 65 credit on Node A.
	if _, err := ledgerA.Reserve(ctx, "node-b", "job-a2", 60, privA); err != nil {
		t.Fatalf("A Reserve job-a2 after replenishment: %v", err)
	}
	if _, err := ledgerA.Commit(ctx, "node-b", "job-a2", 60, privA); err != nil {
		t.Fatalf("A Commit job-a2: %v", err)
	}

	// Node B also records Node A's earlier settlement comA1 (100), replenishing A's credit on B (35 -> 135).
	settledB, err := ledgerB.RecordRemoteSettlement(ctx, "node-a", comA1, pubA, privB)
	if err != nil {
		t.Fatalf("B RecordRemoteSettlement comA1: %v", err)
	}
	if err := VerifyBilateralReceipt(settledB, pubA, pubB); err != nil {
		t.Fatalf("VerifyBilateralReceipt settledB: %v", err)
	}

	// Also test submitting full [reserve, commit] receipt bundle on a second job.
	resB2, err := ledgerB.Reserve(ctx, "node-a", "job-b2", 50, privB)
	if err != nil {
		t.Fatalf("B Reserve job-b2: %v", err)
	}
	comB2, err := ledgerB.Commit(ctx, "node-a", "job-b2", 50, privB)
	if err != nil {
		t.Fatalf("B Commit job-b2: %v", err)
	}
	fullBundle := BilateralReceipt{
		Receipts: append(append([]chargeledger.SignedScopeReceipt{}, resB2.Receipts...), comB2.Receipts...),
	}
	settledA2, err := ledgerA.RecordRemoteSettlement(ctx, "node-b", fullBundle, pubB, privA)
	if err != nil {
		t.Fatalf("A RecordRemoteSettlement full bundle: %v", err)
	}
	if err := VerifyBilateralReceipt(settledA2, pubB, pubA); err != nil {
		t.Fatalf("VerifyBilateralReceipt settledA2: %v", err)
	}

	// Now A's LocalAvailable is 200 - 65 + 60 - 50 = 145, PeerAvailable is 55, NetBalance is +45.
	balA, _ = ledgerA.Balance(ctx, "node-b")
	if balA.LocalAvailable != 145 || balA.PeerAvailable != 55 || balA.NetBalance != 45 {
		t.Fatalf("unexpected final A balance: %+v", balA)
	}
	assertZeroSum(t, balA)

	// Exceeding A's LocalAvailable must fail with ErrCreditExceeded without mutating state.
	if _, err := ledgerB.Reserve(ctx, "node-a", "job-b3", 150, privB); !errors.Is(err, ErrCreditExceeded) {
		t.Fatalf("B Reserve 150 got %v, want ErrCreditExceeded", err)
	}
	// Create a valid 100-unit reservation on B (if B's PeerAvailable=85, reserve 85) and note B only had 85 left anyway.
	// Use an asymmetric case on a fresh peer pair to verify LocalAvailable ceiling in RecordRemoteSettlement.
	if err := ledgerA.ConfigurePeer(ctx, "node-c", ReciprocityPolicy{LocalCreditLimit: 20, PeerCreditLimit: 100, Resource: "gpu-sec"}); err != nil {
		t.Fatalf("ConfigurePeer A->C: %v", err)
	}
	dbC, _ := openReciprocityTestDB(t, "node-c.db")
	ledgerC, err := NewReciprocityLedger(dbC, "node-c")
	if err != nil {
		t.Fatalf("NewReciprocityLedger C: %v", err)
	}
	pubC, privC := reciprocityKeypair(t)
	if err := ledgerC.ConfigurePeer(ctx, "node-a", ReciprocityPolicy{LocalCreditLimit: 100, PeerCreditLimit: 50, Resource: "gpu-sec"}); err != nil {
		t.Fatalf("ConfigurePeer C->A: %v", err)
	}
	if _, err := ledgerC.Reserve(ctx, "node-a", "job-c1", 30, privC); err != nil {
		t.Fatalf("C Reserve job-c1: %v", err)
	}
	comC, err := ledgerC.Commit(ctx, "node-a", "job-c1", 30, privC)
	if err != nil {
		t.Fatalf("C Commit job-c1: %v", err)
	}
	if _, err := ledgerA.RecordRemoteSettlement(ctx, "node-c", comC, pubC, privA); !errors.Is(err, ErrCreditExceeded) {
		t.Fatalf("RecordRemoteSettlement exceeding local credit got %v, want ErrCreditExceeded", err)
	}

	if err := ledgerA.Verify(ctx, "node-b"); err != nil {
		t.Fatalf("Verify A->B: %v", err)
	}
	if err := ledgerA.Verify(ctx, "node-c"); err != nil {
		t.Fatalf("Verify A->C: %v", err)
	}
	if err := ledgerB.Verify(ctx, "node-a"); err != nil {
		t.Fatalf("Verify B->A: %v", err)
	}
}

func TestReciprocityCountersignatureAndTamperRejection(t *testing.T) {
	ctx := context.Background()
	dbA, _ := openReciprocityTestDB(t, "cs-a.db")
	dbB, _ := openReciprocityTestDB(t, "cs-b.db")

	ledgerA, _ := NewReciprocityLedger(dbA, "peer-a")
	ledgerB, _ := NewReciprocityLedger(dbB, "peer-b")
	pubA, privA := reciprocityKeypair(t)
	pubB, privB := reciprocityKeypair(t)
	pubEvil, privEvil := reciprocityKeypair(t)

	pol := ReciprocityPolicy{LocalCreditLimit: 100, PeerCreditLimit: 100, Resource: "compute"}
	if err := ledgerA.ConfigurePeer(ctx, "peer-b", pol); err != nil {
		t.Fatal(err)
	}
	if err := ledgerB.ConfigurePeer(ctx, "peer-a", pol); err != nil {
		t.Fatal(err)
	}
	if _, err := ledgerB.Reserve(ctx, "peer-a", "r1", 50, privB); err != nil {
		t.Fatal(err)
	}
	comB, err := ledgerB.Commit(ctx, "peer-a", "r1", 30, privB)
	if err != nil {
		t.Fatal(err)
	}

	cs, err := CountersignBilateralReceipt(comB, privA)
	if err != nil {
		t.Fatalf("CountersignBilateralReceipt: %v", err)
	}
	// Input comB must not be mutated.
	if len(comB.CounterSignature) != 0 || comB.CounterSigner != "" {
		t.Fatalf("CountersignBilateralReceipt mutated input")
	}
	if err := VerifyBilateralReceipt(cs, pubB, pubA); err != nil {
		t.Fatalf("VerifyBilateralReceipt valid: %v", err)
	}
	if err := VerifyBilateralReceipt(cs, nil, pubA); err != nil {
		t.Fatalf("VerifyBilateralReceipt nil signerPub: %v", err)
	}

	// Wrong signerPub or wrong counterPub.
	if err := VerifyBilateralReceipt(cs, pubEvil, pubA); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("wrong signerPub got %v, want ErrInvalidSignature", err)
	}
	if err := VerifyBilateralReceipt(cs, pubB, pubEvil); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("wrong counterPub got %v, want ErrInvalidSignature", err)
	}

	// Tampered CounterSignature.
	tamperedSig := cloneBilateralReceipt(cs)
	tamperedSig.CounterSignature[0] ^= 0xff
	if err := VerifyBilateralReceipt(tamperedSig, pubB, pubA); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("tampered CounterSignature got %v, want ErrInvalidSignature", err)
	}

	// Tampered CounterSigner.
	tamperedSigner := cloneBilateralReceipt(cs)
	tamperedSigner.CounterSigner = string(chargeledger.ChargeParty(pubEvil))
	if err := VerifyBilateralReceipt(tamperedSigner, pubB, pubA); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("tampered CounterSigner got %v, want ErrInvalidSignature", err)
	}

	// Tampered inner Receipt amount.
	tamperedAmt := cloneBilateralReceipt(cs)
	tamperedAmt.Receipts[0].Receipt.Amount++
	if err := VerifyBilateralReceipt(tamperedAmt, pubB, pubA); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("tampered receipt amount got %v, want ErrInvalidSignature", err)
	}

	// RecordRemoteSettlement rejects wrong key, tampered receipt, broken chain, and mismatched resource.
	if _, err := ledgerA.RecordRemoteSettlement(ctx, "peer-b", comB, pubEvil, privA); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("RecordRemoteSettlement wrong key got %v, want ErrInvalidSignature", err)
	}
	tamperedCom := cloneBilateralReceipt(comB)
	tamperedCom.Receipts[0].Receipt.Amount = 99
	if _, err := ledgerA.RecordRemoteSettlement(ctx, "peer-b", tamperedCom, pubB, privA); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("RecordRemoteSettlement tampered receipt got %v, want ErrInvalidSignature", err)
	}

	// Re-signed maliciously with evil key.
	if _, err := ledgerA.RecordRemoteSettlement(ctx, "peer-b", cs, pubEvil, privA); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("RecordRemoteSettlement evil key got %v, want ErrInvalidSignature", err)
	}

	// Broken chain: drop first receipt of a partial commit or swap order.
	swapped := BilateralReceipt{
		Receipts: []chargeledger.SignedScopeReceipt{comB.Receipts[1], comB.Receipts[0]},
	}
	if _, err := ledgerA.RecordRemoteSettlement(ctx, "peer-b", swapped, pubB, privA); !errors.Is(err, ErrCreditConflict) {
		t.Fatalf("RecordRemoteSettlement broken chain got %v, want ErrCreditConflict", err)
	}

	// Release-only receipt (zero consumed) must not credit peer.
	if _, err := ledgerB.Reserve(ctx, "peer-a", "r2", 20, privB); err != nil {
		t.Fatal(err)
	}
	relB, err := ledgerB.Release(ctx, "peer-a", "r2", privB)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledgerA.RecordRemoteSettlement(ctx, "peer-b", relB, pubB, privA); !errors.Is(err, ErrCreditConflict) {
		t.Fatalf("RecordRemoteSettlement release-only got %v, want ErrCreditConflict", err)
	}

	// Cross-resource receipt rejected.
	dbOther, _ := openReciprocityTestDB(t, "cs-other.db")
	ledgerOther, _ := NewReciprocityLedger(dbOther, "peer-b")
	_ = ledgerOther.ConfigurePeer(ctx, "peer-a", ReciprocityPolicy{LocalCreditLimit: 100, PeerCreditLimit: 100, Resource: "gpu-hours"})
	_, _ = ledgerOther.Reserve(ctx, "peer-a", "r-gpu", 20, privEvil)
	comOther, _ := ledgerOther.Commit(ctx, "peer-a", "r-gpu", 20, privEvil)
	if _, err := ledgerA.RecordRemoteSettlement(ctx, "peer-b", comOther, pubEvil, privA); !errors.Is(err, ErrCreditConflict) {
		t.Fatalf("cross-resource settlement got %v, want ErrCreditConflict", err)
	}
}

func TestReciprocitySQLiteReopenAndCorruptionRejection(t *testing.T) {
	ctx := context.Background()
	db, dbPath := openReciprocityTestDB(t, "persist.db")

	ledgerA, err := NewReciprocityLedger(db, "host-a")
	if err != nil {
		t.Fatalf("NewReciprocityLedger: %v", err)
	}
	pubA, privA := reciprocityKeypair(t)
	pubB, privB := reciprocityKeypair(t)

	pol := ReciprocityPolicy{LocalCreditLimit: 100, PeerCreditLimit: 100, Resource: "cpu"}
	if err := ledgerA.ConfigurePeer(ctx, "host-b", pol); err != nil {
		t.Fatal(err)
	}
	if _, err := ledgerA.Reserve(ctx, "host-b", "settled-1", 40, privA); err != nil {
		t.Fatal(err)
	}
	if _, err := ledgerA.Commit(ctx, "host-b", "settled-1", 25, privA); err != nil {
		t.Fatal(err)
	}
	// Leave one reservation active across close/reopen.
	if _, err := ledgerA.Reserve(ctx, "host-b", "inflight-2", 30, privA); err != nil {
		t.Fatal(err)
	}

	// Also persist a remote settlement.
	dbB, _ := openReciprocityTestDB(t, "peer-b.db")
	ledgerB, _ := NewReciprocityLedger(dbB, "host-b")
	_ = ledgerB.ConfigurePeer(ctx, "host-a", pol)
	_, _ = ledgerB.Reserve(ctx, "host-a", "remote-1", 20, privB)
	comB, _ := ledgerB.Commit(ctx, "host-a", "remote-1", 20, privB)
	settledB, err := ledgerA.RecordRemoteSettlement(ctx, "host-b", comB, pubB, privA)
	if err != nil {
		t.Fatalf("RecordRemoteSettlement: %v", err)
	}
	if err := VerifyBilateralReceipt(settledB, pubB, pubA); err != nil {
		t.Fatal(err)
	}

	wantBal, err := ledgerA.Balance(ctx, "host-b")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	// Reopen from disk and verify exact state reconstruction.
	db2 := reopenReciprocityDB(t, dbPath)
	reopened, err := NewReciprocityLedger(db2, "host-a")
	if err != nil {
		t.Fatalf("reopen NewReciprocityLedger: %v", err)
	}
	gotBal, err := reopened.Balance(ctx, "host-b")
	if err != nil {
		t.Fatalf("reopened Balance: %v", err)
	}
	if gotBal != wantBal {
		t.Fatalf("reopened balance mismatch: got %+v, want %+v", gotBal, wantBal)
	}
	if err := reopened.Verify(ctx, "host-b"); err != nil {
		t.Fatalf("reopened Verify: %v", err)
	}

	// Settle the in-flight reservation after reopen and replay settlement idempotently.
	if _, err := reopened.Commit(ctx, "host-b", "inflight-2", 18, privA); err != nil {
		t.Fatalf("post-reopen Commit inflight-2: %v", err)
	}
	if _, err := reopened.RecordRemoteSettlement(ctx, "host-b", comB, pubB, privA); err != nil {
		t.Fatalf("post-reopen idempotent settlement: %v", err)
	}
	if err := reopened.Verify(ctx, "host-b"); err != nil {
		t.Fatalf("post-reopen Verify: %v", err)
	}

	// Reopening with wrong localParty must fail with ErrCorruptLedger.
	if _, err := NewReciprocityLedger(db2, "wrong-host"); !errors.Is(err, ErrCorruptLedger) {
		t.Fatalf("wrong localParty reopen got %v, want ErrCorruptLedger", err)
	}

	// Tamper checks (each on a clean copy of the SQLite database).
	snapDBBytes := mustReadDBWithCheckpoint(t, db2, dbPath)
	_ = db2.Close()

	tamperCases := []struct {
		name string
		sql  string
	}{
		{
			name: "corrupt_peer_state_root",
			sql:  `UPDATE reciprocity_peers SET state_root = '0000' WHERE peer_party = 'host-b'`,
		},
		{
			name: "corrupt_peer_limit",
			sql:  `UPDATE reciprocity_peers SET peer_credit_limit = peer_credit_limit + 100 WHERE peer_party = 'host-b'`,
		},
		{
			name: "corrupt_receipt_json_amount",
			sql:  `UPDATE reciprocity_receipts SET receipt_json = replace(receipt_json, '"amount":40', '"amount":41') WHERE seq = 2`,
		},
		{
			name: "delete_tail_receipt",
			sql:  `DELETE FROM reciprocity_receipts WHERE seq = (SELECT MAX(seq) FROM reciprocity_receipts WHERE peer_party = 'host-b')`,
		},
		{
			name: "corrupt_reservation_amount",
			sql:  `UPDATE reciprocity_reservations SET amount = 999 WHERE request_id = 'settled-1'`,
		},
		{
			name: "delete_reservation_row",
			sql:  `DELETE FROM reciprocity_reservations WHERE request_id = 'settled-1'`,
		},
		{
			name: "delete_settlement_row",
			sql:  `DELETE FROM reciprocity_settlement_receipts WHERE peer_party = 'host-b'; DELETE FROM reciprocity_settlements WHERE peer_party = 'host-b'`,
		},
		{
			name: "corrupt_meta_local_party",
			sql:  `UPDATE reciprocity_meta SET local_party = 'evil-host' WHERE id = 1`,
		},
	}

	for _, tc := range tamperCases {
		t.Run(tc.name, func(t *testing.T) {
			tPath := filepath.Join(t.TempDir(), tc.name+".db")
			writeFileBytes(t, tPath, snapDBBytes)
			tDB := reopenReciprocityDB(t, tPath)
			if _, err := tDB.Exec(tc.sql); err != nil {
				t.Fatalf("tamper SQL failed: %v", err)
			}
			if _, err := NewReciprocityLedger(tDB, "host-a"); !errors.Is(err, ErrCorruptLedger) {
				t.Fatalf("%s: reopen got %v, want ErrCorruptLedger", tc.name, err)
			}
		})
	}

	// Also verify live tamper detection while ReciprocityLedger is already open.
	livePath := filepath.Join(t.TempDir(), "live-tamper.db")
	writeFileBytes(t, livePath, snapDBBytes)
	liveDB := reopenReciprocityDB(t, livePath)
	liveLedger, err := NewReciprocityLedger(liveDB, "host-a")
	if err != nil {
		t.Fatalf("open liveLedger: %v", err)
	}
	if _, err := liveDB.Exec(`UPDATE reciprocity_receipts SET receipt_hash = 'deadbeef' WHERE seq = 1`); err != nil {
		t.Fatalf("tamper live receipt_hash: %v", err)
	}
	if err := liveLedger.Verify(ctx, "host-b"); !errors.Is(err, ErrCorruptLedger) {
		t.Fatalf("live Verify after tamper got %v, want ErrCorruptLedger", err)
	}

	// Verify receipt JSON signature corruption is caught on reopen too.
	sigPath := filepath.Join(t.TempDir(), "sig-tamper.db")
	writeFileBytes(t, sigPath, snapDBBytes)
	sigDB := reopenReciprocityDB(t, sigPath)
	var rawJSON string
	if err := sigDB.QueryRow(`SELECT receipt_json FROM reciprocity_receipts WHERE peer_party = 'host-b' AND seq = 2`).Scan(&rawJSON); err != nil {
		t.Fatalf("read seq 2: %v", err)
	}
	var sr chargeledger.SignedScopeReceipt
	if err := json.Unmarshal([]byte(rawJSON), &sr); err != nil {
		t.Fatalf("unmarshal seq 2: %v", err)
	}
	sr.Signature[0] ^= 0xff
	tamperedRaw, _ := json.Marshal(sr)
	if _, err := sigDB.Exec(`UPDATE reciprocity_receipts SET receipt_json = ? WHERE peer_party = 'host-b' AND seq = 2`, string(tamperedRaw)); err != nil {
		t.Fatalf("update tampered seq 2: %v", err)
	}
	if _, err := NewReciprocityLedger(sigDB, "host-a"); !errors.Is(err, ErrCorruptLedger) {
		t.Fatalf("tampered signature reopen got %v, want ErrCorruptLedger", err)
	}
}

func TestReciprocityConcurrencyRaceAndAsymmetricLimits(t *testing.T) {
	ctx := context.Background()
	dbA, dbPath := openReciprocityTestDB(t, "conc.db")
	dbB, _ := openReciprocityTestDB(t, "conc-b.db")

	ledgerA, err := NewReciprocityLedger(dbA, "host-a")
	if err != nil {
		t.Fatal(err)
	}
	ledgerB, err := NewReciprocityLedger(dbB, "host-b")
	if err != nil {
		t.Fatal(err)
	}
	_, privA := reciprocityKeypair(t)
	pubB, privB := reciprocityKeypair(t)

	// Asymmetric earn-before-spend peer ("host-c"): starts with PeerCreditLimit=0.
	if err := ledgerA.ConfigurePeer(ctx, "host-c", ReciprocityPolicy{
		LocalCreditLimit: 50,
		PeerCreditLimit:  0,
		Resource:         "compute",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := ledgerA.Reserve(ctx, "host-c", "c-fail", 1, privA); !errors.Is(err, ErrCreditExceeded) {
		t.Fatalf("Reserve with 0 peer credit got %v, want ErrCreditExceeded", err)
	}
	balC, _ := ledgerA.Balance(ctx, "host-c")
	if balC.Seq != 0 || balC.PeerAvailable != 0 || balC.LocalAvailable != 50 {
		t.Fatalf("unexpected earn-before-spend balance: %+v", balC)
	}

	pol := ReciprocityPolicy{LocalCreditLimit: 500, PeerCreditLimit: 500, Resource: "compute"}
	if err := ledgerA.ConfigurePeer(ctx, "host-b", pol); err != nil {
		t.Fatal(err)
	}
	if err := ledgerB.ConfigurePeer(ctx, "host-a", pol); err != nil {
		t.Fatal(err)
	}

	// Pre-generate 8 remote settlement receipts from ledgerB.
	remoteCommits := make([]BilateralReceipt, 8)
	for i := 0; i < 8; i++ {
		reqID := fmt.Sprintf("b-work-%d", i)
		if _, err := ledgerB.Reserve(ctx, "host-a", reqID, 15, privB); err != nil {
			t.Fatal(err)
		}
		c, err := ledgerB.Commit(ctx, "host-a", reqID, 10, privB)
		if err != nil {
			t.Fatal(err)
		}
		remoteCommits[i] = c
	}

	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			reqID := fmt.Sprintf("conc-%d", i)
			if _, err := ledgerA.Reserve(ctx, "host-b", reqID, 20, privA); err == nil {
				switch i % 3 {
				case 0:
					_, _ = ledgerA.Commit(ctx, "host-b", reqID, 12, privA)
				case 1:
					_, _ = ledgerA.Commit(ctx, "host-b", reqID, 20, privA)
				case 2:
					_, _ = ledgerA.Release(ctx, "host-b", reqID, privA)
				}
			}
			if i < len(remoteCommits) {
				_, _ = ledgerA.RecordRemoteSettlement(ctx, "host-b", remoteCommits[i], pubB, privA)
			}
			_, _ = ledgerA.Balance(ctx, "host-b")
			_, _ = ledgerA.AllBalances(ctx)
		}(i)
	}
	wg.Wait()

	if err := ledgerA.Verify(ctx, "host-b"); err != nil {
		t.Fatalf("post-concurrency Verify host-b: %v", err)
	}
	if err := ledgerA.Verify(ctx, "host-c"); err != nil {
		t.Fatalf("post-concurrency Verify host-c: %v", err)
	}
	balB, err := ledgerA.Balance(ctx, "host-b")
	if err != nil {
		t.Fatal(err)
	}
	assertZeroSum(t, balB)

	// Reopen concurrent DB to prove every concurrent tx persisted cleanly.
	_ = dbA.Close()
	dbReopen := reopenReciprocityDB(t, dbPath)
	reopened, err := NewReciprocityLedger(dbReopen, "host-a")
	if err != nil {
		t.Fatalf("post-concurrency reopen: %v", err)
	}
	if err := reopened.Verify(ctx, "host-b"); err != nil {
		t.Fatalf("post-concurrency reopened Verify: %v", err)
	}
}

func TestReciprocityLedgerSharesOpenLedgerDBAndValidation(t *testing.T) {
	ctx := context.Background()
	if err := EnsureReciprocitySchema(nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("EnsureReciprocitySchema(nil) got %v, want ErrInvalidConfig", err)
	}
	if _, err := NewReciprocityLedger(nil, "host-a"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("NewReciprocityLedger(nil) got %v, want ErrInvalidConfig", err)
	}

	_, grantPriv := reciprocityKeypair(t)
	dir := t.TempDir()
	mainLedger, err := OpenLedger(LedgerConfig{
		Path: filepath.Join(dir, "provider.sqlite"),
		Machine: fabrica.Machine{
			ID:        "host-a",
			CPUMilli:  4000,
			MemoryMiB: 8192,
			Labels:    map[string]string{"isolation": Cooperative},
			Cost:      fabrica.CostModel{BasePerSec: 1},
		},
		Key: grantPriv,
		Now: func() time.Time { return time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	defer mainLedger.Close()

	recip, err := NewReciprocityLedger(mainLedger.DB(), "host-a")
	if err != nil {
		t.Fatalf("NewReciprocityLedger on mainLedger.DB(): %v", err)
	}
	if err := recip.ConfigurePeer(ctx, "escrow:evil", ReciprocityPolicy{LocalCreditLimit: 10, PeerCreditLimit: 10}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("escrow: peer prefix got %v, want ErrInvalidConfig", err)
	}
	if err := recip.ConfigurePeer(ctx, "host-a", ReciprocityPolicy{LocalCreditLimit: 10, PeerCreditLimit: 10}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("self peer got %v, want ErrInvalidConfig", err)
	}
	if err := recip.ConfigurePeer(ctx, "host-b", ReciprocityPolicy{LocalCreditLimit: 0, PeerCreditLimit: 0}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("zero supply got %v, want ErrInvalidConfig", err)
	}
	if err := recip.ConfigurePeer(ctx, "host-b", ReciprocityPolicy{LocalCreditLimit: 100, PeerCreditLimit: 100}); err != nil {
		t.Fatalf("ConfigurePeer on mainLedger.DB(): %v", err)
	}
	if _, err := recip.Reserve(ctx, "host-b", "r1", 25, nil); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("nil signer Reserve got %v, want ErrInvalidSignature", err)
	}
	if _, err := recip.Reserve(ctx, "host-b", "r1", 25, grantPriv); err != nil {
		t.Fatalf("Reserve on mainLedger.DB(): %v", err)
	}
	if _, err := recip.Commit(ctx, "host-b", "r1", 10, grantPriv); err != nil {
		t.Fatalf("Commit on mainLedger.DB(): %v", err)
	}
	if err := recip.Verify(ctx, "host-b"); err != nil {
		t.Fatalf("Verify on mainLedger.DB(): %v", err)
	}
}

func mustReadDBWithCheckpoint(t *testing.T, db *sql.DB, dbPath string) []byte {
	t.Helper()
	if _, err := db.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		t.Fatalf("wal_checkpoint: %v", err)
	}
	data, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("read %s: %v", dbPath, err)
	}
	return data
}

func writeFileBytes(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}
