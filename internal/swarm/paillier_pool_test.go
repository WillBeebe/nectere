package swarm

import (
	"errors"
	"math/big"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	v3 "github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestPaillierPool_FreshCopiesAndFloorEnforcement(t *testing.T) {
	t.Parallel()

	// Production 3072-bit minimum must fail closed below 3072 bits.
	if _, err := nex.NewSealedTallyKey(2048); err == nil {
		t.Fatal("expected nex.NewSealedTallyKey(2048) to fail closed below 3072 bits")
	}

	pool := v3.NewPaillierKeyPoolForTesting(2, 2, restoreSharedTestPaillierKey3072)
	k1, err := pool.Acquire()
	if err != nil || k1 == nil {
		t.Fatalf("first Acquire() failed: %v", err)
	}
	k2, err := pool.Acquire()
	if err != nil || k2 == nil {
		t.Fatalf("second Acquire() failed: %v", err)
	}
	if k1 == k2 {
		t.Fatal("expected pool bookkeeping to return fresh isolated SealedTallyKey instances")
	}
	for i, k := range []*nex.SealedTallyKey{k1, k2} {
		if bits := new(big.Int).SetBytes(k.PublicKey()).BitLen(); bits != 3072 {
			t.Fatalf("key[%d] modulus = %d bits, want 3072", i, bits)
		}
	}
	st1, err := k1.ExportPrivateState()
	if err != nil {
		t.Fatalf("k1.ExportPrivateState: %v", err)
	}
	st2, err := k2.ExportPrivateState()
	if err != nil {
		t.Fatalf("k2.ExportPrivateState: %v", err)
	}
	if len(st1.N) == 0 || len(st2.N) == 0 {
		t.Fatal("expected non-empty exported private state")
	}
	// Mutating st1's detached buffer must not affect st2 or k2.
	st1.N[0] ^= 0xff
	if slices.Equal(st1.N, st2.N) {
		t.Fatal("expected independent exported private state buffers")
	}

	// Release(nil) must remain a safe no-op.
	beforeAvail := pool.Stats().Available
	pool.Release(nil)
	if afterAvail := pool.Stats().Available; afterAvail < beforeAvail {
		t.Fatalf("Release(nil) reduced available count from %d to %d", beforeAvail, afterAvail)
	}
}

func TestAccord_LockFreePaillierKeygenAndPreGenerator(t *testing.T) {
	t.Parallel()

	// In -short mode, exercise async pre-warm, instant acquire, background refill,
	// and release bookkeeping using fresh isolated restored 3072-bit keys.
	// Non-short runs (including the live-crypto CI job) generate live distinct
	// 3072-bit keys via newPaillierKeyPool(1, 1).
	var pool *paillierKeyPool
	if testing.Short() {
		pool = v3.NewPaillierKeyPoolForTesting(1, 1, restoreSharedTestPaillierKey3072)
	} else {
		pool = newPaillierKeyPool(1, 1)
	}
	pool.Warm()

	// Wait for the async pre-generator to populate the 1-key channel.
	waitUntil(t, 60*time.Second, "async 1-slot Paillier pool pre-warm", func() bool {
		return pool.Stats().Available == 1
	})

	// Acquire should return immediately from the pre-warmed slot and trigger refill.
	start := time.Now()
	k1, err := pool.Acquire()
	elapsed := time.Since(start)
	if err != nil || k1 == nil {
		t.Fatalf("pool.Acquire() failed: %v", err)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("expected pre-warmed Acquire() to be near-instant, took %v", elapsed)
	}

	// Verify Release recycles an unused key cleanly without blocking.
	k2, err := pool.Acquire()
	if err != nil || k2 == nil {
		t.Fatalf("second pool.Acquire() failed: %v", err)
	}
	if k1 == k2 {
		t.Fatalf("expected distinct SealedTallyKey instances from pool")
	}
	for i, k := range []*nex.SealedTallyKey{k1, k2} {
		if bits := new(big.Int).SetBytes(k.PublicKey()).BitLen(); bits != 3072 {
			t.Fatalf("acquired key[%d] modulus = %d bits, want 3072", i, bits)
		}
	}
	if !testing.Short() && slices.Equal(k1.PublicKey(), k2.PublicKey()) {
		t.Fatalf("expected distinct live 3072-bit Paillier moduli from pool")
	}
	pool.Release(k2)

	// Verify OpenAccord(sealed_paillier) does not hold ls.mu while acquiring a Paillier key
	// (even if validation fails after acquiring, the unused key is recycled safely).
	mgr, _, sid, coordConv, _ := setupAccordTestSwarm(t, "v1", "v2")
	WarmPaillierKeyPool()
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "sealed_bad_voter",
		Purpose:      "Should reject unknown voter after lock-free keygen",
		Privacy:      BallotPrivacyTwoPhaseSealed,
		Voters:       []string{"v1", "nonexistent_voter"},
		Options:      []AccordOptionSpec{{ID: "opt_a", Title: "A"}},
	}); err == nil {
		t.Fatalf("expected error for unknown voter")
	}
}

func TestPaillierPool_PreWarmFourKeys_ConcurrentAcquireRelease(t *testing.T) {
	// 1. Env parsing & clamping (default 8, clamp 1..8).
	t.Setenv("NECTERE_PAILLIER_KEY_POOL_SIZE", "")
	if got := PaillierKeyPoolSizeFromEnv(); got != 8 {
		t.Fatalf("default PaillierKeyPoolSizeFromEnv = %d, want 8", got)
	}
	t.Setenv("NECTERE_PAILLIER_KEY_POOL_SIZE", "6")
	if got := PaillierKeyPoolSizeFromEnv(); got != 6 {
		t.Fatalf("PaillierKeyPoolSizeFromEnv(6) = %d, want 6", got)
	}
	t.Setenv("NECTERE_PAILLIER_KEY_POOL_SIZE", "0")
	if got := PaillierKeyPoolSizeFromEnv(); got != 1 {
		t.Fatalf("PaillierKeyPoolSizeFromEnv(0) = %d, want 1", got)
	}
	t.Setenv("NECTERE_PAILLIER_KEY_POOL_SIZE", "42")
	if got := PaillierKeyPoolSizeFromEnv(); got != 8 {
		t.Fatalf("PaillierKeyPoolSizeFromEnv(42) = %d, want 8", got)
	}

	// 2. Bounded concurrency semaphore verification under -race using fresh isolated
	// restored 3072-bit keys (zero pointer aliasing, zero repeated prime searches).
	var activeKeygen atomic.Int32
	var maxObserved atomic.Int32
	var totalGenerated atomic.Int32
	semPool := v3.NewPaillierKeyPoolForTesting(6, 2, func() (*nex.SealedTallyKey, error) {
		cur := activeKeygen.Add(1)
		for {
			prev := maxObserved.Load()
			if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		activeKeygen.Add(-1)
		totalGenerated.Add(1)
		return restoreSharedTestPaillierKey3072()
	})
	semPool.Warm()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := semPool.Stats()
		if st.Available == 6 && st.InFlight == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	st := semPool.Stats()
	if st.Capacity != 6 || st.Available != 6 || st.MaxConcurrentKeygen != 2 {
		t.Fatalf("expected 6/6 warmed keys with sem=2, got %+v", st)
	}
	if maxObserved.Load() > 2 {
		t.Fatalf("concurrent keygen exceeded semaphore bound 2: maxObserved=%d", maxObserved.Load())
	}
	if totalGenerated.Load() != 6 {
		t.Fatalf("expected 6 keys generated during semaphore warm, got %d", totalGenerated.Load())
	}

	// 3. A warm acquisition must complete even when replacement keys cannot be
	// generated. Block refills after the four keys are available.
	// Short runs restore four fresh isolated 3072-bit copies; non-short runs
	// (including the live-crypto CI job) generate four distinct live 3072-bit keys.
	var generated atomic.Int32
	stopRefill := make(chan struct{})
	defer close(stopRefill)
	realPool := v3.NewPaillierKeyPoolForTesting(4, 2, func() (*nex.SealedTallyKey, error) {
		if generated.Add(1) <= 4 {
			if testing.Short() {
				return restoreSharedTestPaillierKey3072()
			}
			return nex.NewSealedTallyKey(3072)
		}
		<-stopRefill
		return nil, errors.New("test finished")
	})
	realPool.Warm()
	deadline = time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if realPool.Stats().Available == 4 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if got := realPool.Stats().Available; got != 4 {
		t.Fatalf("expected 4 pre-warmed 3072-bit Paillier keys, got %d", got)
	}

	type acquisition struct {
		key *nex.SealedTallyKey
		err error
	}
	keys := make([]*nex.SealedTallyKey, 4)
	results := make(chan acquisition, len(keys))
	for range keys {
		go func() {
			key, err := realPool.Acquire()
			results <- acquisition{key, err}
		}()
	}
	// Guard against a deadlock without timing goroutine scheduling under -race.
	timeout := time.After(5 * time.Second)
	for i := range keys {
		select {
		case result := <-results:
			if result.err != nil {
				t.Fatalf("concurrent Acquire failed: %v", result.err)
			}
			keys[i] = result.key
		case <-timeout:
			t.Fatalf("only %d warm acquisitions completed while refills were blocked", i)
		}
	}
	if got := realPool.Stats().Available; got != 0 {
		t.Fatalf("expected all four warm keys to be consumed, got %d remaining", got)
	}

	// Verify all 4 acquired keys are distinct pointers before touching PublicKey()
	// (calling PublicKey marks a SealedTallyKey exposed, causing Release to wipe
	// instead of pooling it).
	seenPtr := make(map[*nex.SealedTallyKey]bool, 4)
	for i, k := range keys {
		if k == nil {
			t.Fatalf("key[%d] is nil", i)
		}
		if seenPtr[k] {
			t.Fatalf("aliased SealedTallyKey pointer returned at index %d", i)
		}
		seenPtr[k] = true
	}

	// Releasing an unexposed key returns it cleanly to the pool without triggering a refill.
	realPool.Release(keys[0])
	if got := realPool.Stats().Available; got != 1 {
		t.Fatalf("expected one released unexposed key, got %d available", got)
	}
	reacquired, err := realPool.Acquire()
	if err != nil {
		t.Fatalf("re-acquire failed: %v", err)
	}
	if reacquired != keys[0] {
		t.Fatalf("expected re-acquired key %p to match released key %p", reacquired, keys[0])
	}
	if got := realPool.Stats().Available; got != 0 {
		t.Fatalf("expected pool empty after re-acquiring released key, got %d available", got)
	}

	// Verify all 4 acquired keys are valid 3072-bit keys (and have distinct live
	// moduli in non-short mode), then verify Release wipes exposed keys rather than pooling them.
	seenPub := make(map[string]bool, 4)
	for i, k := range keys {
		if bits := new(big.Int).SetBytes(k.PublicKey()).BitLen(); bits != 3072 {
			t.Fatalf("key[%d] modulus = %d bits, want 3072", i, bits)
		}
		if !testing.Short() {
			pubHash := nex.Hash(k.PublicKey())
			if seenPub[pubHash] {
				t.Fatalf("duplicate live Paillier key returned at index %d", i)
			}
			seenPub[pubHash] = true
		}
	}
	realPool.Release(keys[1])
	if !keys[1].IsWiped() {
		t.Fatalf("expected released exposed key to be wiped")
	}
	if got := realPool.Stats().Available; got != 0 {
		t.Fatalf("expected exposed released key not to re-enter pool, got %d available", got)
	}
}
