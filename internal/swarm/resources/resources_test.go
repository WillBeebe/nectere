package resources

import (
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/chargeledger"
)

func testRoot(id string, members, active int) *RootResources {
	return NewRootResources(id, model.RecursionPolicy{MaxTreeMembers: members, MaxActiveSwarms: 4, MaxConcurrentActive: active}, model.TreeBudget{MaxTokens: 100}, time.Unix(100, 0))
}
func TestRootAndHostCapacityScopesAndReservations(t *testing.T) {
	rootA, rootB, host := testRoot("a", 2, 1), testRoot("b", 2, 1), NewHostActive()
	scope := Scope{SwarmID: "a", TaskName: "task", Generation: 1, Operation: 1}
	first, err := ReserveExecution(scope, "conv-a", rootA, host, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ReserveExecution(Scope{SwarmID: "b", TaskName: "task", Generation: 1, Operation: 1}, "conv-b", rootB, host, 1); err == nil {
		t.Fatal("separate root bypassed host capacity")
	}
	if rootB.ConcurrentActiveCount() != 0 {
		t.Fatal("host failure leaked root reservation")
	}
	if _, err = ReserveExecution(Scope{SwarmID: "a", TaskName: "other", Generation: 1, Operation: 2}, "conv-other", rootA, host, 4); err == nil {
		t.Fatal("host capacity bypassed root capacity")
	}
	// Shared conversation references consume one host slot, but retain scope identity.
	nextScope := scope
	nextScope.Generation = 2
	nextScope.Operation = 2
	next, err := ReserveExecution(nextScope, "conv-a", rootA, host, 1)
	if err != nil {
		t.Fatal(err)
	}
	first.Release()
	first.Release()
	if host.Count() != 1 || rootA.ConcurrentActiveCount() != 1 {
		t.Fatal("old completion released successor scope")
	}
	next.Release()
	if host.Count() != 0 || rootA.ConcurrentActiveCount() != 0 {
		t.Fatal("reservation release leaked capacity")
	}
	slots, err := rootA.ReserveTreeMemberSlots(2)
	if err != nil {
		t.Fatal(err)
	}
	slots.Commit("a", "shared")
	slots.Commit("a-child", "shared")
	slots.Release()
	slots.Release()
	if rootA.UniqueMemberCount() != 1 || rootA.PendingSlotCount() != 0 {
		t.Fatal("unique shared member accounting changed")
	}
	if _, err = rootA.ReserveTreeMemberSlots(2); err == nil {
		t.Fatal("member capacity not enforced")
	}
}
func TestQuotaReservationFailureAndDuplicateRelease(t *testing.T) {
	b := NewBucketAdmission(4, nil, nil)
	f := NewFamilyAdmission(4)
	f.UpdateObservations([]FamilyObservation{{Family: "google", QuotaKnown: true, QuotaPct: 0}})
	if _, err := ReserveQuota("bucket", "google", false, b, f); err == nil {
		t.Fatal("family freeze did not reject")
	}
	if st, _ := b.Status("bucket"); st.InFlight != 0 {
		t.Fatal("family failure leaked bucket slot")
	}
	f.UpdateObservations([]FamilyObservation{{Family: "google", QuotaKnown: true, QuotaPct: 100}})
	first, err := ReserveQuota("bucket", "google", false, b, f)
	if err != nil {
		t.Fatal(err)
	}
	second, err := ReserveQuota("bucket", "google", false, b, f)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ReserveQuota("bucket", "google", false, b, f); err == nil {
		t.Fatal("bucket window not enforced")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() { defer wg.Done(); first.Release(false) }()
	}
	wg.Wait()
	if st, _ := b.Status("bucket"); st.InFlight != 1 || f.InFlight("google") != 1 {
		t.Fatal("duplicate completion released another allocation")
	}
	second.Release(false)
}

type testBudgetSigner struct{ key ed25519.PrivateKey }

func (s testBudgetSigner) Transfer(l *chargeledger.ScopeLedger, a, b string, n uint64) (chargeledger.SignedScopeReceipt, error) {
	return l.Transfer(a, b, n, s.key)
}
func (s testBudgetSigner) Reclaim(l *chargeledger.ScopeLedger, a, b string, n uint64) (chargeledger.SignedScopeReceipt, error) {
	return l.Reclaim(a, b, n, s.key)
}
func (s testBudgetSigner) ReclaimAll(l *chargeledger.ScopeLedger, a, b string) (chargeledger.SignedScopeReceipt, error) {
	return l.ReclaimAll(a, b, s.key)
}
func TestBudgetOwnerSignedConservation(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer := testBudgetSigner{key}
	r := testRoot("root", 10, 10)
	r.RegisterSwarm("root", "", nil, true, time.Unix(100, 0))
	r.RegisterSwarm("child", "root", nil, true, time.Unix(100, 0))
	receipt, err := r.AllocateChildBudget("root", "child", 40, signer)
	if err != nil || receipt == nil {
		t.Fatalf("allocate: %v", err)
	}
	if got := r.BudgetSnapshot(); got.AllocatedTokens != 40 || got.LedgerSeq != 1 {
		t.Fatalf("budget=%+v", got)
	}
	_, _, _, _, err = r.ExecuteBudgetTransfer("transfer", "root", "child", 61, signer, pub)
	if !errors.Is(err, chargeledger.ErrConservation) {
		t.Fatalf("overflow=%v", err)
	}
	if got := r.BudgetSnapshot(); got.AllocatedTokens != 40 || got.LedgerSeq != 1 {
		t.Fatal("failed transfer mutated budget")
	}
	if _, err = r.ReclaimChildBudget("child", "root", signer); err != nil {
		t.Fatal(err)
	}
	_, snap, total, receipts, err := r.ExecuteBudgetTransfer("status", "root", "root", 0, signer, pub)
	if err != nil || total != 0 || len(receipts) != 2 || snap.Seq != 2 {
		t.Fatalf("reclaim conservation total=%d receipts=%d seq=%d err=%v", total, len(receipts), snap.Seq, err)
	}
}

func TestTaskReservationsFenceLateReleaseAndInstall(t *testing.T) {
	host, root, book := NewHostActive(), testRoot("root", 4, 4), NewTaskReservations()
	older := Scope{SwarmID: "root", TaskName: "task", Generation: 1, Operation: 1}
	newer := older
	newer.Generation = 2
	newer.Operation = 2
	oldToken, err := ReserveExecution(older, "old", root, host, 4)
	if err != nil {
		t.Fatal(err)
	}
	book.SetExecution(older, oldToken)
	newToken, err := ReserveExecution(newer, "new", root, host, 4)
	if err != nil {
		t.Fatal(err)
	}
	book.SetExecution(newer, newToken)
	book.ReleaseExecution("root", "task", 1)
	if host.Count() != 1 || root.ConcurrentActiveCount() != 1 {
		t.Fatal("late release removed current allocation")
	}
	late, err := ReserveExecution(older, "late", root, host, 4)
	if err != nil {
		t.Fatal(err)
	}
	book.SetExecution(older, late)
	if host.Count() != 1 || root.ConcurrentActiveCount() != 1 {
		t.Fatal("late install replaced or leaked current allocation")
	}
	book.ReleaseExecution("root", "task", 2)
	book.ReleaseExecution("root", "task", 2)
	if host.Count() != 0 || root.ConcurrentActiveCount() != 0 {
		t.Fatal("release leaked reservation")
	}
}

func TestSoftQuotaFloorPctAndAdmissionThreshold(t *testing.T) {
	if DefaultSoftQuotaFloorPct != 4.0 || EnvSoftQuotaFloorPct != "NECTERE_SOFT_QUOTA_FLOOR_PCT" {
		t.Fatalf("unexpected defaults: floor=%v env=%q", DefaultSoftQuotaFloorPct, EnvSoftQuotaFloorPct)
	}
	for _, tc := range []struct {
		env  string
		want float64
	}{
		{"", DefaultSoftQuotaFloorPct},
		{"  ", DefaultSoftQuotaFloorPct},
		{"bad", DefaultSoftQuotaFloorPct},
		{"NaN", DefaultSoftQuotaFloorPct},
		{"Inf", DefaultSoftQuotaFloorPct},
		{"-Inf", DefaultSoftQuotaFloorPct},
		{"-5", 0},
		{"125", 100},
		{"7.5", 7.5},
	} {
		t.Setenv(EnvSoftQuotaFloorPct, tc.env)
		if got := SoftQuotaFloorPct(); got != tc.want {
			t.Fatalf("SoftQuotaFloorPct(%q) = %v, want %v", tc.env, got, tc.want)
		}
	}
	t.Setenv(EnvSoftQuotaFloorPct, "")

	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fam := NewFamilyAdmission(32)
	fam.SetClockForTests(func() time.Time { return now })
	fam.UpdateObservations([]FamilyObservation{{Family: "google", QuotaKnown: true, QuotaPct: 10}})
	if got := fam.Window("google"); got != 16 {
		t.Fatalf("family window shrunk at 10%% above 4%% floor: got %d, want 16", got)
	}
	fam.UpdateObservations([]FamilyObservation{{Family: "google", QuotaKnown: true, QuotaPct: 4.0}})
	if got := fam.Window("google"); got != 16 {
		t.Fatalf("family window shrunk at exact 4%% floor: got %d, want 16", got)
	}
	fam.UpdateObservations([]FamilyObservation{{Family: "google", QuotaKnown: true, QuotaPct: 3.5}})
	if got := fam.Window("google"); got >= 16 {
		t.Fatalf("family window did not shrink at 3.5%% below 4%% floor: got %d", got)
	}

	b := NewBucketAdmission(32, nil, nil)
	b.SetClockForTests(func() time.Time { return now })
	models := []lsclient.ModelInfo{{ModelEnum: "M1", Label: "M1", QuotaKnown: true}}
	obs := func(pct float64) BucketObservations {
		return BucketObservations{
			ByBucket: map[string]BucketObservation{
				"b1": {Meta: BucketMeta{BucketID: "b1", Family: "google", Unit: "calls"}, AnyEnabled: true, QuotaKnown: true, QuotaPct: pct},
			},
		}
	}
	b.UpdateObservations(models, obs(10.0), now)
	if st, _ := b.Status("b1"); st.Window != 16 || b.IsBucketDegradedQuota("b1") {
		t.Fatalf("bucket unexpectedly degraded/shrunk at 10%%: st=%+v degraded=%v", st, b.IsBucketDegradedQuota("b1"))
	}
	b.UpdateObservations(models, obs(4.0), now)
	if !b.IsBucketDegradedQuota("b1") {
		t.Fatal("expected bucket degraded at exact 4.0% soft floor")
	}
	if st, _ := b.Status("b1"); st.Window != 16 {
		t.Fatalf("bucket window shrunk at exact 4.0%%: got %d, want 16", st.Window)
	}
	b.UpdateObservations(models, obs(3.5), now)
	if st, _ := b.Status("b1"); st.Window >= 16 || !b.IsBucketDegradedQuota("b1") {
		t.Fatalf("expected bucket degraded and window shrunk at 3.5%%: st=%+v", st)
	}

	t.Setenv(EnvSoftQuotaFloorPct, "12")
	now = now.Add(5 * time.Second)
	b2 := NewBucketAdmission(32, nil, nil)
	b2.SetClockForTests(func() time.Time { return now })
	b2.UpdateObservations(models, obs(10.0), now)
	if st, _ := b2.Status("b1"); st.Window >= 16 || !b2.IsBucketDegradedQuota("b1") {
		t.Fatalf("expected env override 12%% to degrade/shrink bucket at 10%%: st=%+v", st)
	}
	fam2 := NewFamilyAdmission(32)
	fam2.SetClockForTests(func() time.Time { return now })
	fam2.UpdateObservations([]FamilyObservation{{Family: "google", QuotaKnown: true, QuotaPct: 10}})
	if got := fam2.Window("google"); got >= 16 {
		t.Fatalf("expected env override 12%% to shrink family window at 10%%: got %d", got)
	}
}
