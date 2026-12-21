package resources

import (
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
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
	if DefaultSoftQuotaFloorPct != 4.0 || Default3PSoftQuotaFloorPct != 4.0 || DefaultNon3PSoftQuotaFloorPct != 0.0 ||
		Default3PHardQuotaFloorPct != 2.0 || DefaultNon3PHardQuotaFloorPct != 0.0 ||
		EnvSoftQuotaFloorPct != "NECTERE_SOFT_QUOTA_FLOOR_PCT" {
		t.Fatalf("unexpected defaults: soft=%v 3pSoft=%v non3pSoft=%v 3pHard=%v non3pHard=%v env=%q",
			DefaultSoftQuotaFloorPct, Default3PSoftQuotaFloorPct, DefaultNon3PSoftQuotaFloorPct,
			Default3PHardQuotaFloorPct, DefaultNon3PHardQuotaFloorPct, EnvSoftQuotaFloorPct)
	}
	t.Setenv(Env3PHardFloorPct, "")
	t.Setenv(EnvGeminiHardFloorPct, "")
	t.Setenv(EnvNon3PHardFloorPct, "")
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
	if got := SoftQuotaFloorPctForFamily("anthropic"); got != 4.0 {
		t.Fatalf("SoftQuotaFloorPctForFamily(anthropic) = %v, want 4.0", got)
	}
	if got := SoftQuotaFloorPctForFamily("openai"); got != 4.0 {
		t.Fatalf("SoftQuotaFloorPctForFamily(openai) = %v, want 4.0", got)
	}
	if got := SoftQuotaFloorPctForFamily("google"); got != 0.0 {
		t.Fatalf("SoftQuotaFloorPctForFamily(google) = %v, want 0.0", got)
	}
	if got := HardFloorPctForFamily("anthropic"); got != 2.0 {
		t.Fatalf("HardFloorPctForFamily(anthropic) = %v, want 2.0", got)
	}
	if got := HardFloorPctForFamily("openai"); got != 2.0 {
		t.Fatalf("HardFloorPctForFamily(openai) = %v, want 2.0", got)
	}
	if got := HardFloorPctForFamily("google"); got != 0.0 {
		t.Fatalf("HardFloorPctForFamily(google) = %v, want 0.0", got)
	}
	t.Setenv(EnvGeminiHardFloorPct, "1.5")
	if got := HardFloorPctForFamily("google"); got != 1.5 {
		t.Fatalf("HardFloorPctForFamily(google) with env = %v, want 1.5", got)
	}
	t.Setenv(EnvGeminiHardFloorPct, "")
	t.Setenv(EnvNon3PHardFloorPct, "1.25")
	if got := HardFloorPctForFamily("google"); got != 1.25 {
		t.Fatalf("HardFloorPctForFamily(google) with non3p env = %v, want 1.25", got)
	}
	t.Setenv(EnvNon3PHardFloorPct, "")
	t.Setenv(Env3PHardFloorPct, "3.5")
	if got := HardFloorPctForFamily("anthropic"); got != 3.5 {
		t.Fatalf("HardFloorPctForFamily(anthropic) with env = %v, want 3.5", got)
	}
	t.Setenv(Env3PHardFloorPct, "")

	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fam := NewFamilyAdmission(32)
	fam.SetClockForTests(func() time.Time { return now })
	// Google defaults to 0% soft/hard floor: 0.1% stays open and unshrunk; 0.0% freezes.
	for _, pct := range []float64{10, 4.0, 3.5, 0.1} {
		fam.UpdateObservations([]FamilyObservation{{Family: "google", QuotaKnown: true, QuotaPct: pct}})
		if got := fam.Window("google"); got != 16 || fam.IsFrozen("google") {
			t.Fatalf("google at %.1f%% unexpectedly shrunk/froze: win=%d frozen=%v", pct, got, fam.IsFrozen("google"))
		}
	}
	fam.UpdateObservations([]FamilyObservation{{Family: "google", QuotaKnown: true, QuotaPct: 0.0}})
	if !fam.IsFrozen("google") {
		t.Fatal("google at 0.0% must freeze")
	}

	// Anthropic preserves 4% soft floor and 2% hard floor.
	fam.UpdateObservations([]FamilyObservation{{Family: "anthropic", QuotaKnown: true, QuotaPct: 10}})
	if got := fam.Window("anthropic"); got != 16 || fam.IsFrozen("anthropic") {
		t.Fatalf("anthropic window shrunk/froze at 10%%: win=%d frozen=%v", got, fam.IsFrozen("anthropic"))
	}
	fam.UpdateObservations([]FamilyObservation{{Family: "anthropic", QuotaKnown: true, QuotaPct: 4.0}})
	if got := fam.Window("anthropic"); got != 16 || fam.IsFrozen("anthropic") {
		t.Fatalf("anthropic window shrunk/froze at exact 4%% floor: win=%d frozen=%v", got, fam.IsFrozen("anthropic"))
	}
	fam.UpdateObservations([]FamilyObservation{{Family: "anthropic", QuotaKnown: true, QuotaPct: 3.5}})
	if got := fam.Window("anthropic"); got >= 16 || fam.IsFrozen("anthropic") {
		t.Fatalf("anthropic window did not shrink (or froze early) at 3.5%%: win=%d frozen=%v", got, fam.IsFrozen("anthropic"))
	}
	fam.UpdateObservations([]FamilyObservation{{Family: "anthropic", QuotaKnown: true, QuotaPct: 2.0}})
	if !fam.IsFrozen("anthropic") {
		t.Fatal("anthropic at 2.0% must freeze")
	}

	b := NewBucketAdmission(32, nil, nil)
	b.SetClockForTests(func() time.Time { return now })
	models := []lsclient.ModelInfo{{ModelEnum: "M1", Label: "M1", QuotaKnown: true}}
	obsFam := func(bid, family string, pct float64) BucketObservations {
		return BucketObservations{
			ByBucket: map[string]BucketObservation{
				bid: {Meta: BucketMeta{BucketID: bid, Family: family, Unit: "calls"}, AnyEnabled: true, QuotaKnown: true, QuotaPct: pct},
			},
		}
	}
	// Google bucket: 0.1% is not degraded and does not shrink; 0.0% is degraded.
	for _, pct := range []float64{10.0, 4.0, 3.5, 0.1} {
		b.UpdateObservations(models, obsFam("b1", "google", pct), now)
		if st, _ := b.Status("b1"); st.Window != 16 || b.IsBucketDegradedQuota("b1") {
			t.Fatalf("google bucket unexpectedly degraded/shrunk at %.1f%%: st=%+v degraded=%v", pct, st, b.IsBucketDegradedQuota("b1"))
		}
	}
	b.UpdateObservations(models, obsFam("b1", "google", 0.0), now)
	if !b.IsBucketDegradedQuota("b1") {
		t.Fatal("expected google bucket degraded at 0.0%")
	}

	// Anthropic bucket preserves 4.0% soft floor.
	b.UpdateObservations(models, obsFam("b-anth", "anthropic", 10.0), now)
	if st, _ := b.Status("b-anth"); st.Window != 16 || b.IsBucketDegradedQuota("b-anth") {
		t.Fatalf("anthropic bucket unexpectedly degraded/shrunk at 10%%: st=%+v degraded=%v", st, b.IsBucketDegradedQuota("b-anth"))
	}
	b.UpdateObservations(models, obsFam("b-anth", "anthropic", 4.0), now)
	if !b.IsBucketDegradedQuota("b-anth") {
		t.Fatal("expected anthropic bucket degraded at exact 4.0% soft floor")
	}
	if st, _ := b.Status("b-anth"); st.Window != 16 {
		t.Fatalf("anthropic bucket window shrunk at exact 4.0%%: got %d, want 16", st.Window)
	}
	b.UpdateObservations(models, obsFam("b-anth", "anthropic", 3.5), now)
	if st, _ := b.Status("b-anth"); st.Window >= 16 || !b.IsBucketDegradedQuota("b-anth") {
		t.Fatalf("expected anthropic bucket degraded and window shrunk at 3.5%%: st=%+v", st)
	}

	// Explicit NECTERE_SOFT_QUOTA_FLOOR_PCT overrides all families including Google.
	t.Setenv(EnvSoftQuotaFloorPct, "12")
	now = now.Add(5 * time.Second)
	b2 := NewBucketAdmission(32, nil, nil)
	b2.SetClockForTests(func() time.Time { return now })
	b2.UpdateObservations(models, obsFam("b1", "google", 10.0), now)
	if st, _ := b2.Status("b1"); st.Window >= 16 || !b2.IsBucketDegradedQuota("b1") {
		t.Fatalf("expected env override 12%% to degrade/shrink google bucket at 10%%: st=%+v", st)
	}
	fam2 := NewFamilyAdmission(32)
	fam2.SetClockForTests(func() time.Time { return now })
	fam2.UpdateObservations([]FamilyObservation{{Family: "google", QuotaKnown: true, QuotaPct: 10}})
	if got := fam2.Window("google"); got >= 16 {
		t.Fatalf("expected env override 12%% to shrink google family window at 10%%: got %d", got)
	}
}

func TestStaleHostObservationsAndReplacementWorkerFencing(t *testing.T) {
	t.Setenv(EnvSoftQuotaFloorPct, "")
	base := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)

	// 1. BucketAdmission fences out-of-order sequences and stale timestamps.
	b := NewBucketAdmission(32, nil, nil)
	b.SetClockForTests(func() time.Time { return base })
	modelsOld := []lsclient.ModelInfo{{ModelEnum: "M_OLD", Label: "Old", QuotaKnown: true, QuotaPct: 1.0}}
	modelsNew := []lsclient.ModelInfo{{ModelEnum: "M_NEW", Label: "New", QuotaKnown: true, QuotaPct: 80.0}}
	makeObs := func(pct float64, frozen bool) BucketObservations {
		return BucketObservations{
			ByBucket: map[string]BucketObservation{
				"b1": {Meta: BucketMeta{BucketID: "b1", Family: "google", Unit: "calls"}, AnyEnabled: true, QuotaKnown: true, QuotaPct: pct, Frozen: frozen},
			},
		}
	}

	seqOld := b.BeginObservation()
	seqNew := b.BeginObservation()
	if !b.UpdateObservationsSeq(seqNew, modelsNew, makeObs(80.0, false), base.Add(10*time.Second)) {
		t.Fatal("newer bucket observation should apply")
	}
	// Late stale observation (even with newer wall-clock delivery time) must be rejected.
	if b.UpdateObservationsSeq(seqOld, modelsOld, makeObs(1.0, true), base.Add(20*time.Second)) {
		t.Fatal("stale sequence bucket observation must be rejected")
	}
	if b.IsBucketFrozen("b1") {
		t.Fatal("stale bucket observation froze healthy bucket")
	}
	if st, ok := b.Status("b1"); !ok || st.QuotaPct != 80.0 || st.Window != 16 {
		t.Fatalf("stale bucket observation mutated bucket state: %+v", st)
	}
	if snap := b.ModelsSnapshot(); len(snap) != 1 || snap[0].ModelEnum != "M_NEW" {
		t.Fatalf("stale bucket observation overwrote models snapshot: %+v", snap)
	}
	// Stale failure cannot wipe the newer live snapshot either.
	if b.ForgetModelsSnapshotSeq(seqOld) {
		t.Fatal("stale ForgetModelsSnapshotSeq must be rejected")
	}
	if snap := b.ModelsSnapshot(); len(snap) != 1 || snap[0].ModelEnum != "M_NEW" {
		t.Fatalf("stale forget wiped live snapshot: %+v", snap)
	}
	// Direct older-timestamp update must also be ignored.
	b.UpdateObservations(modelsOld, makeObs(0.5, true), base.Add(5*time.Second))
	if b.IsBucketFrozen("b1") {
		t.Fatal("older timestamp bucket observation froze healthy bucket")
	}

	// 2. FamilyAdmission fences out-of-order sequences and stale timestamps.
	f := NewFamilyAdmission(32)
	f.SetClockForTests(func() time.Time { return base })
	fSeqOld := f.BeginObservation()
	fSeqNew := f.BeginObservation()
	if !f.UpdateObservationsSeq(fSeqNew, []FamilyObservation{{Family: "google", QuotaKnown: true, QuotaPct: 90}}, base.Add(10*time.Second)) {
		t.Fatal("newer family observation should apply")
	}
	if f.UpdateObservationsSeq(fSeqOld, []FamilyObservation{{Family: "google", QuotaKnown: true, QuotaPct: 0}}, base.Add(20*time.Second)) {
		t.Fatal("stale sequence family observation must be rejected")
	}
	if f.IsFrozen("google") || f.Window("google") != 16 {
		t.Fatalf("stale family observation mutated state: frozen=%v window=%d", f.IsFrozen("google"), f.Window("google"))
	}
	if f.UpdateObservationsSeq(0, []FamilyObservation{{Family: "google", QuotaKnown: true, QuotaPct: 0}}, base.Add(5*time.Second)) {
		t.Fatal("older timestamp family observation must be rejected")
	}
	if f.IsFrozen("google") {
		t.Fatal("older timestamp froze healthy family")
	}

	// 3. Duplicate release and stale generation release cannot affect a replacement worker's quota capacity.
	book := NewTaskReservations()
	gen1 := Scope{SwarmID: "s1", TaskName: "t1", Generation: 1, Operation: 1}
	gen2 := Scope{SwarmID: "s1", TaskName: "t1", Generation: 2, Operation: 2}
	q1, err := ReserveQuota("b1", "google", false, b, f)
	if err != nil {
		t.Fatal(err)
	}
	book.SetQuota(gen1, q1)
	q2, err := ReserveQuota("b1", "google", false, b, f)
	if err != nil {
		t.Fatal(err)
	}
	book.SetQuota(gen2, q2) // releases gen1 once and installs gen2
	// Duplicate releases on old token and stale generation release must leave gen2's in-flight slot intact.
	q1.Release(true)
	q1.Release(true)
	book.ReleaseQuota("s1", "t1", 1, true)
	if st, _ := b.Status("b1"); st.InFlight != 1 || f.InFlight("google") != 1 || st.Window != 16 || f.Window("google") != 16 {
		t.Fatalf("stale/duplicate release affected replacement worker: bucket=%+v famInFlight=%d famWin=%d", st, f.InFlight("google"), f.Window("google"))
	}
	book.ReleaseQuota("s1", "t1", 2, false)
	book.ReleaseQuota("s1", "t1", 2, false)
	if st, _ := b.Status("b1"); st.InFlight != 0 || f.InFlight("google") != 0 {
		t.Fatalf("replacement release leaked capacity: bucket=%+v famInFlight=%d", st, f.InFlight("google"))
	}
}

func TestBucketAdmission_FrozenBucketNotUnfrozenByUnknownSameWindow(t *testing.T) {
	now := time.Date(2026, 12, 15, 18, 25, 0, 0, time.UTC)
	reset := now.Add(6 * time.Hour)
	ba := NewBucketAdmission(32, nil, nil)
	curNow := now
	ba.SetClockForTests(func() time.Time { return curNow })
	meta := BucketMeta{BucketID: "b-flash", Family: "google", Unit: "calls"}
	models := []lsclient.ModelInfo{{ModelEnum: "M1", Label: "Flash", BucketID: "b-flash", QuotaKnown: true, QuotaPct: 1.5, ResetTime: reset.Format(time.RFC3339)}}
	ba.UpdateObservationsSeq(1, models, BucketObservations{
		ByBucket: map[string]BucketObservation{
			"b-flash": {Meta: meta, AnyEnabled: true, QuotaKnown: true, QuotaPct: 1.5, ResetAt: reset, Frozen: true},
		},
	}, now)
	// Proto3-omitted zero arriving as QuotaKnown=false with the same unexpired reset must keep the bucket frozen at 0%.
	models[0].QuotaKnown = false
	models[0].QuotaPct = 0
	curNow = now.Add(time.Minute)
	ba.UpdateObservationsSeq(2, models, BucketObservations{
		ByBucket: map[string]BucketObservation{
			"b-flash": {Meta: meta, AnyEnabled: true, QuotaKnown: false, QuotaPct: 0, ResetAt: reset, Frozen: false},
		},
	}, curNow)
	st, ok := ba.Status("b-flash")
	if !ok || !st.Frozen || !st.QuotaKnown || st.QuotaPct != 0 {
		t.Fatalf("expected frozen 0%% bucket in same window, got ok=%v st=%+v", ok, st)
	}
	// Once the reset window passes, an expired observation clears the freeze.
	curNow = reset.Add(time.Second)
	ba.UpdateObservationsSeq(3, models, BucketObservations{
		ByBucket: map[string]BucketObservation{
			"b-flash": {Meta: meta, AnyEnabled: true, QuotaKnown: false, Expired: true},
		},
	}, curNow)
	st, _ = ba.Status("b-flash")
	if st.Frozen || st.QuotaKnown {
		t.Fatalf("expected freeze cleared after reset expiry, got st=%+v", st)
	}
}
