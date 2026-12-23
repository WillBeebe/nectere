package elastic

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestElasticFariBoundsAndUTF8Regression(t *testing.T) {
	// 1) Multi-byte and invalid UTF-8 across byte boundary 128 must never split runes or panic.
	bad := strings.Repeat("é", 80) + "\xff\xfe" + "🚀"
	clamped := elasticClamp(bad, 128)
	if !utf8.ValidString(clamped) || len(clamped) > 128 {
		t.Fatalf("elasticClamp returned invalid UTF-8 or >128B: len=%d valid=%v", len(clamped), utf8.ValidString(clamped))
	}
	if got := reasonForLimitingDimension(bad); got == "" {
		t.Fatalf("expected non-empty reason code")
	}

	// 2) >256 candidates across >128 distinct roots must not overflow step budget or panic.
	ranked := make([]RankedCandidate, 300)
	bases := make(map[string]int, 150)
	for i := range ranked {
		rootID := fmt.Sprintf("root-%03d-%s", i%150, strings.Repeat("é", 70))
		bases[rootID] = i % 3
		ranked[i] = RankedCandidate{
			Tier:          1,
			EffectiveBand: contract.PriorityNormal,
			RootSwarmID:   rootID,
			CanonicalKey:  fmt.Sprintf("%s/task-%03d", rootID, 300-i),
			Candidate:     contract.AdmissionCandidate{EnqueuedSeq: uint64(300 - i)},
		}
	}
	assignOrdinalsAndSort(ranked, bases)
	if len(ranked) != 300 {
		t.Fatalf("expected 300 ranked candidates, got %d", len(ranked))
	}

	// 3) subtractVectorClamped at 128 accels (Fari path) and 150 accels (fallback path).
	// Each GPU starts with Count=2 (smallest model wins deterministically); n wildcards of
	// Count=1 drain n/2 GPUs completely to 0, leaving n-n/2 GPUs with Count=2 (total count = n).
	for _, n := range []int{128, 150} {
		freeAcc := make([]contract.AcceleratorReq, n)
		usedAcc := make([]contract.AcceleratorReq, n)
		for i := 0; i < n; i++ {
			freeAcc[i] = contract.AcceleratorReq{Model: fmt.Sprintf("gpu-%03d", i), Count: 2, MinVRAMMiB: 24576}
			usedAcc[i] = contract.AcceleratorReq{Model: "", Count: 1, MinVRAMMiB: 16384}
		}
		rem := subtractVectorClamped(
			contract.ResourceVector{CPUMilli: 10000, MemoryMiB: 20480, Accelerators: freeAcc},
			contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192, Accelerators: usedAcc},
		)
		var totalCount int64
		for _, a := range rem.Accelerators {
			totalCount += a.Count
		}
		wantLen := n - n/2
		if rem.CPUMilli != 6000 || rem.MemoryMiB != 12288 || len(rem.Accelerators) != wantLen || totalCount != int64(n) {
			t.Fatalf("n=%d unexpected remainder: cpu=%d mem=%d accels=%d (want %d) totalCount=%d (want %d)",
				n, rem.CPUMilli, rem.MemoryMiB, len(rem.Accelerators), wantLen, totalCount, n)
		}
		if rem.Accelerators[0].Model != fmt.Sprintf("gpu-%03d", n/2) {
			t.Fatalf("n=%d expected lowest remaining model gpu-%03d, got %s", n, n/2, rem.Accelerators[0].Model)
		}
	}
}
