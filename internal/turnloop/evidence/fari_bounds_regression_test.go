package evidence

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestEvidenceUnicodeExpansionAndLargePackingNoPanic(t *testing.T) {
	// 1) Unicode lowercasing expansion: 128 * 'İ' is 256B -> 384B after strings.ToLower.
	bigI := strings.Repeat("İ", 128)
	if got := SanitizeMetricLabel(bigI); got == "" {
		t.Fatalf("expected non-empty label")
	}
	// 2) Invalid UTF-8 in trimUTF8ToBytes must always return valid UTF-8.
	bad := "abc\xff\xfe" + strings.Repeat("é", 200)
	trimmed := trimUTF8ToBytes(bad, 256)
	if !utf8.ValidString(trimmed) || len(trimmed) > 256 {
		t.Fatalf("trimUTF8ToBytes returned invalid UTF-8: valid=%v len=%d", utf8.ValidString(trimmed), len(trimmed))
	}
	if got := SanitizeMetricLabel(bad); got == "" {
		t.Fatalf("expected non-empty label for invalid UTF-8")
	}

	// 3) Diagnostics *Low fields must handle Turkish dotted I without panicking.
	_, _ = SanitizeDeliberationSummary(&contract.DeliberationSummary{
		Passes: []contract.DeliberationPassTrace{{QuestionKind: bigI, NewEvidenceRef: bigI, CandidateHash: bigI, StopReason: bigI}},
	})
	_, _ = SanitizePairRejections([]contract.PairRejection{{TaskName: bigI, MemberName: bigI}})
	_ = SanitizeStarterMemoriaStatus(StarterMemoriaStatus{
		SchemaVersion: bigI, BundleVersion: bigI, Source: bigI, LocalRoom: bigI,
		Specialists: []StarterSpecialistStatus{{Specialist: bigI}},
	})

	// 4) packJointly and normalizedResourceWeight with >256 candidates / >32 accels + invalid UTF-8.
	cands := make([]packCandidate, 300)
	for i := range cands {
		cands[i] = packCandidate{swarmIdx: 0, vector: contract.ResourceVector{CPUMilli: 10, MemoryMiB: 16}}
	}
	mask, lower := packJointly(cands, []int{10}, contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}, 16)
	if len(mask) != 300 || !lower {
		t.Fatalf("unexpected fallback packJointly result: len=%d lower=%v", len(mask), lower)
	}
	acc40 := make([]contract.AcceleratorReq, 40)
	for i := range acc40 {
		acc40[i] = contract.AcceleratorReq{Model: fmt.Sprintf("g-%02d\xff", i), Count: 1}
	}
	v40 := contract.ResourceVector{CPUMilli: 100, MemoryMiB: 100, Accelerators: acc40}
	if w := normalizedResourceWeight(v40, v40); w <= 0 {
		t.Fatalf("expected positive weight, got %f", w)
	}
	_ = (RunnableCandidate{BlockedReason: contract.ReasonCode(bad)}).EffectiveBlocker()
	_ = poolPauseReason(PoolStateEvent{PoolCordoned: true, CordonReason: contract.ReasonCode(bad)})
	_ = limitingToReason(bad)
}
