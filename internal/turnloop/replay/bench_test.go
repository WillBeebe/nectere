package replay_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/replay"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
)

func benchmarkScaleHotPath(b *testing.B, members int) {
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		b.Fatalf("LoadGoldenFixtures: %v", err)
	}
	base := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	prof := replay.MakeStdProfile("profile-std-1c2g", 1000, 2048)

	base.Workforce = contract.WorkforceCounts{
		Desired: members, Admitted: members, Active: members,
		AdditionalOpenings: members, MaxMemberSlots: members*2 + 8,
	}
	base.Pool.Envelope = contract.ResourceVector{CPUMilli: int64(members*2) * 1000, MemoryMiB: int64(members*2) * 2048}
	base.Pool.Used = contract.ResourceVector{CPUMilli: int64(members) * 1000, MemoryMiB: int64(members) * 2048}
	base.Pool.Free = contract.ResourceVector{CPUMilli: int64(members) * 1000, MemoryMiB: int64(members) * 2048}
	base.Frontier.ActiveLeases = make([]contract.ActiveLeaseView, members)
	base.Frontier.ReadyTasks = make([]contract.ReadyTaskView, members)
	for i := 0; i < members; i++ {
		base.Frontier.ActiveLeases[i] = contract.ActiveLeaseView{
			TaskName: fmt.Sprintf("a_%03d", i), Generation: 1, MemberName: fmt.Sprintf("m_%03d", i),
			MemberRole: contract.RoleWorker, Elapsed: 5 * time.Second,
		}
		base.Frontier.ReadyTasks[i] = contract.ReadyTaskView{
			TaskName: fmt.Sprintf("r_%03d", i), Generation: 1, RequiredRole: contract.RoleWorker,
			ProfileID: prof.ProfileID, Vector: prof.Vector,
		}
	}

	idx := collective.NewFrontierIndex()
	if err := idx.SeedFromSnapshot(base); err != nil {
		b.Fatalf("SeedFromSnapshot: %v", err)
	}
	ev := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
		Config: collective.Config{
			Index:               idx,
			WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{}),
			GraphValidator:      revision.NewValidator(revision.ValidatorConfig{}),
			DisableCoalescing:   true,
		},
		Model: collective.NewLocalLinearModel(),
	})

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := ev.Evaluate(ctx, base); err != nil {
			b.Fatalf("Evaluate: %v", err)
		}
	}
}

func BenchmarkCogitamusHotPath_5Members(b *testing.B)   { benchmarkScaleHotPath(b, 5) }
func BenchmarkCogitamusHotPath_65Members(b *testing.B)  { benchmarkScaleHotPath(b, 65) }
func BenchmarkCogitamusHotPath_256Members(b *testing.B) { benchmarkScaleHotPath(b, 256) }
