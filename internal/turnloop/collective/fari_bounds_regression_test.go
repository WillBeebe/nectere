package collective

import (
	"fmt"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestPackFrontierLargeInputsAndInvalidUTF8(t *testing.T) {
	// 1) >1024 ready tasks and >16 accelerators must not panic.
	acc := make([]contract.AcceleratorReq, 24)
	for i := range acc {
		acc[i] = contract.AcceleratorReq{Model: fmt.Sprintf("gpu-%02d-\xff", i), Count: 1, MinVRAMMiB: 16384}
	}
	tasks := make([]contract.ReadyTaskView, 1100)
	for i := range tasks {
		tasks[i] = contract.ReadyTaskView{
			TaskName:  fmt.Sprintf("task-%04d", i),
			ProfileID: "p-std",
			Vector:    contract.ResourceVector{CPUMilli: 100, MemoryMiB: 128},
		}
	}
	snap := contract.DecisionSnapshot{
		Workforce: contract.WorkforceCounts{AdditionalOpenings: 5, MaxMemberSlots: 10},
		Pool: contract.PoolCapacitySnapshot{
			Envelope: contract.ResourceVector{CPUMilli: 10000, MemoryMiB: 16384, Accelerators: acc},
			Free:     contract.ResourceVector{CPUMilli: 10000, MemoryMiB: 16384, Accelerators: acc},
		},
		Frontier: contract.FrontierSummary{ReadyTasks: tasks},
	}
	res := PackFrontier(snap)
	if len(res.FittingTasks) != 5 || res.DeferredTaskCount != 1095 {
		t.Fatalf("unexpected large PackFrontier result: fit=%d def=%d", len(res.FittingTasks), res.DeferredTaskCount)
	}

	// 2) Short invalid UTF-8 in CordonReason and accelerator Model inside Fari path must not panic.
	snap2 := contract.DecisionSnapshot{
		Workforce: contract.WorkforceCounts{AdditionalOpenings: 2, MaxMemberSlots: 4},
		Pool: contract.PoolCapacitySnapshot{
			Cordoned:     true,
			CordonReason: contract.ReasonCode("bad\xff" + strings.Repeat("é", 40)),
			Envelope:     contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096, Accelerators: []contract.AcceleratorReq{{Model: "l4\xff", Count: 1}}},
			Free:         contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096, Accelerators: []contract.AcceleratorReq{{Model: "l4\xff", Count: 1}}},
		},
		Frontier: contract.FrontierSummary{ReadyTasks: tasks[:2]},
	}
	res2 := PackFrontier(snap2)
	if !res2.PoolBlocked {
		t.Fatalf("expected PoolBlocked=true")
	}
}
