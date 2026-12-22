package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	_ "modernc.org/sqlite"
)

type benchLS struct {
	seq atomic.Int64
}

func (l *benchLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_PRO_HIGH", Label: "Gemini Pro Next"},
		{ModelEnum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next"},
		{ModelEnum: "MODEL_GEMINI_FLASH_LITE", Label: "Gemini Flash Lite"},
		{ModelEnum: "MODEL_TERRA", Label: "Terra"},
		{ModelEnum: "MODEL_SOL", Label: "Sol"},
		{ModelEnum: "MODEL_LUNA", Label: "Luna"},
		{ModelEnum: "MODEL_ASTRA", Label: "Astra"},
	}, nil
}

func (l *benchLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	switch strings.ToLower(strings.TrimSpace(q)) {
	case "terra":
		return lsclient.ResolvedModel{Enum: "MODEL_TERRA", Label: "Terra"}, nil
	case "sol":
		return lsclient.ResolvedModel{Enum: "MODEL_SOL", Label: "Sol"}, nil
	case "luna":
		return lsclient.ResolvedModel{Enum: "MODEL_LUNA", Label: "Luna"}, nil
	case "astra":
		return lsclient.ResolvedModel{Enum: "MODEL_ASTRA", Label: "Astra"}, nil
	case "flash":
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next"}, nil
	default:
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO_HIGH", Label: "Gemini Pro Next"}, nil
	}
}

func (l *benchLS) StartCascade(context.Context, lsclient.StartCascadeParams) (string, error) {
	return "conv-bench-" + strconv.FormatInt(l.seq.Add(1), 10), nil
}

func (l *benchLS) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error {
	return nil
}

func (l *benchLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return true, nil
}

func (l *benchLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}

func (l *benchLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{CascadeID: cid}, nil
}

func (l *benchLS) HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error {
	return nil
}

func (l *benchLS) HandlePermission(context.Context, string, string, uint32, bool, string, string) error {
	return nil
}

func (l *benchLS) CancelCascadeInvocation(context.Context, string, bool) error {
	return nil
}

func (l *benchLS) GetCascadeTokenUsage(context.Context, string) (*lsclient.TokenUsage, error) {
	return &lsclient.TokenUsage{
		InputTokens:     120000,
		CacheReadTokens: 64000,
		OutputTokens:    18500,
		ModelCalls:      24,
	}, nil
}

func mustErr(err error, label string) {
	if err != nil {
		log.Fatalf("%s: %v", label, err)
	}
}

func main() {
	dataDir := flag.String("data-dir", "", "destination dataDir for seeded swarms")
	extraSwarms := flag.Int("extra-swarms", 24, "number of background swarms")
	tasksCount := flag.Int("tasks", 96, "tasks in primary flagship swarm (>48 triggers Canvas2D)")
	membersCount := flag.Int("members", 80, "worker members in primary flagship swarm")
	boardCount := flag.Int("board", 200, "board messages in primary flagship swarm")
	bbCount := flag.Int("blackboard", 80, "blackboard entries in primary flagship swarm")
	flag.Parse()

	if strings.TrimSpace(*dataDir) == "" {
		log.Fatal("--data-dir is required")
	}
	mustErr(os.MkdirAll(*dataDir, 0o700), "mkdir dataDir")

	vaultKey, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(*dataDir, "vault.key"))
	mustErr(err, "vault key")
	storeBackend, err := swarm.DefaultStoreBackendFromEnv(filepath.Join(*dataDir, "swarms"), vaultKey)
	mustErr(err, "store backend")
	mgr, err := swarm.NewManager(&benchLS{}, *dataDir, *dataDir, storeBackend)
	mustErr(err, "NewManager")

	ctx := context.Background()
	coordConv := "conv-bench-flagship-coord"
	flagship, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "UI Memory 100x Benchmark Swarm",
		GoalPurpose:       strings.Repeat("Large multi-wave DAG benchmark workload for headless Chromium heap/DOM/GL/cache verification. ", 4),
		CoordinatorConvID: coordConv,
		ConstitutionalL0:  strings.Repeat("All deliverables require SHA-256 artifacts and independent verification. ", 20),
	})
	mustErr(err, "InitSwarm flagship")

	v1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: flagship.SwarmID, CallerConvID: coordConv,
		Name: "v1", Role: swarm.RoleVerifier, Model: "astra", Brief: "Verifier 1", StartParked: true,
	})
	mustErr(err, "SpawnMember v1")

	models := []string{"pro", "flash", "terra", "sol", "luna", "astra"}
	workerByIdx := make([]*swarm.MemberRecord, 0, *membersCount)
	for i := 0; i < *membersCount; i++ {
		w, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: flagship.SwarmID, CallerConvID: coordConv,
			Name: fmt.Sprintf("w-%03d", i+1), Role: swarm.RoleWorker,
			Model:       models[i%len(models)],
			Brief:       fmt.Sprintf("Worker %03d benchmark brief: %s", i+1, strings.Repeat("context ", 40)),
			StartParked: true,
		})
		mustErr(err, "SpawnMember worker")
		workerByIdx = append(workerByIdx, w)
	}

	// Build a 4-wave layered DAG (>48 tasks triggers retained Canvas2D scene on perf branch).
	waveSize := (*tasksCount) / 4
	if waveSize < 1 {
		waveSize = 1
	}
	taskReqs := make([]swarm.CreateTaskRequest, 0, *tasksCount)
	for i := 0; i < *tasksCount; i++ {
		wave := i / waveSize
		var deps []swarm.PendingTaskDep
		if wave > 0 {
			prevBase := (wave - 1) * waveSize
			deps = append(deps, swarm.PendingTaskDep{TaskName: fmt.Sprintf("task_%03d", prevBase+(i%waveSize))})
			if (i%waveSize)+1 < waveSize {
				deps = append(deps, swarm.PendingTaskDep{TaskName: fmt.Sprintf("task_%03d", prevBase+((i%waveSize)+1))})
			}
		}
		taskReqs = append(taskReqs, swarm.CreateTaskRequest{
			Name:      fmt.Sprintf("task_%03d", i),
			Purpose:   fmt.Sprintf("Benchmark task %03d wave %d: %s", i, wave, strings.Repeat("spec ", 30)),
			DependsOn: deps,
			Witnesses: []string{"v1"},
			OwnedPaths: []string{
				fmt.Sprintf("internal/pkg_%02d/a.go", i%20),
				fmt.Sprintf("internal/pkg_%02d/b.go", i%20),
				fmt.Sprintf("internal/pkg_%02d/c.go", i%20),
				fmt.Sprintf("internal/pkg_%02d/d.go", i%20),
				fmt.Sprintf("internal/pkg_%02d/e.go", i%20),
			},
		})
	}
	_, err = mgr.CreateTasksBatch(flagship.SwarmID, coordConv, taskReqs)
	mustErr(err, "CreateTasksBatch")

	// Claim and complete wave 0 + wave 1 tasks to populate verified proof items.
	completeCount := waveSize * 2
	if completeCount > *tasksCount {
		completeCount = *tasksCount
	}
	for i := 0; i < completeCount; i++ {
		tName := fmt.Sprintf("task_%03d", i)
		w := workerByIdx[i%len(workerByIdx)]
		_, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
			SwarmID: flagship.SwarmID, CallerConvID: w.ConversationID, TaskName: tName, Assignee: w.Name,
		})
		mustErr(err, "ClaimTask "+tName)
		_, err = mgr.ReportWork(swarm.ReportWorkRequest{
			SwarmID: flagship.SwarmID, CallerConvID: w.ConversationID, TaskName: tName,
			Content: fmt.Sprintf("# Deliverable %s\n\nVerified output:\n%s", tName, strings.Repeat("line\n", 40)),
			Summary: "Completed " + tName,
		})
		mustErr(err, "ReportWork "+tName)
		_, err = mgr.WitnessReview(swarm.WitnessReviewRequest{
			SwarmID: flagship.SwarmID, CallerConvID: v1.ConversationID, TaskName: tName,
			Assessment: "Verified " + tName,
		})
		mustErr(err, "WitnessReview "+tName)
		_, err = mgr.ResolveTask(swarm.ResolveTaskRequest{
			SwarmID: flagship.SwarmID, CallerConvID: coordConv, TaskName: tName, Outcome: "accept",
		})
		mustErr(err, "ResolveTask "+tName)
	}

	// Open an Accord for realistic gate edges + badge rendering.
	_, err = mgr.OpenAccord(swarm.OpenAccordRequest{
		SwarmID: flagship.SwarmID, CallerConvID: coordConv,
		GateID: "gate-architecture", Purpose: "Benchmark architecture vote",
		Options: []swarm.AccordOptionSpec{{ID: "opt-a", Title: "Approach A"}, {ID: "opt-b", Title: "Approach B"}},
		Voters:  []string{"v1", workerByIdx[0].Name}, Quorum: 2,
	})
	mustErr(err, "OpenAccord")

	channels := []string{"contracts", "hazards", "status", "perf"}
	for i := 0; i < *boardCount; i++ {
		_, err := mgr.PostBoard(swarm.PostBoardRequest{
			SwarmID:      flagship.SwarmID,
			CallerConvID: coordConv,
			Text:         fmt.Sprintf("Board update #%03d for %s: %s", i+1, fmt.Sprintf("task_%03d", i%*tasksCount), strings.Repeat("telemetry ", 12)),
			TaskName:     fmt.Sprintf("task_%03d", i%*tasksCount),
			Channel:      channels[i%len(channels)],
			Silent:       true,
		})
		mustErr(err, "PostBoard")
	}

	bbKinds := []string{swarm.BlackboardKindFinding, swarm.BlackboardKindContract, swarm.BlackboardKindHazard}
	for i := 0; i < *bbCount; i++ {
		_, err := mgr.PutBlackboardEntry(ctx, swarm.PutBlackboardRequest{
			SwarmID:      flagship.SwarmID,
			CallerConvID: coordConv,
			Kind:         bbKinds[i%len(bbKinds)],
			Domain:       channels[i%len(channels)],
			Title:        fmt.Sprintf("Blackboard entry #%03d", i+1),
			Body:         strings.Repeat("Shared finding body for benchmark memory measurement. ", 6),
		})
		mustErr(err, "PutBlackboardEntry")
	}

	// Seed additional background swarms for switcher list and snapshot cache pressure.
	for sIdx := 0; sIdx < *extraSwarms; sIdx++ {
		cc := fmt.Sprintf("conv-bench-bg-%02d", sIdx+1)
		bg, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title:             fmt.Sprintf("Background Swarm %02d", sIdx+1),
			GoalPurpose:       "Background swarm for switcher & LRU benchmark coverage",
			CoordinatorConvID: cc,
		})
		mustErr(err, "InitSwarm bg")
		_, err = mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: bg.SwarmID, CallerConvID: cc,
			Name: "w1", Role: swarm.RoleWorker, Model: models[sIdx%len(models)],
			Brief: strings.Repeat("bg worker ", 20), StartParked: true,
		})
		mustErr(err, "SpawnMember bg")
		_, err = mgr.CreateTasksBatch(bg.SwarmID, cc, []swarm.CreateTaskRequest{
			{Name: "t1", Purpose: "Background step 1"},
			{Name: "t2", Purpose: "Background step 2", DependsOn: []swarm.PendingTaskDep{{TaskName: "t1"}}},
		})
		mustErr(err, "CreateTasksBatch bg")
	}

	mgr.FlushDirty()
	mgr.Close()

	summary := map[string]any{
		"data_dir":          *dataDir,
		"flagship_swarm_id": flagship.SwarmID,
		"tasks":             *tasksCount,
		"members":           *membersCount + 2,
		"board_entries":     *boardCount,
		"blackboard_count":  *bbCount,
		"extra_swarms":      *extraSwarms,
	}
	enc, _ := json.MarshalIndent(summary, "", "  ")
	fmt.Println(string(enc))
}
