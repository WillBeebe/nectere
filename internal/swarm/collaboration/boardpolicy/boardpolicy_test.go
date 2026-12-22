package boardpolicy

import (
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestNormalizeChannelName(t *testing.T) {
	long := strings.Repeat("a", 100)
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{"empty", "", ""},
		{"whitespace", "   \t\n ", ""},
		{"hash_only", "  ###  ", ""},
		{"single_hash", "#", ""},
		{"double_hash_trimmed", "##Foo", "foo"},
		{"only_trim_chars", "-:/", ""},
		{"basic_upper_hash", "  #Contracts  ", "contracts"},
		{"allowed_chars", "task:td-09_v1.2/sub", "task:td-09_v1.2/sub"},
		{"invalid_chars_replaced", "my channel@2026!", "my-channel-2026"},
		{"non_ascii_replaced", "aé b", "a--b"},
		{"non_ascii_trimmed", "café", "caf"},
		{"trim_dash_colon_slash", "-:/task:a/b/:-", "task:a/b"},
		{"keeps_underscore_and_dot", "_task.name_", "_task.name_"},
		{"truncates_at_96", long, strings.Repeat("a", 96)},
		{"exact_96", strings.Repeat("b", 96), strings.Repeat("b", 96)},
		{"truncate_after_trim", strings.Repeat("a", 95) + "-b", strings.Repeat("a", 95) + "-"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := NormalizeChannelName(tc.raw); got != tc.want {
				t.Fatalf("NormalizeChannelName(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

func TestEntryChannelAndIsSilentEntry(t *testing.T) {
	if got := EntryChannel(model.BoardEntry{Channel: "#Hazards", Meta: map[string]string{"channel": "other"}}); got != "hazards" {
		t.Fatalf("EntryChannel = %q, want hazards", got)
	}
	if got := EntryChannel(model.BoardEntry{Channel: " ", Meta: map[string]string{"channel": " #Task:A "}}); got != "task:a" {
		t.Fatalf("EntryChannel fallback = %q, want task:a", got)
	}
	if got := EntryChannel(model.BoardEntry{Channel: "###", Meta: map[string]string{"channel": "ok"}}); got != "ok" {
		t.Fatalf("EntryChannel normalized-empty fallback = %q, want ok", got)
	}
	if got := EntryChannel(model.BoardEntry{Channel: " ", Meta: map[string]string{"channel": "-:/"}}); got != "" {
		t.Fatalf("EntryChannel both empty = %q, want empty", got)
	}
	if got := EntryChannel(model.BoardEntry{}); got != "" {
		t.Fatalf("EntryChannel empty = %q, want empty", got)
	}

	if IsSilentEntry(model.BoardEntry{}) {
		t.Fatal("nil Meta should not be silent")
	}
	for _, meta := range []map[string]string{
		{"silent": "false"},
		{"silent": "TRUE"},
		{"silent": "1"},
		{"other": "true"},
	} {
		if IsSilentEntry(model.BoardEntry{Meta: meta}) {
			t.Fatalf("IsSilentEntry(%v) = true, want false", meta)
		}
	}
	if !IsSilentEntry(model.BoardEntry{Meta: map[string]string{"silent": "true"}}) {
		t.Fatal("silent=true should be silent")
	}
}

func TestSubscriptionsNormalizationAndMembership(t *testing.T) {
	if got := NormalizeSubscriptions(nil); got != nil {
		t.Fatalf("NormalizeSubscriptions(nil) = %v, want nil", got)
	}
	if got := NormalizeSubscriptions([]string{}); got != nil {
		t.Fatalf("NormalizeSubscriptions([]) = %v, want nil", got)
	}
	if got := NormalizeSubscriptions([]string{"", "#"}); got != nil {
		t.Fatalf("NormalizeSubscriptions(empty) = %v, want nil", got)
	}
	if got := NormalizeSubscriptions([]string{"z", "#A", "Z", "b", "a"}); !slices.Equal(got, []string{"z", "a", "b"}) {
		t.Fatalf("NormalizeSubscriptions order = %v, want [z a b]", got)
	}

	got := DefaultMemberSubscriptions("#Contracts", "task:a", "TASK:A", "  ")
	want := []string{DefaultChannelContracts, DefaultChannelHazards, "task:a"}
	if !slices.Equal(got, want) {
		t.Fatalf("DefaultMemberSubscriptions = %v, want %v", got, want)
	}

	if MemberSubscribed(nil, "contracts") {
		t.Fatal("nil member should not be subscribed")
	}
	mem := &model.MemberRecord{Name: "w1", Subscriptions: []string{"Task:X"}}
	if MemberSubscribed(mem, "   ") {
		t.Fatal("empty channel should not be subscribed")
	}
	if !MemberSubscribed(mem, "#CONTRACTS") || !MemberSubscribed(mem, "hazards") {
		t.Fatal("default channels should always be subscribed")
	}
	if !MemberSubscribed(mem, "task:x") {
		t.Fatal("normalized custom subscription should match")
	}
	if MemberSubscribed(mem, "task:y") {
		t.Fatal("unsubscribed channel should return false")
	}

	if AddSubscriptions(nil, "task:z") {
		t.Fatal("AddSubscriptions(nil) should return false")
	}
	fresh := &model.MemberRecord{Name: "fresh"}
	if !AddSubscriptions(fresh) || !slices.Equal(fresh.Subscriptions, []string{DefaultChannelContracts, DefaultChannelHazards}) {
		t.Fatalf("AddSubscriptions(fresh) = %v, want defaults seeded", fresh.Subscriptions)
	}
	if AddSubscriptions(fresh) {
		t.Fatal("AddSubscriptions(fresh) should be idempotent")
	}
	if !AddSubscriptions(mem, "task:z", "#TASK:Z") {
		t.Fatal("AddSubscriptions should report change")
	}
	wantMem := []string{DefaultChannelContracts, DefaultChannelHazards, "task:x", "task:z"}
	if !slices.Equal(mem.Subscriptions, wantMem) {
		t.Fatalf("mem.Subscriptions = %v, want %v", mem.Subscriptions, wantMem)
	}
	if AddSubscriptions(mem, "task:z", "") {
		t.Fatal("AddSubscriptions with no new channels should return false")
	}
}

func TestIsTerminalTaskStatusAndTaskRefsName(t *testing.T) {
	for _, s := range []string{model.TaskStatusAccepted, model.TaskStatusIncomplete, model.TaskStatusBlocked} {
		if !IsTerminalTaskStatus(s) {
			t.Fatalf("IsTerminalTaskStatus(%q) = false, want true", s)
		}
	}
	nonTerminal := []string{
		"",
		"unknown",
		model.TaskStatusWaitingDeps,
		model.TaskStatusWaitingGate,
		model.TaskStatusWaitingPaths,
		model.TaskStatusWaitingHold,
		model.TaskStatusUnclaimed,
		model.TaskStatusActive,
		model.TaskStatusReported,
		model.TaskStatusReviewed,
		model.TaskStatusRejected,
		model.TaskStatusSkipped,
		model.TaskStatusCancelled,
		model.TaskStatusSuperseded,
		model.TaskStatusBypassed,
	}
	for _, s := range nonTerminal {
		if IsTerminalTaskStatus(s) {
			t.Fatalf("IsTerminalTaskStatus(%q) = true, want false", s)
		}
	}

	if TaskRefsName(&model.TaskRecord{}, "") {
		t.Fatal("TaskRefsName on empty task should return false")
	}

	rec := &model.TaskRecord{
		PendingDeps: []model.PendingTaskDep{{TaskName: "dep1"}},
		ContextRefs: []model.ContextRef{{TaskName: "ctx1"}},
	}
	if !TaskRefsName(rec, "dep1") || !TaskRefsName(rec, "ctx1") {
		t.Fatal("TaskRefsName should match PendingDeps and ContextRefs")
	}
	if TaskRefsName(rec, "other") {
		t.Fatal("TaskRefsName should return false for unrelated task")
	}
}

func TestSyncAndPruneTaskSubscriptions(t *testing.T) {
	if got := SyncTaskSubscriptions(nil, &model.TaskRecord{Name: "t1"}, "a", nil); len(got) != 0 {
		t.Fatalf("SyncTaskSubscriptions(nil, ...) = %v, want empty", got)
	}
	if got := SyncTaskSubscriptions(&model.SwarmSnapshot{}, nil, "a", nil); len(got) != 0 {
		t.Fatalf("SyncTaskSubscriptions(..., nil) = %v, want empty", got)
	}

	st := &model.SwarmSnapshot{
		Members: map[string]*model.MemberRecord{
			"w1":     {Name: "w1"},
			"wit1":   {Name: "wit1"},
			"killed": {Name: "killed", State: model.MemberStateKilled},
		},
	}
	rec := &model.TaskRecord{
		Name:        "t1",
		PendingDeps: []model.PendingTaskDep{{TaskName: "dep1"}, {TaskName: ""}},
		ContextRefs: []model.ContextRef{{TaskName: "ctx1"}, {TaskName: ""}},
	}
	if got := SyncTaskSubscriptions(st, rec, "killed", nil); len(got) != 0 {
		t.Fatalf("SyncTaskSubscriptions(killed assignee) = %v, want empty", got)
	}
	if got := SyncTaskSubscriptions(st, rec, "missing", nil); len(got) != 0 {
		t.Fatalf("SyncTaskSubscriptions(missing assignee) = %v, want empty", got)
	}
	changed := SyncTaskSubscriptions(st, rec, "w1", []string{"wit1", "killed", "missing"})
	slices.Sort(changed)
	if !slices.Equal(changed, []string{"w1", "wit1"}) {
		t.Fatalf("SyncTaskSubscriptions changed = %v, want [w1 wit1]", changed)
	}
	wantW1 := []string{DefaultChannelContracts, DefaultChannelHazards, "task:t1", "task:dep1", "task:ctx1"}
	if !slices.Equal(st.Members["w1"].Subscriptions, wantW1) {
		t.Fatalf("assignee subscriptions = %v, want %v", st.Members["w1"].Subscriptions, wantW1)
	}
	wantWit1 := []string{DefaultChannelContracts, DefaultChannelHazards, "task:t1", "witness:t1"}
	if !slices.Equal(st.Members["wit1"].Subscriptions, wantWit1) {
		t.Fatalf("witness subscriptions = %v, want %v", st.Members["wit1"].Subscriptions, wantWit1)
	}
	if len(st.Members["killed"].Subscriptions) != 0 {
		t.Fatal("killed member should not be subscribed")
	}
	if again := SyncTaskSubscriptions(st, rec, "w1", []string{"wit1"}); len(again) != 0 {
		t.Fatalf("idempotent SyncTaskSubscriptions = %v, want empty", again)
	}

	// Prune boundary checks
	if got := PruneTaskSubscriptions(nil, "t1"); len(got) != 0 {
		t.Fatalf("PruneTaskSubscriptions(nil) = %v, want empty", got)
	}
	if got := PruneTaskSubscriptions(st, ""); len(got) != 0 {
		t.Fatalf("PruneTaskSubscriptions empty task = %v, want empty", got)
	}

	// Unassigned active task still prunes stale subscribers without panicking.
	unassignedSt := &model.SwarmSnapshot{
		Members: map[string]*model.MemberRecord{
			"w1": {Name: "w1", Subscriptions: DefaultMemberSubscriptions("task:unassigned")},
		},
		Tasks: map[string]*model.TaskRecord{
			"unassigned": {Name: "unassigned", Status: model.TaskStatusUnclaimed},
		},
	}
	if got := PruneTaskSubscriptions(unassignedSt, "unassigned"); !slices.Equal(got, []string{"w1"}) {
		t.Fatalf("PruneTaskSubscriptions(unassigned) = %v, want [w1]", got)
	}

	// Active task retention: t1 is non-terminal; w1 (assignee) keeps task:t1,
	// wit1 (required witness) keeps task:t1 and witness:t1, while unrelated
	// subscriber w2 has unnormalized task:t1/witness:t1 pruned without mutating
	// its prior backing slice or dropping unrelated channels.
	origW2 := []string{DefaultChannelContracts, DefaultChannelHazards, "#TASK:T1", "WITNESS:T1", "task:keep"}
	origW2Snap := slices.Clone(origW2)
	st.Members["w2"] = &model.MemberRecord{Name: "w2", Subscriptions: origW2}
	st.Members["nil_mem"] = nil
	st.Tasks = map[string]*model.TaskRecord{
		"nil_task": nil,
		"t1":       {Name: "t1", Status: model.TaskStatusActive, Assignee: "w1", RequiredWitnesses: []string{"wit1"}},
	}
	prunedActive := PruneTaskSubscriptions(st, "t1")
	if !slices.Equal(prunedActive, []string{"w2"}) {
		t.Fatalf("PruneTaskSubscriptions(active) = %v, want [w2]", prunedActive)
	}
	if !MemberSubscribed(st.Members["w1"], "task:t1") {
		t.Fatal("w1 should keep task:t1 while t1 is non-terminal")
	}
	if !MemberSubscribed(st.Members["wit1"], "task:t1") || !MemberSubscribed(st.Members["wit1"], "witness:t1") {
		t.Fatal("wit1 should keep task:t1 and witness:t1 while t1 is non-terminal")
	}
	wantW2 := []string{DefaultChannelContracts, DefaultChannelHazards, "task:keep"}
	if !slices.Equal(st.Members["w2"].Subscriptions, wantW2) {
		t.Fatalf("w2.Subscriptions = %v, want %v", st.Members["w2"].Subscriptions, wantW2)
	}
	if !slices.Equal(origW2, origW2Snap) {
		t.Fatalf("origW2 mutated to %v, want %v", origW2, origW2Snap)
	}

	// t1 is terminal; active t2 (PendingDeps) retains task:t1 for w1 while
	// pruning w1's witness:t1; active t3 (ContextRefs) retains task:t1 for w3;
	// unassigned active t4 retains nothing; wit1 loses both task:t1 and witness:t1.
	st.Members["w1"].Subscriptions = append(st.Members["w1"].Subscriptions, "witness:t1")
	st.Members["w3"] = &model.MemberRecord{Name: "w3", Subscriptions: DefaultMemberSubscriptions("task:t1")}
	st.Tasks = map[string]*model.TaskRecord{
		"t1": {Name: "t1", Status: model.TaskStatusAccepted, Assignee: "w1", RequiredWitnesses: []string{"wit1"}},
		"t2": {Name: "t2", Status: model.TaskStatusActive, Assignee: "w1", PendingDeps: []model.PendingTaskDep{{TaskName: "t1"}}},
		"t3": {Name: "t3", Status: model.TaskStatusActive, Assignee: "w3", ContextRefs: []model.ContextRef{{TaskName: "t1"}}},
		"t4": {Name: "t4", Status: model.TaskStatusActive, PendingDeps: []model.PendingTaskDep{{TaskName: "t1"}}},
	}
	pruned := PruneTaskSubscriptions(st, "t1")
	slices.Sort(pruned)
	if !slices.Equal(pruned, []string{"w1", "wit1"}) {
		t.Fatalf("PruneTaskSubscriptions = %v, want [w1 wit1]", pruned)
	}
	if !MemberSubscribed(st.Members["w1"], "task:t1") || MemberSubscribed(st.Members["w1"], "witness:t1") {
		t.Fatalf("w1 should keep task:t1 and drop witness:t1, got %v", st.Members["w1"].Subscriptions)
	}
	if !MemberSubscribed(st.Members["w3"], "task:t1") {
		t.Fatal("w3 should keep task:t1 while t3 ContextRefs t1")
	}
	if MemberSubscribed(st.Members["wit1"], "task:t1") || MemberSubscribed(st.Members["wit1"], "witness:t1") {
		t.Fatal("wit1 should have task:t1 and witness:t1 pruned")
	}

	// Once referencing tasks become terminal (blocked/incomplete), task:t1 is pruned too.
	st.Tasks["t2"].Status = model.TaskStatusBlocked
	st.Tasks["t3"].Status = model.TaskStatusIncomplete
	prunedFinal := PruneTaskSubscriptions(st, "t1")
	slices.Sort(prunedFinal)
	if !slices.Equal(prunedFinal, []string{"w1", "w3"}) {
		t.Fatalf("PruneTaskSubscriptions(final) = %v, want [w1 w3]", prunedFinal)
	}
}

func TestEntryRelevant(t *testing.T) {
	st := &model.SwarmSnapshot{
		Members: map[string]*model.MemberRecord{
			model.RoleCoordinator: {Name: model.RoleCoordinator},
			"w1":                  {Name: "w1", Subscriptions: []string{"task:t1"}},
			"w2":                  {Name: "w2"},
			"w3":                  {Name: "w3"},
			"wit1":                {Name: "wit1"},
			"wit2":                {Name: "wit2"},
			"killed":              {Name: "killed", State: model.MemberStateKilled},
		},
		Tasks: map[string]*model.TaskRecord{
			"nil_task": nil,
			"t1":       {Name: "t1", Status: model.TaskStatusActive, Assignee: "w1", RequiredWitnesses: []string{"wit1"}},
			"t2":       {Name: "t2", Status: model.TaskStatusActive, Assignee: "w2", RequiredWitnesses: []string{"wit2"}, ContextRefs: []model.ContextRef{{TaskName: "t1"}}},
			"t3":       {Name: "t3", Status: model.TaskStatusAccepted, Assignee: "w3", PendingDeps: []model.PendingTaskDep{{TaskName: "t1"}}},
		},
	}

	// Nil, killed, self-author
	if EntryRelevant(st, nil, model.BoardEntry{}, nil) {
		t.Fatal("nil member should not be relevant")
	}
	if EntryRelevant(st, st.Members["killed"], model.BoardEntry{Mentions: []string{"all"}}, nil) {
		t.Fatal("killed member should not be relevant")
	}
	if EntryRelevant(st, st.Members["w1"], model.BoardEntry{Author: "w1", Mentions: []string{"w1"}}, nil) {
		t.Fatal("self-authored entry should not be relevant")
	}

	// Silent entry: only subscribed channel counts (not coordinator or mentions)
	silentUnmatched := model.BoardEntry{Author: "x", Channel: "other", Mentions: []string{"all"}, Meta: map[string]string{"silent": "true"}}
	if EntryRelevant(st, st.Members[model.RoleCoordinator], silentUnmatched, nil) {
		t.Fatal("silent entry on unsubscribed channel should not wake coordinator")
	}
	silentNoChan := model.BoardEntry{Author: "x", Mentions: []string{"all"}, TaskName: "t1", AccordGateID: "g1", Meta: map[string]string{"silent": "true"}}
	if EntryRelevant(st, st.Members[model.RoleCoordinator], silentNoChan, []string{model.RoleCoordinator}) ||
		EntryRelevant(st, st.Members["w1"], silentNoChan, []string{"w1"}) {
		t.Fatal("silent entry without channel should never be relevant")
	}
	silentDefault := model.BoardEntry{Author: "x", Channel: DefaultChannelContracts, Meta: map[string]string{"silent": "true"}}
	if !EntryRelevant(st, st.Members["w2"], silentDefault, nil) {
		t.Fatal("silent entry on default channel should be relevant")
	}
	silentMatched := model.BoardEntry{Author: "x", Channel: "task:t1", Meta: map[string]string{"silent": "true"}}
	if !EntryRelevant(st, st.Members["w1"], silentMatched, nil) {
		t.Fatal("silent entry on subscribed channel should be relevant")
	}

	// Non-silent: coordinator, direct mention, all mention, subscribed/unsubscribed channel,
	// task assignee/witness/ref (non-terminal vs terminal), accord voter
	if !EntryRelevant(st, st.Members[model.RoleCoordinator], model.BoardEntry{Author: "x"}, nil) {
		t.Fatal("coordinator should see non-silent entries")
	}
	if !EntryRelevant(st, st.Members["w2"], model.BoardEntry{Author: "x", Mentions: []string{"w2"}}, nil) {
		t.Fatal("direct mention should be relevant")
	}
	if !EntryRelevant(st, st.Members["w2"], model.BoardEntry{Author: "x", Mentions: []string{"all"}}, nil) {
		t.Fatal("all mention should be relevant")
	}
	if !EntryRelevant(st, st.Members["w1"], model.BoardEntry{Author: "x", Channel: "task:t1"}, nil) {
		t.Fatal("non-silent entry on subscribed Channel should be relevant")
	}
	if EntryRelevant(st, st.Members["w2"], model.BoardEntry{Author: "x", Channel: "task:t1"}, nil) {
		t.Fatal("non-silent entry on unsubscribed Channel should not be relevant")
	}
	if !EntryRelevant(st, st.Members["w2"], model.BoardEntry{Author: "x", Meta: map[string]string{"channel": "#contracts"}}, nil) {
		t.Fatal("non-silent entry on default Meta[channel] should be relevant")
	}
	if EntryRelevant(st, st.Members["w2"], model.BoardEntry{Author: "x", Meta: map[string]string{"channel": "other"}}, nil) {
		t.Fatal("non-silent entry on unsubscribed Meta[channel] should not be relevant")
	}
	if !EntryRelevant(st, st.Members["w2"], model.BoardEntry{Author: "x", TaskName: "t2"}, nil) {
		t.Fatal("direct task assignee without channel subscription should see task entry")
	}
	if !EntryRelevant(st, st.Members["w3"], model.BoardEntry{Author: "x", TaskName: "t3"}, nil) {
		t.Fatal("direct assignee of terminal task should still match TaskName")
	}
	if !EntryRelevant(st, st.Members["wit1"], model.BoardEntry{Author: "x", TaskName: "t1"}, nil) {
		t.Fatal("required witness should see task entry")
	}
	if !EntryRelevant(st, st.Members["w2"], model.BoardEntry{Author: "x", TaskName: "t1"}, nil) {
		t.Fatal("non-terminal referencing task assignee should see referenced task entry")
	}
	if !EntryRelevant(st, st.Members["wit2"], model.BoardEntry{Author: "x", TaskName: "t1"}, nil) {
		t.Fatal("non-terminal referencing task witness should see referenced task entry")
	}
	if EntryRelevant(st, st.Members["w3"], model.BoardEntry{Author: "x", TaskName: "t1"}, nil) {
		t.Fatal("member with only terminal referencing task should not see referenced task entry")
	}
	if EntryRelevant(&model.SwarmSnapshot{}, st.Members["w2"], model.BoardEntry{Author: "x", TaskName: "t1"}, nil) {
		t.Fatal("empty Tasks map should not match TaskName")
	}
	if !EntryRelevant(st, st.Members["w2"], model.BoardEntry{Author: "x", AccordGateID: "g1"}, []string{"w2"}) {
		t.Fatal("accord gate voter should see accord entry")
	}
	if EntryRelevant(st, st.Members["w2"], model.BoardEntry{Author: "x", AccordGateID: "g1"}, []string{"w1"}) {
		t.Fatal("non-voter should not see unrelated accord entry")
	}
	if EntryRelevant(st, st.Members["w2"], model.BoardEntry{Author: "x"}, []string{"w2"}) {
		t.Fatal("empty AccordGateID should not match gateVoters")
	}
}

func TestAdvanceRelevantBoardSeq(t *testing.T) {
	if got := AdvanceRelevantBoardSeq(nil, model.BoardEntry{Seq: 1}, nil); len(got) != 0 {
		t.Fatalf("AdvanceRelevantBoardSeq(nil) = %v, want empty", got)
	}

	st := &model.SwarmSnapshot{
		Members: map[string]*model.MemberRecord{
			model.RoleCoordinator: {Name: model.RoleCoordinator, RelevantBoardSeq: 5},
			"w1":                  {Name: "w1", Subscriptions: []string{"task:t1"}},
			"w2":                  {Name: "w2"},
			"w3":                  {Name: "w3"},
			"w4":                  {Name: "w4"},
			"wit1":                {Name: "wit1"},
			"wit2":                {Name: "wit2"},
			"killed":              {Name: "killed", State: model.MemberStateKilled},
			"nil_mem":             nil,
		},
		Tasks: map[string]*model.TaskRecord{
			"nil_task": nil,
			"t1":       {Name: "t1", Status: model.TaskStatusActive, Assignee: "w1", RequiredWitnesses: []string{"wit1"}},
			"t2":       {Name: "t2", Status: model.TaskStatusActive, Assignee: "w2", RequiredWitnesses: []string{"wit2"}, ContextRefs: []model.ContextRef{{TaskName: "t1"}}},
			"t3":       {Name: "t3", Status: model.TaskStatusAccepted, Assignee: "w3", PendingDeps: []model.PendingTaskDep{{TaskName: "t1"}}},
			"t4":       {Name: "t4", Status: model.TaskStatusActive, Assignee: "", PendingDeps: []model.PendingTaskDep{{TaskName: "t1"}}},
		},
	}

	if got := AdvanceRelevantBoardSeq(st, model.BoardEntry{Seq: 0}, nil); len(got) != 0 {
		t.Fatalf("AdvanceRelevantBoardSeq(seq=0) = %v, want empty", got)
	}

	// Silent entry without a channel must not advance anyone (even with mentions/task/gate).
	silentNoChan := model.BoardEntry{
		Seq:          3,
		Author:       "x",
		Mentions:     []string{"all", "w3"},
		TaskName:     "t1",
		AccordGateID: "g1",
		Meta:         map[string]string{"silent": "true"},
	}
	if got := AdvanceRelevantBoardSeq(st, silentNoChan, []string{"w4"}); len(got) != 0 {
		t.Fatalf("silent entry without channel = %v, want empty", got)
	}

	// Silent entry with custom channel advances only subscribed non-killed non-author members.
	silentCustom := model.BoardEntry{
		Seq:      3,
		Author:   "x",
		Channel:  "task:t1",
		Mentions: []string{"w2"},
		Meta:     map[string]string{"silent": "true"},
	}
	gotSilent := AdvanceRelevantBoardSeq(st, silentCustom, nil)
	if !slices.Equal(gotSilent, []string{"w1"}) || st.Members["w1"].RelevantBoardSeq != 3 {
		t.Fatalf("silent custom channel changed=%v w1=%d, want [w1] and w1=3", gotSilent, st.Members["w1"].RelevantBoardSeq)
	}
	if st.Members["w2"].RelevantBoardSeq != 0 {
		t.Fatalf("silent custom channel should not advance unsubscribed w2, got %d", st.Members["w2"].RelevantBoardSeq)
	}

	// Task entry advances direct assignee/witness + active referencing assignee/witness + empty assignee skipped.
	// Coordinator already has RelevantBoardSeq=5 (>4), so it does not change.
	changedTask := AdvanceRelevantBoardSeq(st, model.BoardEntry{Seq: 4, Author: "x", TaskName: "t1"}, nil)
	slices.Sort(changedTask)
	if !slices.Equal(changedTask, []string{"w1", "w2", "wit1", "wit2"}) {
		t.Fatalf("AdvanceRelevantBoardSeq(task) changed = %v, want [w1 w2 wit1 wit2]", changedTask)
	}
	if st.Members[model.RoleCoordinator].RelevantBoardSeq != 5 {
		t.Fatalf("coordinator RelevantBoardSeq = %d, want 5", st.Members[model.RoleCoordinator].RelevantBoardSeq)
	}
	if st.Members["w3"].RelevantBoardSeq != 0 || st.Members["w4"].RelevantBoardSeq != 0 || st.Members["killed"].RelevantBoardSeq != 0 {
		t.Fatal("irrelevant and killed members should stay at RelevantBoardSeq 0")
	}
	if again := AdvanceRelevantBoardSeq(st, model.BoardEntry{Seq: 4, Author: "x", TaskName: "t1"}, nil); len(again) != 0 {
		t.Fatalf("equal Seq should not advance: %v", again)
	}

	// Direct mention (including blank entry ignored by addRelevant) and AccordGateID voters.
	changedMentionGate := AdvanceRelevantBoardSeq(st, model.BoardEntry{
		Seq:          5,
		Author:       "x",
		Mentions:     []string{"", "w3"},
		AccordGateID: "g1",
	}, []string{"", "w4"})
	slices.Sort(changedMentionGate)
	if !slices.Equal(changedMentionGate, []string{"w3", "w4"}) {
		t.Fatalf("AdvanceRelevantBoardSeq(mention+gate) = %v, want [w3 w4]", changedMentionGate)
	}

	// Non-author subscribed member advances via Channel (and coordinator from 5->6), while author does not.
	chSub := AdvanceRelevantBoardSeq(st, model.BoardEntry{Seq: 6, Author: "w2", Channel: "task:t1"}, nil)
	slices.Sort(chSub)
	if !slices.Equal(chSub, []string{model.RoleCoordinator, "w1"}) || st.Members["w1"].RelevantBoardSeq != 6 {
		t.Fatalf("channel sub seq=6: changed=%v w1=%d, want [coordinator w1] and w1=6", chSub, st.Members["w1"].RelevantBoardSeq)
	}
	if selfCh := AdvanceRelevantBoardSeq(st, model.BoardEntry{Seq: 7, Author: "w1", Channel: "task:t1"}, nil); !slices.Equal(selfCh, []string{model.RoleCoordinator}) || st.Members["w1"].RelevantBoardSeq != 6 {
		t.Fatalf("self-authored seq=7: changed=%v w1=%d, want [coordinator] and w1=6", selfCh, st.Members["w1"].RelevantBoardSeq)
	}

	// Mentions containing "all" advances every active non-author member whose RelevantBoardSeq < 8.
	changedAll := AdvanceRelevantBoardSeq(st, model.BoardEntry{
		Seq:      8,
		Author:   "w1",
		Mentions: []string{"w2", "all", "w3"},
	}, nil)
	slices.Sort(changedAll)
	wantAll := []string{model.RoleCoordinator, "w2", "w3", "w4", "wit1", "wit2"}
	if !slices.Equal(changedAll, wantAll) {
		t.Fatalf("AdvanceRelevantBoardSeq(mention all) = %v, want %v", changedAll, wantAll)
	}
	if st.Members["w1"].RelevantBoardSeq != 6 || st.Members["killed"].RelevantBoardSeq != 0 {
		t.Fatalf("author w1=%d killed=%d should remain unchanged", st.Members["w1"].RelevantBoardSeq, st.Members["killed"].RelevantBoardSeq)
	}
}
