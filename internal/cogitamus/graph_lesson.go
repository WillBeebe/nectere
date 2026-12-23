package cogitamus

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/lessonpolicy"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/planf5"
	"github.com/WillBeebe/nexum/v3/nex"
)

type LessonDecision string

const (
	NoMatch LessonDecision = "no_match"
	Abstain LessonDecision = "abstain"
	Applied LessonDecision = "applied"
)

// No task text, identities, worker settings or executable fields cross the
// learning boundary. A source points into the freshly decoded graph (1-based).
// Other nodes may only use a known evidence contract.
type lessonNode struct {
	Source uint8
	Action string
	Inputs uint16
}

type correction struct {
	Base, Count uint8
	Nodes       [12]lessonNode
	Veto        bool
}

type GraphLesson struct {
	ID, Context, Example string
	Edit                 correction
}

func TaskFingerprint(text string) string { return nex.Hash(text) }

func CaptureDraft(tasks []PlanTask) []PlanTask {
	out := slices.Clone(tasks)
	for i, t := range tasks {
		out[i].Purpose = TaskFingerprint(t.Purpose)
		out[i].Acceptance = TaskFingerprint(t.Acceptance)
		out[i].DependsOn = slices.Clone(t.DependsOn)
	}
	return out
}

func (l GraphLesson) Valid() bool {
	e := l.Edit
	nodes := make([]planf5.LessonNodeSpec, len(e.Nodes))
	for i, n := range e.Nodes {
		nodes[i] = planf5.LessonNodeSpec{
			Source:        n.Source,
			ActionEmpty:   n.Action == "",
			ActionAllowed: n.Source == 0 && allowedAddition(n.Action),
			Inputs:        n.Inputs,
		}
	}
	return planf5.ValidateGraphLessonStruct(
		fitRoutingUTF8(l.ID, 128),
		fitRoutingUTF8(l.Context, 128),
		fitRoutingUTF8(l.Example, 128),
		e.Base, e.Count, e.Veto, nodes,
	)
}

func allowedAddition(key string) bool {
	if len(key) > 32 {
		return false
	}
	_, known := graphActions[key]
	return planf5.AllowedAdditionKey(fitRoutingUTF8(key, 32), known)
}

func knownBrief(text string) string {
	brief, _, ok := strings.Cut(strings.TrimPrefix(text, "Read only. "), " for “")
	if !ok {
		return ""
	}
	for k, a := range graphActions {
		if brief == a.brief {
			return k
		}
	}
	for _, a := range deliverables {
		if brief == a.brief {
			return a.name
		}
	}
	return ""
}

// LessonRole is also the bounded label used by aggregate telemetry.
func LessonRole(purpose string) string {
	if key := knownBrief(purpose); key != "" {
		return deliverables[actionFor(key).role].name
	}
	return deliverables[planDecoder().predictRole(purpose).role].name
}

// The role head chooses the kind of work. Project specific evidence onto
// a small public vocabulary, falling back to the generic role on a tie.
// Only coordinator edits see this projection. No request is routed by it.
var evidenceTerms = map[string]string{
	"field":     "field site metering observed observations records",
	"load":      "latency throughput workloads load loads peak benchmark requests",
	"cost":      "cost costs price budget pricing expenses",
	"incident":  "incident incidents tracing histories handoffs reports",
	"energy":    "watt watts battery energy power consumption",
	"rollback":  "rollback reversible restore recovery downgrade",
	"replicate": "replicate reproduction reproducibility reproduce independent",
	"sources":   "sources primary studies references",
	"compat":    "compatibility clients versions consumers",
}

var negativeEvidence = regexp.MustCompile(`(?i)\b(no|not|never|without|except(ing)?|avoid(s|ed|ing)?|exclud(e|es|ed|ing)|skip(ped|ping)?|omit(s|ted|ting)?|cannot|\w+n['’]t)\b`)

func lessonAction(purpose, acceptance string) string {
	if negativeEvidence.MatchString(purpose) || negativeEvidence.MatchString(acceptance) {
		return ""
	}
	if key := knownBrief(purpose); key != "" {
		return key
	}
	p := planDecoder().predictRole(strings.TrimPrefix(purpose, "Read only. "))
	if !p.imperative {
		return ""
	}
	terms := map[string]bool{}
	for _, w := range strings.FieldsFunc(strings.ToLower(purpose+" "+acceptance), func(r rune) bool { return !unicode.IsLetter(r) }) {
		terms[w] = true
	}
	key, best := "", 1
	for k, words := range evidenceTerms {
		if graphActions[k].role != p.role {
			continue
		}
		score := 0
		for _, w := range strings.Fields(words) {
			if terms[w] {
				score++
			}
		}
		if score > best {
			key, best = k, score
		} else if score == best {
			key = ""
		}
	}
	if key != "" {
		return key
	}
	return deliverables[p.role].name
}

var protectedIntent = regexp.MustCompile(`(?i)\b(no|not|none|never|without|except(ing)?|avoid(s|ed|ing)?|exclud(e|es|ed|ing)|only|instead|remov(e|ed|ing)|disabl(e|ed|ing)|stop|before|after|then|first|last|already|existing|retain|keep|skip(ped|ping)?|omit(s|ted|ting)?|undo|reverse|cannot|\w+n['’]t|must|limit|exactly|fewer|more|less|minus|solely|rather|just)\b|[0-9;\n]`)

// Match a request family by its ordered cues and the base decoder's entire
// action/edge sequence. Unrecognized subject words are slots. Explicit
// ordering, limits and team requests are not eligible for structural edits.
func lessonContext(goal, constraints string, workspace []string, base []PlanTask) string {
	if len(base) < 2 || len(base) > 12 || protectedIntent.MatchString(goal) {
		return ""
	}
	cs := planDecoder().clauses(goal)
	if len(cs) != 1 || !cs[0].imperative || interpret(goal, cs[0].role).team != 0 || unscopedResearch.MatchString(goal) {
		return ""
	}
	words := strings.FieldsFunc(strings.ToLower(goal), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsNumber(r) })
	if len(words) < 2 || len(words) > 8 {
		return ""
	}
	var cues []string
	for _, w := range words {
		_, known := graphDecoder().words[w]
		_, feature := planDecoder().words[w]
		if known || feature {
			cues = append(cues, w)
		} else {
			cues = append(cues, "_")
		}
	}
	shape := []string{}
	for _, task := range base {
		shape = append(shape, knownBrief(task.Purpose), strings.Join(task.DependsOn, ","))
	}
	return nex.Hash([]any{"graph-lesson-v1", lessonScope(constraints, workspace), cues, shape})
}

func lessonScope(constraints string, workspace []string) string {
	dirs := slices.Clone(workspace)
	slices.Sort(dirs)
	return nex.Hash([]any{slices.Compact(dirs), constraints})
}

func exampleKey(goal string) string {
	return nex.Hash(strings.FieldsFunc(strings.ToLower(goal), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsNumber(r) }))
}

// MakeLesson learns the coordinator's final topology relative to the frozen
// decoder, never relative to its own last suggestion. A rejected suggestion
// can therefore suppress further transfer. No change supplies no evidence.
func MakeLesson(swarmID, goal, constraints string, workspace []string, before, after []PlanTask) (GraphLesson, bool) {
	if swarmID == "" || len(before) < 2 || len(before) > 12 || len(after) < 2 || len(after) > 12 {
		return GraphLesson{}, false
	}
	base, err := PlanWithConstraints(goal, constraints)
	if err != nil {
		return GraphLesson{}, false
	}
	ctx := lessonContext(goal, constraints, workspace, base)
	if ctx == "" {
		return GraphLesson{}, false
	}
	if !planf5.IsLowerHex64(fitRoutingUTF8(before[0].Purpose, 128)) {
		before = CaptureDraft(before)
	}
	original := make(map[string]PlanTask)
	for _, t := range before {
		if t.Name == "" || original[t.Name].Name != "" || !planf5.IsLowerHex64(fitRoutingUTF8(t.Purpose, 128)) || !planf5.IsLowerHex64(fitRoutingUTF8(t.Acceptance, 128)) {
			return GraphLesson{}, false
		}
		original[t.Name] = t
	}
	submitted := CaptureDraft(after)
	sameAsDraft := func(tasks []PlanTask) bool {
		if len(original) != len(tasks) {
			return false
		}
		for _, t := range tasks {
			prev := original[t.Name]
			if prev.Purpose != t.Purpose || prev.Acceptance != t.Acceptance || !sameInputs(t.DependsOn, prev.DependsOn) {
				return false
			}
		}
		return true
	}
	if sameAsDraft(submitted) {
		return GraphLesson{}, false
	}
	edit, ok := encodeCorrection(CaptureDraft(base), after, submitted)
	if !ok {
		return GraphLesson{}, false
	}
	l := GraphLesson{ID: nex.Hash(swarmID), Context: ctx, Example: exampleKey(goal), Edit: edit}
	if !l.Valid() {
		return GraphLesson{}, false
	}
	// A textual edit that projects back to our own proposal is not a
	// second endorsement. Compare with the signed draft, never with the
	// current lesson bank, which may have changed since initialization.
	if !edit.Veto && sameAsDraft(CaptureDraft(bindCorrection(base, goal, constraints, edit))) {
		return GraphLesson{}, false
	}
	return l, true
}

func sameInputs(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) <= 16 {
		na := make([]string, len(a))
		nb := make([]string, len(b))
		for i := range a {
			na[i] = fitRoutingUTF8(a[i], 64)
			nb[i] = fitRoutingUTF8(b[i], 64)
		}
		return planf5.SameInputsSet(na, nb)
	}
	for _, d := range a {
		if !slices.Contains(b, d) {
			return false
		}
	}
	return true
}

// Canonicalize independent nodes by base position or action, independent of
// task IDs, declaration order or the order of the incoming edges.
func encodeCorrection(base, after, submitted []PlanTask) (correction, bool) {
	nameIdx := make(map[string]int, len(submitted))
	used := map[lessonNode]bool{}
	keys := make([]lessonNode, len(submitted))
	for i, t := range submitted {
		if _, dup := nameIdx[t.Name]; dup || t.Name == "" {
			return correction{}, false
		}
		nameIdx[t.Name] = i
		var n lessonNode
		for j, b := range base {
			if b.Purpose == t.Purpose && b.Acceptance == t.Acceptance {
				n.Source = uint8(j + 1)
				break
			}
		}
		if n.Source == 0 {
			n.Action = lessonAction(after[i].Purpose, after[i].Acceptance)
			if !allowedAddition(n.Action) {
				return correction{}, false
			}
		}
		if used[n] {
			return correction{}, false
		}
		used[n] = true
		keys[i] = n
	}
	for j := range base {
		if !used[lessonNode{Source: uint8(j + 1)}] {
			return correction{}, false
		}
	}
	baseInputs := make([]uint16, len(base))
	for i, b := range base {
		for j, prev := range base {
			if slices.Contains(b.DependsOn, prev.Name) {
				baseInputs[i] |= 1 << j
			}
		}
	}
	corrIn := make([]planf5.CorrNodeIn, len(after))
	for i, t := range after {
		var depMask uint16
		hasDup := false
		for _, d := range t.DependsOn {
			di, ok := nameIdx[d]
			if !ok {
				return correction{}, false
			}
			bit := uint16(1) << di
			if depMask&bit != 0 {
				hasDup = true
			}
			depMask |= bit
		}
		corrIn[i] = planf5.CorrNodeIn{
			Source:    keys[i].Source,
			Action:    fitRoutingUTF8(keys[i].Action, 32),
			DepMask:   depMask,
			HasDupDep: hasDup,
		}
	}
	res := planf5.EncodeCorrectionTopo(int64(len(base)), baseInputs, corrIn)
	if !res.Ok {
		return correction{}, false
	}
	edit := correction{Base: res.Base, Count: res.Count, Veto: res.Veto}
	for i, nd := range res.Nodes {
		edit.Nodes[i] = lessonNode{Source: nd.Source, Action: nd.Action, Inputs: nd.Inputs}
	}
	return edit, true
}

func (n lessonNode) less(other lessonNode) bool {
	return planf5.LessonNodeLess(n.Source, fitRoutingUTF8(n.Action, 32), other.Source, fitRoutingUTF8(other.Action, 32))
}

// PlanWithLessons keeps the baseline on missing, isolated or disputed evidence.
func PlanWithLessons(goal, constraints string, workspace []string, examples []GraphLesson) ([]PlanTask, LessonDecision, error) {
	base, err := PlanWithConstraints(goal, constraints)
	if err != nil || len(examples) == 0 {
		return base, NoMatch, err
	}
	ctx := lessonContext(goal, constraints, workspace, base)
	candidate, verdict := lessonVote(examples, ctx)
	if verdict == NoMatch {
		return base, NoMatch, nil
	}
	if verdict != Applied || int(candidate.Base) != len(base) {
		return base, Abstain, nil
	}
	return bindCorrection(base, goal, constraints, candidate), Applied, nil
}

func bindCorrection(base []PlanTask, goal, constraints string, candidate correction) []PlanTask {
	result := make([]PlanTask, 0, candidate.Count)
	for i, n := range candidate.Nodes[:candidate.Count] {
		var deps []string
		for j, prev := range result {
			if n.Inputs&(1<<j) != 0 {
				deps = append(deps, prev.Name)
			}
		}
		var t PlanTask
		if n.Source > 0 {
			t = base[n.Source-1]
			t.Name = taskName(i+1, LessonRole(t.Purpose))
			t.DependsOn = deps
		} else {
			t = bindAssignment(actionFor(n.Action), plannerText(goal, true), planExcerpt(plannerText(constraints, false), 90), deps, i+1)
		}
		result = append(result, t)
	}
	return result
}

func taskName(index int, role string) string {
	if index >= 1 && index <= 12 && len(role) <= 32 {
		return planf5.FormatTaskName(int64(index), fitRoutingUTF8(role, 32))
	}
	return fmt.Sprintf("cg_%02d_%s", index, role)
}

func lessonVote(examples []GraphLesson, ctx string) (correction, LessonDecision) {
	var candidate correction
	if ctx == "" {
		return candidate, NoMatch
	}
	ids, subjects := map[string]bool{}, map[string]bool{}
	conflict, veto := false, false
	for _, l := range examples {
		if l.Context != ctx || !l.Valid() || ids[l.ID] {
			continue
		}
		ids[l.ID] = true
		subjects[l.Example] = true
		if len(ids) == 1 {
			candidate = l.Edit
		}
		conflict = conflict || candidate != l.Edit
		veto = veto || l.Edit.Veto
	}
	if len(ids) == 0 {
		return candidate, NoMatch
	}
	choice, err := lessonpolicy.Choose(len(subjects) >= 2, conflict, veto)
	if err != nil || choice != lessonpolicy.TransferApply {
		return candidate, Abstain
	}
	return candidate, Applied
}
