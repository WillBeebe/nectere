package freeform

import (
	"math"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	cg "github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

func words(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
}

var (
	headcount = regexp.MustCompile(`(?i)\b(?:[0-9]{1,3}|one|two|three|four|five|six|seven|eight|nine|ten|eleven)\s+(?:[\w.-]+\s+){0,3}?(?:researchers?|workers?|agents?|research|investigate|explore|review|compare)\b`)
	revision  = regexp.MustCompile(`(?i)\b(?:actually[, ]+forget|scratch that|change of plan|on second thought|hold off on|never mind|instead[, ]+just|forget (?:about )?that|no longer need|i only need|just focus on|all i need)\b[,. ]*`)
)

func keepBase(goal string, base []cg.PlanTask) bool {
	return headcount.MatchString(goal) || len(base) > 0 && strings.HasPrefix(base[0].Purpose, "Read only. Identify the missing research question")
}

// These semantic features are shared across domains. None selects an
// output graph. The teacher estimates their association with nodes and arcs.
var axes = []struct {
	name       string
	importance float64
	pattern    string
}{
	{"choice", 2.7, `compare|comparison|choose|vs|versus|better|either|or|prefer|instead of|between|weigh|shortlist|which one|pick|options|alternatives|down to|decide`},
	{"decision", 1.4, `should|would you|worth|recommend\w*|go or no|can we|can i|how safe|safest|ready|readiness|whether`},
	{"numbers", 2.1, `amount|how (?:much|many|long|fast|often|far|big|consistent)|calculat\w*|quantif\w*|count\w*|fraction|percent\w*|estimat\w*|total\w*|measur\w*|averag\w*|net|output|enough|size|spend|cost\w*|break even|capacity|save|supply|afford|price|budget|rates?`},
	{"load", 2, `speed|faster|slower|latency|spikes?|peak|seconds?|response time|load|delay\w*|long wait|behind|scale|sale|performance|benchmark|real time|at once|parallel|time out|throughput|queue\w*|backlog`},
	{"fault", 2.8, `cause\w*|trouble\w*|break\w*|broke\w*|stopp?\w*|disappear\w*|no longer|miss\w*|drops?|losing|twice|duplicates?|error\w*|fail\w*|lost|wrong|drift\w*|keep\w*|what gives|narrow it|bottom of|what s going|ever since|started|stuck|issue\w*|incident\w*|suddenly|unexpected\w*|what happened|figure out|trace\w*|logs?|bug\w*|outage\w*|sometimes|weird|every so often|only when|clue|reproduc\w*|flak\w*`},
	{"why", 2.1, `why|how come|what went|what s going on|where (?:should|would|do) \w+ look|what changed|can t tell`},
	{"fix", 2.2, `fix\w*|repair\w*|resolve|remedy|prevent|address|patch|restore|recover\w*|mitigat\w*|rollback|roll back`},
	{"review", 2, `review|check\w*|audit|inspect|assess|read through|look over|risk\w*|worr\w*|misleading|suspect|flag|is there anything|correctness|safe|look at|sanity|verify|test\w*|prove|validat\w*`},
	{"design", 2.7, `mak\w*|propos\w*|create|build\w*|design\w*|plan|organize|layout|sketch|draw up|spec|what would|set up|how (?:can|could|should|do) (?:we|i)|workflow|put together|shape|schedule|solution|need a way|we want|implement\w*|arrange|prototype|form|map out`},
	{"change", 1.6, `mov\w*|migrat\w*|upgrad\w*|switch|transition|cutover|rollout|replac\w*|deploy\w*|release|prod\w*`},
	{"resources", 2, `batter\w*|cells?|pack|powered|last|charge\w*|low power|wakes?|recorder|sensor|fit|daily|every|limits?|duration|months?|hours?|minutes?|weeks?|per|twice a|must|at most|within`},
	{"sources", 2.4, `sources?|when did|history|origin|research|look into|dig into|find (?:out|a|ways|some)|investigat\w*|what we know|evidence|what do we know|studies|records?|data|document\w*|which permits|who|pull together|what s known`},
	{"write", 2.3, `draft|wording|handout|paragraph|write|note|message|letter|announcement|summari\w*|summary|brief|copy|one page|word\w*|turn this|rewrite|guide|report|newsletter|sidebar|memo|readers?|text`},
	{"explain", 2.6, `explain|how does|how do|explanation|plain|walk me through|teach|show me|example|where do|how it works|what happens|help me understand|talk me through|for kids|new hire|tell me|simpl\w*`},
	{"conflict", 1.6, `conflict\w*|don t match|disagree\w*|inconsistent\w*|reconcile|different|discrepanc\w*|doesn t add up|mismatch|same|opposite|contradict\w*`},
	{"sequence", 1.3, `then|afterwards|independent\w*|before|first|next|finally|followed by|separately|meanwhile|together|both|also|as well|using that|based on`},
}
var detectors = func() []*regexp.Regexp {
	var re []*regexp.Regexp
	for _, a := range axes {
		re = append(re, regexp.MustCompile(`\b(?:`+a.pattern+`)\b`))
	}
	return re
}()

type features struct {
	signal [16]float64
	roles  [10]float64
	lex    []string
	focus  string
}

func (f *features) has(name string) bool {
	for i, a := range axes {
		if a.name == name {
			return f.signal[i] > 0
		}
	}
	return false
}
func extract(goal, limits string, base []cg.PlanTask) features {
	f := features{focus: clean(goal)}
	if m := revision.FindAllStringIndex(f.focus, -1); len(m) > 0 {
		if suffix := f.focus[m[len(m)-1][1]:]; len(words(suffix)) >= 3 {
			f.focus = suffix
		}
	}
	w := words(f.focus)
	s := strings.Join(w, " ")
	for i, re := range detectors {
		if re.MatchString(s) {
			f.signal[i] = axes[i].importance
		}
	}
	for _, t := range Convert(base) {
		if i := slices.Index(roles, t.Role); i >= 0 {
			f.roles[i]++
		}
	}
	for _, v := range append(w, words(limits)...) {
		if len(v) < 4 || strings.Contains(" your their those with they have that this from about when could would please what just these into want need like some been here ", " "+v+" ") {
			continue
		}
		if len(v) > 5 {
			v = strings.TrimSuffix(strings.TrimSuffix(v, "s"), "ing")
		}
		f.lex = append(f.lex, v)
	}
	slices.Sort(f.lex)
	f.lex = slices.Compact(f.lex)
	return f
}
func cosine(a, b []float64) float64 {
	var aa, bb, ab float64
	for i, x := range a {
		aa += x * x
		bb += b[i] * b[i]
		ab += x * b[i]
	}
	return ab / math.Sqrt(max(1, aa*bb))
}
func kernel(a, b features) float64 {
	count := 0
	for _, s := range a.lex {
		if _, ok := slices.BinarySearch(b.lex, s); ok {
			count++
		}
	}
	lex := float64(count) / math.Sqrt(float64(max(1, len(a.lex)*len(b.lex))))
	intent := cosine(a.signal[:], b.signal[:])
	return .18 + .52*intent + .15*intent*intent + .13*cosine(a.roles[:], b.roles[:]) + .16*lex
}

func clean(s string) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
	return strings.Join(strings.Fields(s), " ")
}
func excerpt(s string, n int) string {
	if len(s) <= n {
		return s
	}
	end := n - len("…")
	for !utf8.RuneStart(s[end]) {
		end--
	}
	return strings.TrimSpace(s[:end]) + "…"
}
