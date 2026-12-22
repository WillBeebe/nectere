package cogitamus

import (
	"bytes"
	_ "embed"
	"encoding/binary"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/graphpolicy"
)

// Rebuild with experiments/latent-coordination/cogito/lessons/train_graph.py.
// Input is a role prior, lexical and structural evidence, previous symbol
// and position. Each output predicts both a task and its incoming edges.
//
//go:embed graph.f32
var graphCheckpoint []byte

type graphNetwork struct {
	words   map[string]int
	tokens  []string
	allowed []byte
	input   [64][]float32
	bias    [64]float32
	output  [][64]float32
	scores  []float32
}

var graphDecoder = sync.OnceValue(func() *graphNetwork {
	vocab, rest, _ := bytes.Cut(graphCheckpoint, []byte{10})
	header, weights, _ := bytes.Cut(rest, []byte{10})
	n := &graphNetwork{words: make(map[string]int), tokens: strings.Fields(string(header))}
	for i, w := range strings.Fields(string(vocab)) {
		n.words[w] = int(roleCount) + i
	}
	for _, token := range n.tokens {
		if token != "stop" {
			actionFor(token[1:])
		}
	}
	r := bytes.NewReader(weights)
	read := func(dst any) {
		if err := binary.Read(r, binary.LittleEndian, dst); err != nil {
			panic("invalid graph checkpoint")
		}
	}
	n.allowed = make([]byte, (len(n.tokens)+1)*len(n.tokens))
	read(n.allowed)
	for i := range n.input {
		n.input[i] = make([]float32, int(roleCount)+len(n.words)+len(n.tokens)+12)
		read(n.input[i])
	}
	read(&n.bias)
	n.output = make([][64]float32, len(n.tokens))
	n.scores = make([]float32, len(n.tokens))
	read(n.output)
	read(n.scores)
	if r.Len() != 0 {
		panic("unexpected graph weights")
	}
	return n
})

var (
	// A count describes research branches, never a model selection, a tool
	// call or permission to spawn workers. Ignore unrelated numbers in prose.
	unscopedResearch = regexp.MustCompile(`(?i)^(?:(?:please )?(?:use|ask|assign|have) .{1,80} (?:to |for )?)?(?:do )?research[.?! ]*$`)
	dimension        = regexp.MustCompile(`(?i)^[^ ]+ [^ ]+ (?:minutes?|hours?|days?|seconds?|papers?|sources?|articles?|dollars?|studies|months?|years?)\b`)
	teamRequest      = regexp.MustCompile(`(?i)^(?:please\s+)?(?:use|ask|have|assign|run|send|give|put|spawn)\s+([0-9]{1,3}|one|two|three|four|five|six|seven|eight|nine|ten|eleven)\s+(?:[\w.-]+\s+){0,4}?(?:research|investigate|study|explore|look into|analyze|evaluate|assess|review|compare)\b[ :,-]*(?:(?:on|into|about|of)\s+)?(.*)$`)
	pairRequest      = regexp.MustCompile(`(?i)\b(?:compare|contrast|between|weigh|should (?:we|i)|choose)\s+(.+?)\s+(?:and|with|versus|vs\.?|against|or)\s+(.+?)(?:\s+(?:for|on|in|under|as|then)\s+.*|[.?!]*)$`)
	listReview       = regexp.MustCompile(`(?i)\b(?:review|audit|check|inspect)\s+(.+?)\s+(?:for|covering|including)\s+(.+)$`)
	listSep          = regexp.MustCompile(`(?i),\s*(?:and\s+)?|\s+and\s+`)
)

type graphContext struct {
	role         planRole
	team         int
	topic        string
	pair, facets []string
	markers      []string
}

func interpret(goal string, role planRole) graphContext {
	c := graphContext{role: role, topic: goal}
	if unscopedResearch.MatchString(goal) {
		c.markers = []string{"@missing"}
		return c
	}
	if m := teamRequest.FindStringSubmatch(goal); m != nil && !dimension.MatchString(strings.TrimPrefix(strings.ToLower(goal), "please ")) {
		count, err := strconv.Atoi(m[1])
		if err != nil {
			count = slices.Index(strings.Fields("zero one two three four five six seven eight nine ten eleven"), strings.ToLower(m[1]))
		}
		if count > 0 {
			c.team = min(count, 11)
			if strings.Trim(m[2], " .?!") == "" {
				c.markers = []string{"@missing"}
			} else {
				c.markers = []string{"@team"}
				c.topic = m[2]
			}
			return c
		}
	}
	if m := pairRequest.FindStringSubmatch(goal); m != nil {
		c.pair = m[1:]
		c.markers = []string{"@pair"}
	}
	if m := listReview.FindStringSubmatch(goal); m != nil {
		if parts := listSep.Split(m[2], -1); len(parts) >= 3 {
			c.facets = parts
			c.markers = []string{"@reviewlist"}
		}
	}
	return c
}

func (n *graphNetwork) decode(c graphContext, constraints string) []string {
	x := make([]float32, len(n.input[0]))
	x[c.role] = 1
	// Structural slots carry more evidence than individual nouns. Do not
	// allow constraint text to invent imperatives or worker counts.
	add := func(text string, strength float32) {
		previous := ""
		for _, word := range strings.FieldsFunc(strings.ToLower(text), func(r rune) bool { return !unicode.IsLetter(r) }) {
			if i, ok := n.words[word]; ok {
				x[i] = max(x[i], strength)
			}
			if i, ok := n.words[previous+"_"+word]; ok {
				x[i] = max(x[i], strength)
			}
			previous = word
		}
	}
	if len(c.markers) == 0 {
		add(c.topic, 1)
		add(constraints, .3)
		// Cap lexical energy so that long requests cannot overwhelm the
		// previous action and the stopping signal.
		terms := x[roleCount : int(roleCount)+len(n.words)]
		scale := float32(math.Sqrt(max(1, float64(dot(terms, terms, 0))/2)))
		for i := range terms {
			terms[i] /= scale
		}
	}
	for _, mark := range c.markers {
		x[n.words[mark]] = 4
	}
	prevBase := int(roleCount) + len(n.words)
	stepBase := prevBase + len(n.tokens)
	// Reuse the goal projection across the entire search. Only two
	// coordinates (preceding symbol and position) vary between hypotheses.
	var base [64]float32
	for i, w := range n.input {
		base[i] = dot(w[:prevBase], x[:prevBase], n.bias[i])
	}
	type hypothesis struct {
		path   [12]int
		length int
		score  float64
	}
	const width = 6
	beam := []hypothesis{{}}
	var best hypothesis
	best.score = math.Inf(-1)
	logits := make([]float64, len(n.tokens))
	for step := 0; step <= 12 && len(beam) > 0; step++ {
		next := make([]hypothesis, 0, width+1)
		for _, prefix := range beam {
			prev := len(n.tokens)
			if step > 0 {
				prev = prefix.path[step-1]
			}
			h := base
			if step < 12 {
				for i, w := range n.input {
					if step > 0 {
						h[i] += w[prevBase+prev]
					}
					h[i] = max(0, h[i]+w[stepBase+step])
				}
			}
			high := math.Inf(-1)
			for idx, t := range n.tokens {
				logits[idx] = math.Inf(-1)
				if n.allowed[prev*len(n.tokens)+idx] == 0 || (t == "stop" && step < 2) || (step == 12 && t != "stop") {
					continue
				}
				if t != "stop" {
					key := t[1:]
					if ((key == "left" || key == "right") && len(c.pair) != 2) ||
						(key == "missing" && !slices.Contains(c.markers, "@missing")) ||
						(key == "clarify" && step == 0) ||
						slices.ContainsFunc(prefix.path[:step], func(j int) bool { return n.tokens[j][1:] == key }) {
						continue
					}
				}
				logits[idx] = float64(dot(n.output[idx][:], h[:], n.scores[idx]))
				high = max(high, logits[idx])
			}
			if math.IsInf(high, -1) {
				continue
			}
			var total float64
			for _, v := range logits {
				total += math.Exp(v - high)
			}
			norm := high + math.Log(total)
			for idx, v := range logits {
				score := prefix.score + v - norm
				if score <= best.score {
					continue
				}
				if n.tokens[idx] == "stop" {
					best = prefix
					best.score = score
					continue
				}
				if len(next) == width && score <= next[width-1].score {
					continue
				}
				cand := prefix
				cand.path[step], cand.length, cand.score = idx, step+1, score
				i := 0
				for i < len(next) && next[i].score >= score {
					i++
				}
				next = slices.Insert(next, i, cand)
				next = next[:min(width, len(next))]
			}
		}
		beam = next
	}
	if best.length == 0 {
		return []string{".scope", "+synthesize"}
	}
	out := make([]string, best.length)
	for i, j := range best.path[:best.length] {
		out[i] = n.tokens[j]
	}
	return out
}

var edgeSymbol = map[byte]graphpolicy.Link{
	'.': graphpolicy.LinkRoot, '^': graphpolicy.LinkFirst, '>': graphpolicy.LinkPrevious, '=': graphpolicy.LinkSibling, '+': graphpolicy.LinkJoin,
}

func (c graphContext) actions(constraints string) []string {
	tokens := graphDecoder().decode(c, constraints)
	if c.team > 0 && slices.Contains(c.markers, "@team") {
		// Respect explicit width. Retain the learned order, filling a short
		// sequence from distinct evidence contracts if necessary.
		var branches []string
		for _, tok := range append(tokens, ".sources", ".options", ".check", ".cost", ".limits", ".impact", ".data", ".interfaces", ".alternative", ".needs", ".compat") {
			if len(branches) == c.team {
				break
			}
			if tok[0] == '.' && !slices.Contains(branches, tok) {
				branches = append(branches, tok)
			}
		}
		return append(branches, "+brief")
	}
	return tokens
}

func (c graphContext) subject(key string) string {
	if len(c.pair) == 2 && (key == "left" || key == "right") {
		i := 0
		if key == "right" {
			i = 1
		}
		return c.pair[i] + " — " + c.topic
	}
	if len(c.facets) >= 3 {
		if i := slices.Index([]string{"normal", "fault", "retry"}, key); i >= 0 {
			return c.facets[i] + " — " + c.topic
		}
	}
	return c.topic
}

func graphDeps(tok string, tasks []PlanTask, leaves []string, final bool) []string {
	link, err := graphpolicy.Resolve(edgeSymbol[tok[0]], len(tasks) == 0, final)
	if err != nil {
		panic("invalid embedded graph edge")
	}
	switch link {
	case graphpolicy.LinkFirst:
		return []string{tasks[0].Name}
	case graphpolicy.LinkPrevious:
		return []string{tasks[len(tasks)-1].Name}
	case graphpolicy.LinkSibling:
		return tasks[len(tasks)-1].DependsOn
	case graphpolicy.LinkJoin:
		return leaves
	}
	return nil
}
