package cogitamus

import (
	"bytes"
	_ "embed"
	"encoding/binary"
	"errors"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/graphpolicy"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/planf5"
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

var graphSlot = newF32Slot[graphNetwork](
	"graph.f32",
	graphCheckpoint,
	"nectere/cogitamus/graph/v1: vocab,tokens->(actions,edges)",
	"cogitamus-graph-v1-",
	decodeGraphNetwork,
)

// GraphModelID returns a stable identifier binding the active graph decoder weights.
func GraphModelID() string { return graphSlot.modelID() }

// GraphModelStatus returns redacted Layer 3 provenance telemetry for graph.f32.
func GraphModelStatus() overlay.F32LoadStatus { return graphSlot.slotStatus() }

func graphDecoder() *graphNetwork {
	return graphSlot.get()
}

func hasGraphAction(key string) bool {
	if _, ok := graphActions[key]; ok {
		return true
	}
	for _, spec := range deliverables {
		if spec.name == key {
			return true
		}
	}
	return false
}

func decodeGraphNetwork(raw []byte) (*graphNetwork, error) {
	vocab, rest, ok1 := bytes.Cut(raw, []byte{10})
	header, weights, ok2 := bytes.Cut(rest, []byte{10})
	if !ok1 || !ok2 {
		return nil, errors.New("cogitamus: missing graph checkpoint header")
	}
	vocabWords := strings.Fields(string(vocab))
	toks := strings.Fields(string(header))
	if len(vocabWords) == 0 || len(vocabWords) > 65536 || len(toks) == 0 || len(toks) > 256 {
		return nil, errors.New("cogitamus: invalid graph checkpoint dimensions")
	}
	n := &graphNetwork{
		words:  make(map[string]int, len(vocabWords)),
		tokens: toks,
	}
	for i, w := range vocabWords {
		if _, dup := n.words[w]; dup {
			return nil, errors.New("cogitamus: duplicate graph vocab word")
		}
		n.words[w] = int(roleCount) + i
	}
	for _, req := range []string{"@missing", "@pair", "@reviewlist", "@team"} {
		if _, ok := n.words[req]; !ok {
			return nil, errors.New("cogitamus: graph checkpoint missing required marker")
		}
	}
	seenTokens := make(map[string]struct{}, len(n.tokens))
	hasStop := false
	for _, token := range n.tokens {
		if _, dup := seenTokens[token]; dup {
			return nil, errors.New("cogitamus: duplicate graph header token")
		}
		seenTokens[token] = struct{}{}
		if token == "stop" {
			hasStop = true
			continue
		}
		if len(token) < 2 {
			return nil, errors.New("cogitamus: invalid graph token")
		}
		if _, ok := edgeSymbol[token[0]]; !ok {
			return nil, errors.New("cogitamus: invalid graph edge symbol")
		}
		if !hasGraphAction(token[1:]) {
			return nil, errors.New("cogitamus: unknown graph action token")
		}
	}
	if !hasStop {
		return nil, errors.New("cogitamus: graph checkpoint missing stop token")
	}

	allowedLen := (len(n.tokens) + 1) * len(n.tokens)
	inputDim := int(roleCount) + len(n.words) + len(n.tokens) + 12
	floatCount := len(n.input)*inputDim + len(n.bias) + len(n.tokens)*len(n.bias) + len(n.tokens)
	if len(weights) != allowedLen+floatCount*4 {
		return nil, errors.New("cogitamus: invalid graph weights size")
	}
	if err := validateFiniteFloat32Slice(weights[allowedLen:]); err != nil {
		return nil, err
	}

	r := bytes.NewReader(weights)
	read := func(dst any) error {
		if err := binary.Read(r, binary.LittleEndian, dst); err != nil {
			return errors.New("cogitamus: invalid graph checkpoint binary")
		}
		return nil
	}
	n.allowed = make([]byte, allowedLen)
	if err := read(n.allowed); err != nil {
		return nil, err
	}
	// Validate allowed transition matrix entries against edgeSymbol and
	// graphpolicy.Resolve. At the start row (prev == len(n.tokens), empty == true),
	// only root '.' actions are valid; non-root prefixes ('^', '>', '=', '+')
	// and 'stop' are rejected, and at least one root transition must be enabled.
	startHasRoot := false
	for prev := 0; prev <= len(n.tokens); prev++ {
		empty := prev == len(n.tokens)
		row := prev * len(n.tokens)
		for idx, token := range n.tokens {
			if n.allowed[row+idx] == 0 {
				continue
			}
			if token == "stop" {
				if empty {
					return nil, errors.New("cogitamus: invalid start-row stop transition in graph checkpoint")
				}
				continue
			}
			sym, ok := edgeSymbol[token[0]]
			if !ok {
				return nil, errors.New("cogitamus: invalid graph edge symbol")
			}
			resolved, err := graphpolicy.Resolve(sym, empty, false)
			if err != nil || resolved != sym {
				return nil, errors.New("cogitamus: invalid graph transition in checkpoint")
			}
			if empty {
				startHasRoot = true
			}
		}
	}
	if !startHasRoot {
		return nil, errors.New("cogitamus: graph checkpoint has no valid start-row transition")
	}
	for i := range n.input {
		n.input[i] = make([]float32, inputDim)
		if err := read(n.input[i]); err != nil {
			return nil, err
		}
	}
	if err := read(&n.bias); err != nil {
		return nil, err
	}
	n.output = make([][64]float32, len(n.tokens))
	n.scores = make([]float32, len(n.tokens))
	if err := read(n.output); err != nil {
		return nil, err
	}
	if err := read(n.scores); err != nil {
		return nil, err
	}
	if r.Len() != 0 {
		return nil, errors.New("cogitamus: unexpected trailing graph weights")
	}
	return n, nil
}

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

func isFiniteFloat64(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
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
		if !isFiniteFloat64(float64(base[i])) {
			return []string{".scope", "+synthesize"}
		}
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
	enabled := make([]bool, len(n.tokens))
	for step := 0; step <= len(best.path) && len(beam) > 0; step++ {
		next := make([]hypothesis, 0, width+1)
		for _, prefix := range beam {
			prev := len(n.tokens)
			if step > 0 {
				prev = prefix.path[step-1]
			}
			h := base
			if step < len(prefix.path) {
				for i, w := range n.input {
					if step > 0 {
						h[i] += w[prevBase+prev]
					}
					h[i] = max(0, h[i]+w[stepBase+step])
					if !isFiniteFloat64(float64(h[i])) {
						return []string{".scope", "+synthesize"}
					}
				}
			}
			high := math.Inf(-1)
			enabledCount := 0
			for idx, t := range n.tokens {
				enabled[idx] = false
				logits[idx] = math.Inf(-1)
				if n.allowed[prev*len(n.tokens)+idx] == 0 || (t == "stop" && step < 2) || (step >= len(prefix.path) && t != "stop") {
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
				logit := float64(dot(n.output[idx][:], h[:], n.scores[idx]))
				if !isFiniteFloat64(logit) {
					return []string{".scope", "+synthesize"}
				}
				enabled[idx] = true
				enabledCount++
				logits[idx] = logit
				high = max(high, logit)
			}
			if enabledCount == 0 {
				continue
			}
			if !isFiniteFloat64(high) {
				return []string{".scope", "+synthesize"}
			}
			var total float64
			for idx, v := range logits {
				if !enabled[idx] {
					continue
				}
				total += math.Exp(v - high)
			}
			norm := high + math.Log(total)
			if !isFiniteFloat64(total) || total <= 0 || !isFiniteFloat64(norm) {
				return []string{".scope", "+synthesize"}
			}
			for idx, v := range logits {
				if !enabled[idx] {
					continue
				}
				score := prefix.score + v - norm
				if !isFiniteFloat64(score) || score <= best.score {
					continue
				}
				if n.tokens[idx] == "stop" {
					best = prefix
					best.score = score
					continue
				}
				if step >= len(prefix.path) {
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
		n := min(len(tokens), 16)
		norm := make([]string, n)
		for i := 0; i < n; i++ {
			norm[i] = fitRoutingUTF8(tokens[i], 32)
		}
		return planf5.FillTeamBranches(norm, int64(c.team))
	}
	return tokens
}

func (c graphContext) subject(key string) string {
	var pair []string
	if len(c.pair) == 2 {
		pair = []string{fitRoutingUTF8(c.pair[0], 512), fitRoutingUTF8(c.pair[1], 512)}
	}
	fn := min(len(c.facets), 16)
	facets := make([]string, fn)
	for i := 0; i < fn; i++ {
		facets[i] = fitRoutingUTF8(c.facets[i], 512)
	}
	return planf5.ResolveGraphSubject(fitRoutingUTF8(key, 32), fitRoutingUTF8(c.topic, 4096), pair, facets)
}

func graphDeps(tok string, tasks []PlanTask, leaves []string, final bool) []string {
	if len(tok) == 0 {
		return nil
	}
	sym, ok := edgeSymbol[tok[0]]
	if !ok {
		return nil
	}
	link, err := graphpolicy.Resolve(sym, len(tasks) == 0, final)
	if err != nil {
		return nil
	}
	switch link {
	case graphpolicy.LinkFirst:
		if len(tasks) > 0 {
			return []string{tasks[0].Name}
		}
	case graphpolicy.LinkPrevious:
		if len(tasks) > 0 {
			return []string{tasks[len(tasks)-1].Name}
		}
	case graphpolicy.LinkSibling:
		if len(tasks) > 0 {
			return tasks[len(tasks)-1].DependsOn
		}
	case graphpolicy.LinkJoin:
		return leaves
	}
	return nil
}
