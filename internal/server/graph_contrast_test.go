package server

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

type contrastRGBA struct {
	r, g, b, a float64
}

func contrastHex(s string) (contrastRGBA, bool) {
	s = strings.TrimPrefix(strings.TrimSpace(s), "#")
	if len(s) == 3 {
		s = string([]byte{s[0], s[0], s[1], s[1], s[2], s[2]})
	}
	if len(s) != 6 && len(s) != 8 {
		return contrastRGBA{}, false
	}
	v, err := strconv.ParseUint(s, 16, 32)
	if err != nil {
		return contrastRGBA{}, false
	}
	if len(s) == 8 {
		return contrastRGBA{
			r: float64((v>>24)&0xff) / 255,
			g: float64((v>>16)&0xff) / 255,
			b: float64((v>>8)&0xff) / 255,
			a: float64(v&0xff) / 255,
		}, true
	}
	return contrastRGBA{
		r: float64((v>>16)&0xff) / 255,
		g: float64((v>>8)&0xff) / 255,
		b: float64(v&0xff) / 255,
		a: 1,
	}, true
}

func (c contrastRGBA) hex() string {
	ch := func(x float64) int { return int(math.Round(math.Max(0, math.Min(1, x)) * 255)) }
	return fmt.Sprintf("#%02x%02x%02x", ch(c.r), ch(c.g), ch(c.b))
}

func (c contrastRGBA) withAlpha(a float64) contrastRGBA {
	return contrastRGBA{c.r, c.g, c.b, c.a * a}
}

func (c contrastRGBA) round8() contrastRGBA {
	r := func(x float64) float64 { return math.Round(math.Max(0, math.Min(1, x))*255) / 255 }
	return contrastRGBA{r(c.r), r(c.g), r(c.b), c.a}
}

func contrastOver(fg, bg contrastRGBA) contrastRGBA {
	a := fg.a + bg.a*(1-fg.a)
	if a <= 0 {
		return contrastRGBA{}
	}
	return contrastRGBA{
		r: (fg.r*fg.a + bg.r*bg.a*(1-fg.a)) / a,
		g: (fg.g*fg.a + bg.g*bg.a*(1-fg.a)) / a,
		b: (fg.b*fg.a + bg.b*bg.a*(1-fg.a)) / a,
		a: a,
	}
}

func contrastMixSRGB(a contrastRGBA, pctA float64, b contrastRGBA) contrastRGBA {
	p := pctA / 100
	q := 1 - p
	return contrastRGBA{
		r: a.r*p + b.r*q,
		g: a.g*p + b.g*q,
		b: a.b*p + b.b*q,
		a: a.a*p + b.a*q,
	}
}

func contrastRatio(a, b contrastRGBA) float64 {
	lin := func(x float64) float64 {
		x = math.Max(0, math.Min(1, x))
		if x <= 0.04045 {
			return x / 12.92
		}
		return math.Pow((x+0.055)/1.055, 2.4)
	}
	la := 0.2126*lin(a.r) + 0.7152*lin(a.g) + 0.0722*lin(a.b)
	lb := 0.2126*lin(b.r) + 0.7152*lin(b.g) + 0.0722*lin(b.b)
	if la < lb {
		la, lb = lb, la
	}
	return (la + 0.05) / (lb + 0.05)
}

var (
	reContrastRGB  = regexp.MustCompile(`^rgba?\(\s*([0-9.]+)\s*[,\s]\s*([0-9.]+)\s*[,\s]\s*([0-9.]+)(?:\s*[,/]\s*([0-9.]+%?))?\s*\)$`)
	reContrastSRGB = regexp.MustCompile(`^color\(srgb\s+([0-9.eE+-]+)\s+([0-9.eE+-]+)\s+([0-9.eE+-]+)(?:\s*/\s*([0-9.eE+-]+))?\s*\)$`)
)

func splitTopLevelCommas(s string) []string {
	var parts []string
	depth, start := 0, 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				parts = append(parts, strings.TrimSpace(s[start:i]))
				start = i + 1
			}
		}
	}
	parts = append(parts, strings.TrimSpace(s[start:]))
	return parts
}

func resolveCSSColor(expr string, vars map[string]string, depth int) (contrastRGBA, bool) {
	if depth > 24 {
		return contrastRGBA{}, false
	}
	s := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(expr), "!important"))
	if s == "" || s == "none" {
		return contrastRGBA{}, false
	}
	if s == "transparent" {
		return contrastRGBA{0, 0, 0, 0}, true
	}
	if strings.HasPrefix(s, "#") {
		return contrastHex(s)
	}
	if strings.HasPrefix(s, "var(") && strings.HasSuffix(s, ")") {
		inner := s[4 : len(s)-1]
		args := splitTopLevelCommas(inner)
		if v, ok := vars[strings.TrimSpace(args[0])]; ok {
			if c, ok := resolveCSSColor(v, vars, depth+1); ok {
				return c, true
			}
		}
		if len(args) > 1 {
			return resolveCSSColor(args[1], vars, depth+1)
		}
		return contrastRGBA{}, false
	}
	if strings.HasPrefix(s, "color-mix(") && strings.HasSuffix(s, ")") {
		args := splitTopLevelCommas(s[len("color-mix(") : len(s)-1])
		if len(args) != 3 || args[0] != "in srgb" {
			return contrastRGBA{}, false
		}
		parseStop := func(tok string) (contrastRGBA, float64, bool) {
			tok = strings.TrimSpace(tok)
			lastSpace := -1
			d := 0
			for i := 0; i < len(tok); i++ {
				if tok[i] == '(' {
					d++
				} else if tok[i] == ')' {
					d--
				} else if tok[i] == ' ' && d == 0 {
					lastSpace = i
				}
			}
			pct := -1.0
			colPart := tok
			if lastSpace > 0 && strings.HasSuffix(tok[lastSpace+1:], "%") {
				if v, err := strconv.ParseFloat(strings.TrimSuffix(tok[lastSpace+1:], "%"), 64); err == nil {
					pct = v
					colPart = strings.TrimSpace(tok[:lastSpace])
				}
			}
			c, ok := resolveCSSColor(colPart, vars, depth+1)
			return c, pct, ok
		}
		ca, pa, okA := parseStop(args[1])
		cb, pb, okB := parseStop(args[2])
		if !okA || !okB {
			return contrastRGBA{}, false
		}
		if pa < 0 && pb < 0 {
			pa = 50
		} else if pa < 0 {
			pa = 100 - pb
		} else if pb >= 0 && math.Abs(pa+pb-100) > 1e-6 {
			sum := pa + pb
			if sum <= 0 {
				return contrastRGBA{}, false
			}
			pa = pa * 100 / sum
		}
		return contrastMixSRGB(ca, pa, cb), true
	}
	if m := reContrastRGB.FindStringSubmatch(s); m != nil {
		r, _ := strconv.ParseFloat(m[1], 64)
		g, _ := strconv.ParseFloat(m[2], 64)
		b, _ := strconv.ParseFloat(m[3], 64)
		a := 1.0
		if m[4] != "" {
			if strings.HasSuffix(m[4], "%") {
				v, _ := strconv.ParseFloat(strings.TrimSuffix(m[4], "%"), 64)
				a = v / 100
			} else {
				a, _ = strconv.ParseFloat(m[4], 64)
			}
		}
		return contrastRGBA{r / 255, g / 255, b / 255, a}, true
	}
	if m := reContrastSRGB.FindStringSubmatch(s); m != nil {
		r, _ := strconv.ParseFloat(m[1], 64)
		g, _ := strconv.ParseFloat(m[2], 64)
		b, _ := strconv.ParseFloat(m[3], 64)
		a := 1.0
		if m[4] != "" {
			a, _ = strconv.ParseFloat(m[4], 64)
		}
		return contrastRGBA{r, g, b, a}, true
	}
	return contrastRGBA{}, false
}

type cssRuleBlock struct {
	selector string
	props    map[string]string
	order    int
}

func parseTopLevelCSSRules(src string) []cssRuleBlock {
	var out []cssRuleBlock
	src = regexp.MustCompile(`(?s)/\*.*?\*/`).ReplaceAllString(src, "")
	i, n := 0, len(src)
	for i < n {
		open := strings.IndexByte(src[i:], '{')
		if open < 0 {
			break
		}
		sel := strings.TrimSpace(src[i : i+open])
		bodyStart := i + open + 1
		depth := 1
		j := bodyStart
		for j < n && depth > 0 {
			if src[j] == '{' {
				depth++
			} else if src[j] == '}' {
				depth--
			}
			j++
		}
		if depth != 0 {
			break
		}
		body := src[bodyStart : j-1]
		if !strings.HasPrefix(sel, "@") {
			props := map[string]string{}
			for _, decl := range strings.Split(body, ";") {
				colon := strings.IndexByte(decl, ':')
				if colon <= 0 {
					continue
				}
				k := strings.TrimSpace(decl[:colon])
				v := strings.TrimSpace(decl[colon+1:])
				if k != "" {
					props[k] = v
				}
			}
			out = append(out, cssRuleBlock{selector: sel, props: props, order: len(out)})
		}
		i = j
	}
	return out
}

func loadShippedAuroraTokens(t *testing.T) (map[string]string, []cssRuleBlock, []cssRuleBlock) {
	t.Helper()
	stylesRaw, err := os.ReadFile("assets/styles.css")
	if err != nil {
		t.Fatalf("read assets/styles.css: %v", err)
	}
	planRaw, err := os.ReadFile("assets/plan.css")
	if err != nil {
		t.Fatalf("read assets/plan.css: %v", err)
	}
	auroraRaw, err := os.ReadFile("assets/aurora.css")
	if err != nil {
		t.Fatalf("read assets/aurora.css: %v", err)
	}
	stylesRules := parseTopLevelCSSRules(string(stylesRaw))
	planRules := parseTopLevelCSSRules(string(planRaw))
	auroraRules := parseTopLevelCSSRules(string(auroraRaw))
	vars := map[string]string{}
	for _, r := range stylesRules {
		if r.selector == ":root" {
			for k, v := range r.props {
				if strings.HasPrefix(k, "--") {
					vars[k] = v
				}
			}
		}
	}
	for _, r := range auroraRules {
		if r.selector == ":root" || r.selector == ":root, html[data-theme=aurora]" {
			for k, v := range r.props {
				if strings.HasPrefix(k, "--") {
					vars[k] = v
				}
			}
		}
	}
	return vars, stylesRules, planRules
}

func mustRuleProp(t *testing.T, rules []cssRuleBlock, exactSel, prop string) (string, int) {
	t.Helper()
	for i := len(rules) - 1; i >= 0; i-- {
		for _, part := range splitTopLevelCommas(rules[i].selector) {
			if strings.TrimSpace(part) == exactSel {
				if v, ok := rules[i].props[prop]; ok {
					return v, rules[i].order
				}
			}
		}
	}
	t.Fatalf("missing CSS property %q on selector %q in shipped stylesheet", prop, exactSel)
	return "", -1
}

func mustResolve(t *testing.T, expr string, vars map[string]string) contrastRGBA {
	t.Helper()
	c, ok := resolveCSSColor(expr, vars, 0)
	if !ok {
		t.Fatalf("failed to resolve CSS color %q", expr)
	}
	return c
}

func assertContrastAA(t *testing.T, label string, fg, bg, backdrop contrastRGBA) float64 {
	t.Helper()
	effBg := bg
	if effBg.a < 1 {
		effBg = contrastOver(effBg, backdrop)
	}
	effFg := contrastOver(fg, effBg)
	rf := contrastRatio(effFg, effBg)
	r8 := contrastRatio(effFg.round8(), effBg.round8())
	if rf < 4.5 || r8 < 4.5 {
		t.Errorf("%s: %s on %s = frac %.3f:1, 8bit %.3f:1 (want >= 4.5:1)", label, effFg.hex(), effBg.hex(), rf, r8)
	}
	return math.Min(rf, r8)
}

func TestGraphContrast_ShippedCSS(t *testing.T) {
	vars, stylesRules, planRules := loadShippedAuroraTokens(t)
	white := contrastRGBA{1, 1, 1, 1}
	dark := mustResolve(t, "var(--surface-bg)", vars)

	// Verify task-scoped selected fill sits in styles.css after the general non-task rule,
	// preserves the 2px --select-ring outline, and leaves non-task selection (26%) unchanged.
	baseSelFill, baseOrder := mustRuleProp(t, stylesRules, ".dag-svg .g-node.is-dense.is-selected .node-bg", "fill")
	baseSelStroke, _ := mustRuleProp(t, stylesRules, ".dag-svg .g-node.is-dense.is-selected .node-bg", "stroke")
	baseSelWidth, _ := mustRuleProp(t, stylesRules, ".dag-svg .g-node.is-dense.is-selected .node-bg", "stroke-width")
	if baseSelFill != "color-mix(in srgb, var(--accent-primary) 26%, var(--surface-card))" {
		t.Fatalf("unexpected non-task selected fill %q (expected unchanged 26%% mix)", baseSelFill)
	}
	if baseSelStroke != "var(--select-ring)" || baseSelWidth != "2" {
		t.Fatalf("unexpected selected outline stroke=%q width=%q", baseSelStroke, baseSelWidth)
	}
	taskSelFill, taskOrder := mustRuleProp(t, stylesRules, `.dag-svg .g-node.is-dense[data-kind="task"]:is(.is-selected, [aria-pressed="true"]) .node-bg`, "fill")
	if taskOrder <= baseOrder {
		t.Fatalf("task-scoped selected fill (order %d) must follow general rule (order %d)", taskOrder, baseOrder)
	}
	if _, ord := mustRuleProp(t, stylesRules, `.dag-svg .g-node[data-kind="task"]:is(.is-selected, [aria-pressed="true"]) .node-bg`, "fill"); ord <= baseOrder {
		t.Fatalf("non-dense task selected fill must follow general rule")
	}
	selBg := mustResolve(t, taskSelFill, vars)
	if selBg.a < 1 {
		t.Fatalf("selected task .node-bg must remain opaque, got alpha=%v", selBg.a)
	}
	if got := selBg.hex(); got != "#222b3f" {
		t.Fatalf("selected task .node-bg = %s (from %q), want #222b3f (10%% mix)", got, taskSelFill)
	}

	// Ghost task cards must remain at opacity 1 (no backdrop bleed).
	if ghostOp, _ := mustRuleProp(t, stylesRules, ".g-node.is-ghost", "opacity"); ghostOp != "1" {
		t.Fatalf(".g-node.is-ghost opacity = %q, want 1", ghostOp)
	}

	get := func(sel, prop string) contrastRGBA {
		v, _ := mustRuleProp(t, stylesRules, sel, prop)
		return mustResolve(t, v, vars)
	}
	baseTitle := get(".g-node .node-title", "fill")
	baseSub := get(".g-node .node-sub", "fill")
	workerFg := get(".g-node .node-worker-text", "fill")
	whyDefault := get(".g-node .node-worker-text.is-why", "fill")
	whyInput := get(`.g-node[data-visual-state="needs_input"] .node-worker-text.is-why`, "fill")
	whyFailed := get(`.g-node[data-bucket="failed"] .node-worker-text.is-why`, "fill")
	shelfBg := get(".g-node.is-dense .node-shelf", "fill")
	footerTok := get(".g-node.is-dense .node-footer-tok", "fill")

	type stateSpec struct {
		name  string
		bg    contrastRGBA
		title contrastRGBA
		sub   contrastRGBA
		why   contrastRGBA
		wash  bool
		stHex contrastRGBA
	}
	states := []stateSpec{
		{"ok", get(`.g-node.is-dense[data-bucket="ok"] .node-bg`, "fill"), baseTitle, get(`.g-node[data-bucket="ok"] .node-sub`, "fill"), whyDefault, true, mustResolve(t, "var(--stripe-ok)", vars)},
		{"running", get(`.g-node.is-dense[data-bucket="running"] .node-bg`, "fill"), baseTitle, get(`.g-node[data-bucket="running"] .node-sub`, "fill"), whyDefault, true, mustResolve(t, "var(--stripe-active)", vars)},
		{"pending", get(`.g-node.is-dense[data-bucket="pending"] .node-bg`, "fill"), get(`.g-node[data-bucket="pending"] .node-title`, "fill"), baseSub, whyDefault, false, mustResolve(t, "var(--ink-muted)", vars)},
		{"waiting", get(`.g-node.is-dense[data-bucket="waiting"]:where(:not([data-accord], [data-visual-state="review"])) .node-bg`, "fill"), baseTitle, get(`.g-node[data-bucket="waiting"]:where(:not([data-visual-state="review"], [data-accord])) .node-sub`, "fill"), whyDefault, true, mustResolve(t, "var(--stripe-waiting)", vars)},
		{"waiting_hold", get(`.g-node.is-dense[data-bucket="waiting_hold"] .node-bg`, "fill"), get(`.g-node[data-bucket="waiting_hold"] .node-title`, "fill"), get(`.g-node[data-bucket="waiting_hold"] .node-sub`, "fill"), whyDefault, true, mustResolve(t, "var(--stripe-hold)", vars)},
		{"review", get(`.g-node.is-dense[data-visual-state="review"]:where(:not([data-accord])) .node-bg`, "fill"), baseTitle, get(`.g-node[data-visual-state="review"]:where(:not([data-accord])) .node-sub`, "fill"), whyDefault, true, mustResolve(t, "var(--review-hue)", vars)},
		{"needs_input", get(`.g-node.is-dense[data-visual-state="needs_input"] .node-bg`, "fill"), baseTitle, get(`.g-node[data-visual-state="needs_input"] .node-sub`, "fill"), whyInput, true, mustResolve(t, "var(--input-hue)", vars)},
		{"recovering", get(`.g-node.is-dense[data-visual-state="recovering"] .node-bg`, "fill"), baseTitle, get(`.g-node[data-visual-state="recovering"] .node-sub`, "fill"), whyDefault, true, mustResolve(t, "var(--recover-hue)", vars)},
		{"blocked", get(`.g-node.is-dense[data-bucket="blocked"] .node-bg`, "fill"), baseTitle, get(`.g-node[data-bucket="blocked"] .node-sub`, "fill"), whyDefault, true, mustResolve(t, "var(--stripe-warn)", vars)},
		{"failed", get(`.g-node.is-dense[data-bucket="failed"] .node-bg`, "fill"), baseTitle, get(`.g-node[data-bucket="failed"] .node-sub`, "fill"), whyFailed, true, mustResolve(t, "var(--stripe-err)", vars)},
		{"superseded", get(`.g-node.is-dense[data-bucket="superseded"] .node-bg`, "fill"), get(`.g-node[data-bucket="superseded"] .node-title`, "fill"), get(`.g-node[data-bucket="superseded"] .node-sub`, "fill"), whyDefault, false, mustResolve(t, "var(--superseded-fg)", vars)},
		{"ghost", get(`.g-node.is-dense[data-bucket="skipped"] .node-bg`, "fill"), get(`.g-node.is-ghost:not([data-bucket="superseded"]) .node-title`, "fill"), get(`.g-node.is-ghost:not([data-bucket="superseded"]) .node-sub`, "fill"), whyDefault, false, mustResolve(t, "var(--ink-muted)", vars)},
	}

	// Read internal mist & top-wash peak opacities directly from shipped 04_graph_nodes.js.
	nodesJS, err := os.ReadFile("assets/js/04_graph_nodes.js")
	if err != nil {
		t.Fatalf("read assets/js/04_graph_nodes.js: %v", err)
	}
	mistMatch := regexp.MustCompile(`mistStop0.*'stop-opacity':\s*'([0-9.]+)'`).FindSubmatch(nodesJS)
	washMatch := regexp.MustCompile(`topStop0.*'stop-opacity':\s*'([0-9.]+)'`).FindSubmatch(nodesJS)
	if mistMatch == nil || washMatch == nil {
		t.Fatal("could not locate mist/top-wash stop-opacity in assets/js/04_graph_nodes.js")
	}
	mistPeak, _ := strconv.ParseFloat(string(mistMatch[1]), 64)
	washPeak, _ := strconv.ParseFloat(string(washMatch[1]), 64)
	mistAt := func(u, v float64) float64 {
		d := math.Hypot(u-0.94, v-0.30) / 0.64
		if d >= 0.74 {
			return 0
		}
		return mistPeak * (1 - d/0.74)
	}
	washAt := func(v float64) float64 {
		if v >= 0.48 {
			return 0
		}
		return washPeak * (1 - v/0.48)
	}
	brightEl := []contrastRGBA{
		mustResolve(t, "#fbbf24", vars),
		mustResolve(t, "var(--stripe-ok)", vars),
		mustResolve(t, "#93c5fd", vars),
		mustResolve(t, "#60a5fa", vars),
	}

	minRatio := 999.0
	rec := func(label string, fg, bg contrastRGBA) {
		if r := assertContrastAA(t, label, fg, bg, white); r < minRatio {
			minRatio = r
		}
	}
	for _, st := range states {
		if st.bg.a < 1 {
			t.Errorf("%s rest .node-bg must be opaque, got alpha=%v", st.name, st.bg.a)
		}
		for _, mode := range []struct {
			tag string
			bg  contrastRGBA
		}{{"rest", st.bg}, {"selected", selBg}} {
			rec(mode.tag+" "+st.name+" title", st.title, mode.bg)
			rec(mode.tag+" "+st.name+" sub", st.sub, mode.bg)
			rec(mode.tag+" "+st.name+" worker", workerFg, mode.bg)
			rec(mode.tag+" "+st.name+" why", st.why, mode.bg)
			if st.wash {
				for idx, eh := range brightEl {
					bgTit := contrastOver(eh.withAlpha(mistAt(0.833, 0.32)), contrastOver(st.stHex.withAlpha(washAt(0.32)), mode.bg))
					bgSub := contrastOver(eh.withAlpha(mistAt(0.527, 0.439)), contrastOver(st.stHex.withAlpha(washAt(0.439)), mode.bg))
					bgRow3 := contrastOver(eh.withAlpha(mistAt(0.936, 0.605)), mode.bg)
					rec(fmt.Sprintf("%s %s title+grad[%d]", mode.tag, st.name, idx), st.title, bgTit)
					rec(fmt.Sprintf("%s %s sub+grad[%d]", mode.tag, st.name, idx), st.sub, bgSub)
					rec(fmt.Sprintf("%s %s worker+grad[%d]", mode.tag, st.name, idx), workerFg, bgRow3)
					rec(fmt.Sprintf("%s %s why+grad[%d]", mode.tag, st.name, idx), st.why, bgRow3)
				}
				// No-model-orb right-edge title peak (elHex falls back to stHex).
				bgPeak := contrastOver(st.stHex.withAlpha(mistAt(0.94, 0.24)), contrastOver(st.stHex.withAlpha(washAt(0.24)), mode.bg))
				rec(mode.tag+" "+st.name+" title+noOrbPeak", st.title, bgPeak)
			}
		}
	}

	// Shared pills, footer shelf, proxy title, and plan.css translucent unbucketed card over #ffffff peak plasma.
	rec("shelf footer-tok", footerTok, shelfBg)
	rec("shelf ghost footer-tok", get(`.g-node.is-ghost:not([data-bucket="superseded"]) .node-footer-tok`, "fill"), shelfBg)
	rec("host pill", get(".g-node.is-dense .node-host-text", "fill"), get(".g-node.is-dense .node-host-bg", "fill"))
	rec("retry pill default", get(".node-retry-text", "fill"), get(".node-retry-bg", "fill"))
	rec("retry pill recovering", get(`.g-node[data-visual-state="recovering"] .node-retry-text`, "fill"), get(`.g-node[data-visual-state="recovering"] .node-retry-bg`, "fill"))
	rec("retry pill needs_input", get(`.g-node[data-visual-state="needs_input"] .node-retry-text`, "fill"), get(`.g-node[data-visual-state="needs_input"] .node-retry-bg`, "fill"))
	rec("wit pill ok", get(".node-wit-badge.is-ok .node-wit-text", "fill"), get(".node-wit-badge.is-ok .node-wit-bg", "fill"))
	rec("wit pill review", get(".node-wit-badge.is-review .node-wit-text", "fill"), get(".node-wit-badge.is-review .node-wit-bg", "fill"))
	rec("wit dissent on shelf", get(".node-wit-badge:is(.is-dissent, .is-failed) .node-wit-text", "fill"), shelfBg)
	rec("proxy title", get(".g-node.is-proxy .node-proxy-title", "fill"), get(".g-node.is-proxy .node-proxy-bg", "fill"))

	unbucketedExpr, _ := mustRuleProp(t, planRules, `:where(.graph-surface[data-living-grid]:not([data-living-grid="off"])) .g-node.is-dense:where(:not(.is-selected, [aria-pressed="true"], :hover, [data-hover="true"], .is-ghost, [data-bucket], [data-kind="cluster"])) .node-bg`, "fill")
	unbucketedBg := mustResolve(t, unbucketedExpr, vars)
	assertContrastAA(t, "plan.css unbucketed 94% sub over #fff", baseSub, unbucketedBg, white)
	assertContrastAA(t, "plan.css unbucketed 94% sub over dark", baseSub, unbucketedBg, dark)
	t.Logf("Shipped CSS contrast OK: selTask=%s, minRatio=%.3f:1", selBg.hex(), minRatio)
}

func TestGraphContrast_Canvas2DRenderer(t *testing.T) {
	vars, _, _ := loadShippedAuroraTokens(t)
	auroraPal, err := json.Marshal(map[string]string{
		"surfaceBg":  mustResolve(t, "var(--fb-bg)", vars).hex(),
		"cardBg":     mustResolve(t, "var(--fb-card)", vars).hex(),
		"cardBorder": mustResolve(t, "var(--fb-border)", vars).hex(),
		"inkFg":      mustResolve(t, "var(--fb-fg)", vars).hex(),
		"mutedFg":    mustResolve(t, "var(--fb-muted-fg)", vars).hex(),
	})
	if err != nil {
		t.Fatal(err)
	}
	prelude := `
function makeEl(tag) {
  const el = {
    tagName: String(tag || 'div').toUpperCase(),
    style: {}, children: [], attrs: {},
    setAttribute(k, v) { this.attrs[k] = String(v); },
    getAttribute(k) { return this.attrs[k] ?? null; },
    appendChild(c) { c.parentNode = this; this.children.push(c); return c; },
    insertBefore(c, ref) { c.parentNode = this; const i = this.children.indexOf(ref); if (i >= 0) this.children.splice(i, 0, c); else this.children.push(c); return c; },
    remove() { if (this.parentNode) { const i = this.parentNode.children.indexOf(this); if (i >= 0) this.parentNode.children.splice(i, 1); this.parentNode = null; } },
    addEventListener() {}, removeEventListener() {},
    getBoundingClientRect() { return { left: 0, top: 0, width: 1200, height: 800 }; },
  };
  return el;
}
globalThis.document = { createElement: makeEl, documentElement: { dataset: { theme: 'aurora' }, style: {} } };
globalThis.__nectere = { _graphInternals: { HAS_CANVAS: true } };
`
	script := `
const G = globalThis.__nectere._graphInternals;
const auroraPalette = ` + string(auroraPal) + `;

function parseColor(s) {
  s = String(s || '').trim().toLowerCase();
  if (s.startsWith('#')) {
    let h = s.slice(1);
    if (h.length === 3) h = h[0]+h[0]+h[1]+h[1]+h[2]+h[2];
    const n = parseInt(h, 16);
    return { r: ((n >> 16) & 255) / 255, g: ((n >> 8) & 255) / 255, b: (n & 255) / 255, a: 1 };
  }
  const m = s.match(/^rgba?\(\s*([0-9.]+)\s*,\s*([0-9.]+)\s*,\s*([0-9.]+)(?:\s*,\s*([0-9.]+))?\s*\)$/);
  assert(m, 'unparsed canvas color: ' + s);
  return { r: Number(m[1]) / 255, g: Number(m[2]) / 255, b: Number(m[3]) / 255, a: m[4] === undefined ? 1 : Number(m[4]) };
}
function over(fg, bg) {
  const a = fg.a + bg.a * (1 - fg.a);
  if (a <= 0) return { r: 0, g: 0, b: 0, a: 0 };
  return {
    r: (fg.r * fg.a + bg.r * bg.a * (1 - fg.a)) / a,
    g: (fg.g * fg.a + bg.g * bg.a * (1 - fg.a)) / a,
    b: (fg.b * fg.a + bg.b * bg.a * (1 - fg.a)) / a,
    a,
  };
}
function lin(x) { return x <= 0.04045 ? x / 12.92 : Math.pow((x + 0.055) / 1.055, 2.4); }
function ratio(a, b) {
  const la = 0.2126 * lin(a.r) + 0.7152 * lin(a.g) + 0.0722 * lin(a.b);
  const lb = 0.2126 * lin(b.r) + 0.7152 * lin(b.g) + 0.0722 * lin(b.b);
  return (Math.max(la, lb) + 0.05) / (Math.min(la, lb) + 0.05);
}
function round8(c) { return { r: Math.round(c.r * 255) / 255, g: Math.round(c.g * 255) / 255, b: Math.round(c.b * 255) / 255, a: c.a }; }
function toHex(c) { const b = (x) => Math.round(Math.max(0, Math.min(1, x)) * 255).toString(16).padStart(2, '0'); return '#' + b(c.r) + b(c.g) + b(c.b); }

function makeRecorder() {
  const fills = [], strokes = [], texts = [];
  let dash = [], curRect = null;
  const ctx = {
    globalAlpha: 1, fillStyle: '#000', strokeStyle: '#000', lineWidth: 1,
    font: '', textBaseline: 'middle', lineCap: 'butt', lineJoin: 'miter',
    setTransform() {}, clearRect() {}, save() {}, restore() {},
    beginPath() { curRect = null; }, closePath() {},
    moveTo() {}, lineTo() {}, arcTo() {}, bezierCurveTo() {}, arc() {},
    roundRect(x, y, w, h) { curRect = { x, y, w, h }; },
    setLineDash(d) { dash = Array.from(d || []); },
    fill() { if (curRect) fills.push({ ...curRect, fill: String(ctx.fillStyle), alpha: ctx.globalAlpha }); },
    fillRect(x, y, w, h) { fills.push({ x, y, w, h, fill: String(ctx.fillStyle), alpha: ctx.globalAlpha }); },
    stroke() { if (curRect) strokes.push({ ...curRect, stroke: String(ctx.strokeStyle), lw: ctx.lineWidth, dash: dash.slice(), alpha: ctx.globalAlpha }); },
    fillText(text, x, y) { texts.push({ text: String(text), x, y, fill: String(ctx.fillStyle), alpha: ctx.globalAlpha, fillIdx: fills.length }); },
  };
  return { ctx, fills, strokes, texts };
}

function sampleSurfaceAt(fills, count, x, y, backdrop) {
  let acc = { r: 0, g: 0, b: 0, a: 0 };
  for (let i = 0; i < count; i++) {
    const f = fills[i];
    if (x >= f.x && x <= f.x + f.w && y >= f.y && y <= f.y + f.h) {
      const c = parseColor(f.fill);
      acc = over({ ...c, a: c.a * f.alpha }, acc);
    }
  }
  return over(acc, backdrop);
}

const origCreate = document.createElement;
function renderWith(sceneOpts, vpOpts) {
  const rec = makeRecorder();
  document.createElement = (tag) => {
    const el = origCreate(tag);
    if (String(tag).toLowerCase() === 'canvas') el.getContext = (k) => (k === '2d' ? rec.ctx : null);
    return el;
  };
  const sc = G.createCanvasGraphScene({ container: origCreate('div') });
  document.createElement = origCreate;
  sc.setScene(sceneOpts);
  sc.render(vpOpts);
  return { sc, rec };
}

const WHITE = { r: 1, g: 1, b: 1, a: 1 };
const DARK = parseColor(auroraPalette.surfaceBg);
const allStates = [
  ['pending', 'pending', 'Queued', {}],
  ['ok', 'accepted', 'Accepted', { witnessPips: [{ name: 'v1', state: 'approve' }] }],
  ['running', 'active', 'Running', { hostTag: 'west-1' }],
  ['waiting', 'waiting_gate', 'Waiting', {}],
  ['blocked', 'blocked', 'Blocked', { whyText: 'Waiting on review' }],
  ['failed', 'rejected', 'Failed', { whyText: 'Witness dissent', isRetry: true, genLabel: 'g2', witnessPips: [{ name: 'v1', state: 'dissent' }] }],
  ['superseded', 'superseded', 'Superseded', {}],
  ['skipped', 'skipped', 'Skipped', {}],
  ['cancelled', 'cancelled', 'Cancelled', {}],
  ['bypassed', 'bypassed', 'Bypassed', {}],
  ['sealed', 'sealed', 'Sealed', {}],
  ['waiting', 'reported', 'In review', { witnessPips: [{ name: 'v1', state: 'approve' }, { name: 'v2', state: 'pending' }] }],
  ['running', 'active', 'Needs input', { needsInput: true, whyText: 'Approve step', isRetry: true, genLabel: 'g2' }],
  ['running', 'active', 'Recovering', { isRecovering: true, isRetry: true, genLabel: 'g2' }],
  ['waiting_hold', 'waiting_hold', 'On hold', { whyText: 'Deferred' }],
];

const nodes = [];
const pos = new Map();
allStates.forEach(([bucket, status, label, extra], i) => {
  const key = 'task:t_' + i;
  nodes.push({
    key, kind: 'task', id: 't_' + i, shape: 'rect', dense: true,
    title: 'Task ' + label, bucket, status, activityText: label,
    assigneeLabel: '@w1', durationLabel: '3m10s', ...extra,
  });
  pos.set(key, { x: 10 + (i % 5) * 240, y: 10 + Math.floor(i / 5) * 140, w: 220, h: 114 });
});

for (const [palName, pal] of [['aurora', auroraPalette], ['fallback', null]]) {
  for (const [modeName, k, selKey] of [['dense', 1, ''], ['dense-sel', 1, 'task:t_0'], ['proxy', 0.55, '']]) {
    const { sc, rec } = renderWith({ kind: 'dag', palette: pal, nodes, pos, edges: [] }, { width: 1600, height: 1000, k, tx: 0, ty: 0, selectedKey: selKey });
    assert(rec.texts.length >= allStates.length, palName + '/' + modeName + ' rendered texts=' + rec.texts.length);
    for (const t of rec.texts) {
      assert(t.alpha === 1, palName + '/' + modeName + ' lowered text alpha on ' + JSON.stringify(t));
      const fgRaw = parseColor(t.fill);
      const fgA = { ...fgRaw, a: fgRaw.a * t.alpha };
      for (const [bgName, bd] of [['dark', DARK], ['peak', WHITE]]) {
        const bg = sampleSurfaceAt(rec.fills, t.fillIdx, t.x + 2, t.y, bd);
        const fg = over(fgA, bg);
        const rf = ratio(fg, bg);
        const r8 = ratio(round8(fg), round8(bg));
        assert(rf >= 4.5 && r8 >= 4.5, palName + '/' + modeName + '/' + bgName + ' ' + t.text + ': ' + toHex(fg) + ' on ' + toHex(bg) + ' frac=' + rf.toFixed(3) + ' 8bit=' + r8.toFixed(3));
      }
    }
    if (modeName === 'dense') {
      const lowInks = new Set(['#64748b', '#397c78', '#ff536d']);
      for (const lbl of ['Queued', 'Failed', 'Superseded', 'Skipped', 'Cancelled', 'Bypassed']) {
        const hit = rec.texts.find((t) => t.text === lbl && (lbl !== 'Failed' || (t.y - 10) % 140 < 80));
        assert(hit, palName + ' missing stateTxt ' + lbl);
        assert(!lowInks.has(hit.fill.toLowerCase()), palName + ' ' + lbl + ' uses low-contrast stripe ink ' + hit.fill);
      }
      // Ghost task differentiation: distinct opaque bg + dashed border [4,3].
      for (const idx of [6, 7, 8, 9]) {
        const b = pos.get('task:t_' + idx);
        const card = rec.fills.find((f) => f.x === b.x && f.y === b.y && f.w === b.w && f.h === b.h);
        const brd = rec.strokes.find((s) => s.x === b.x && s.y === b.y && s.w === b.w && s.h === b.h);
        assert(card && card.alpha === 1 && card.fill.toLowerCase() !== '#181a2a', palName + ' ghost card ' + idx + ' not opaque/distinct: ' + JSON.stringify(card));
        assert(brd && brd.dash.length === 2 && brd.dash[0] === 4 && brd.dash[1] === 3, palName + ' ghost card ' + idx + ' missing dashed border: ' + JSON.stringify(brd));
      }
    }
    if (modeName === 'dense-sel') {
      const brd = rec.strokes.find((s) => s.x === 10 && s.y === 10 && s.w === 220 && s.h === 114);
      assert(brd && brd.stroke === '#8fd3ff' && brd.lw === 2, palName + ' selected card outline mismatch: ' + JSON.stringify(brd));
    }
    // Verify updateVisuals preserves task flag across pending -> superseded -> ok transitions.
    if (palName === 'aurora' && modeName === 'dense') {
      const next = nodes.map((n, i) => i === 0 ? { ...n, bucket: 'superseded', status: 'superseded', activityText: 'Superseded' } : n);
      assert(sc.updateVisuals({ kind: 'dag', palette: pal, nodes: next, edges: [] }), 'updateVisuals pending->superseded');
      rec.fills.length = 0; rec.strokes.length = 0; rec.texts.length = 0;
      sc.render({ width: 1600, height: 1000, k: 1, tx: 0, ty: 0 });
      const stripe = rec.fills.find((f) => f.x === 10 && f.y === 12 && f.w === 3);
      assert(stripe && stripe.fill === '#397c78' && stripe.alpha === 1, 'updated superseded task stripe stays opaque: ' + JSON.stringify(stripe));
      assert(!rec.texts.some((t) => t.alpha < 1), 'updated superseded task text stays alpha=1');
    }
    sc.destroy();
  }
}

// Non-task ghost node preserves 0.56 stripe alpha while keeping card bg & readable text opaque.
{
  const ntNodes = [
    { key: 'u', bucket: 'superseded', title: 'Old' },
    { key: 'p', bucket: 'pending', title: 'Wait' },
  ];
  const ntPos = new Map([['u', { x: 10, y: 10, w: 120, h: 40 }], ['p', { x: 150, y: 10, w: 120, h: 40 }]]);
  const { sc, rec } = renderWith({ kind: 'dag', nodes: ntNodes, pos: ntPos, edges: [] }, { width: 400, height: 200, k: 1, tx: 0, ty: 0 });
  const uStripe = rec.fills.find((f) => f.x === 10 && f.y === 12 && f.w === 3);
  const pStripe = rec.fills.find((f) => f.x === 150 && f.y === 12 && f.w === 3);
  assert(uStripe && uStripe.fill === '#397c78' && uStripe.alpha === 0.56, 'non-task superseded stripe keeps 0.56: ' + JSON.stringify(uStripe));
  assert(pStripe && pStripe.fill === '#64748b' && pStripe.alpha === 1, 'non-task pending stripe keeps 1: ' + JSON.stringify(pStripe));
  for (const t of rec.texts) {
    assert(t.alpha === 1, 'non-task text must stay alpha=1: ' + JSON.stringify(t));
    const bg = sampleSurfaceAt(rec.fills, t.fillIdx, t.x + 2, t.y, WHITE);
    const fg = over(parseColor(t.fill), bg);
    assert(ratio(fg, bg) >= 4.5, 'non-task text contrast over peak: ' + t.text + ' ' + ratio(fg, bg));
  }
  sc.destroy();
}

// Workspace nodes remain unchanged (kind: 'workspace').
{
  const wsNodes = [{ key: 'ws1', bucket: 'superseded', title: 'WS' }];
  const wsPos = new Map([['ws1', { x: 10, y: 10, w: 140, h: 48 }]]);
  const { sc, rec } = renderWith({ kind: 'workspace', nodes: wsNodes, pos: wsPos, edges: [] }, { width: 400, height: 200, k: 1, tx: 0, ty: 0 });
  const wsCard = rec.fills.find((f) => f.x === 10 && f.y === 10 && f.w === 140 && f.h === 48);
  assert(wsCard && wsCard.alpha === 0.56, 'workspace ghost node unchanged: ' + JSON.stringify(wsCard));
  sc.destroy();
}
`
	runJSHarness(t, t.Name(), []string{"assets/js/04_graph_canvas.js"}, true, prelude, script)
}

func TestGraphContrast_ChromeCascade(t *testing.T) {
	browser := os.Getenv("NECTERE_TEST_CHROME")
	if browser == "" {
		t.Skip("set NECTERE_TEST_CHROME to run Chromium CSS cascade contrast checks")
	}
	dir := t.TempDir()
	stylesRaw, err := os.ReadFile("assets/styles.css")
	if err != nil {
		t.Fatal(err)
	}
	planRaw, err := os.ReadFile("assets/plan.css")
	if err != nil {
		t.Fatal(err)
	}
	auroraRaw, err := os.ReadFile("assets/aurora.css")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "styles.css"), append(append(stylesRaw, '\n'), planRaw...), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "aurora.css"), auroraRaw, 0600); err != nil {
		t.Fatal(err)
	}
	page := `<!doctype html><html lang="en" data-theme="aurora"><head><meta charset="utf-8">
<link rel="stylesheet" href="styles.css">
<link rel="stylesheet" href="aurora.css">
<style>* { transition: none !important; }</style>
</head><body>
<div class="graph-surface" data-living-grid="titanium">
  <svg id="s" class="dag-svg" width="800" height="400"></svg>
</div>
<script>
const NS = 'http://www.w3.org/2000/svg';
const svg = document.getElementById('s');
const specs = [
  ['ok', ''], ['running', ''], ['pending', ''], ['waiting', ''], ['waiting_hold', ''],
  ['waiting', 'review'], ['running', 'needs_input'], ['running', 'recovering'],
  ['blocked', ''], ['failed', ''], ['superseded', ''], ['skipped', ''], ['cancelled', ''], ['bypassed', ''],
];
const ghosts = new Set(['superseded', 'skipped', 'cancelled', 'bypassed']);
const samples = [];
const checks = {};
function mkNode(kind, dense, bk, vs) {
  const g = document.createElementNS(NS, 'g');
  g.setAttribute('class', 'g-node' + (dense ? ' is-dense' : '') + (ghosts.has(bk) ? ' is-ghost' : ''));
  if (kind) g.setAttribute('data-kind', kind);
  if (bk) g.setAttribute('data-bucket', bk);
  if (vs) g.setAttribute('data-visual-state', vs);
  g.innerHTML = '<rect class="node-bg"/><rect class="node-shelf"/><text class="node-title">T</text><text class="node-sub">S</text><text class="node-worker-text">W</text><text class="node-worker-text is-why">Y</text><text class="node-footer-tok">1m</text>';
  svg.appendChild(g);
  return g;
}
function sample(g, tag) {
  const bg = getComputedStyle(g.querySelector('.node-bg')).fill;
  const shelf = getComputedStyle(g.querySelector('.node-shelf')).fill;
  const op = getComputedStyle(g).opacity;
  for (const [sel, name, surf] of [
    ['.node-title', 'title', bg],
    ['.node-sub', 'sub', bg],
    ['.node-worker-text:not(.is-why)', 'worker', bg],
    ['.node-worker-text.is-why', 'why', bg],
    ['.node-footer-tok', 'ftok', shelf],
  ]) {
    const el = g.querySelector(sel);
    samples.push({ label: tag + ' ' + name, fg: getComputedStyle(el).fill, bg: surf, opacity: op });
  }
  return bg;
}
for (const [bk, vs] of specs) {
  const g = mkNode('task', true, bk, vs);
  const tag = bk + (vs ? '(' + vs + ')' : '');
  sample(g, 'rest ' + tag);
  g.classList.add('is-selected');
  checks['sel:' + tag] = sample(g, 'sel ' + tag);
  if (bk === 'pending') {
    const bgCS = getComputedStyle(g.querySelector('.node-bg'));
    checks.pendStroke = bgCS.stroke;
    checks.pendStrokeW = bgCS.strokeWidth;
  }
  g.classList.remove('is-selected');
  g.setAttribute('aria-pressed', 'true');
  checks['pressed:' + tag] = sample(g, 'pressed ' + tag);
  g.remove();
}
// Non-dense task selected
const ndt = mkNode('task', false, 'pending', '');
ndt.classList.add('is-selected');
checks.nonDenseTaskSel = getComputedStyle(ndt.querySelector('.node-bg')).fill;
ndt.remove();
// Non-task cluster & accord must remain unchanged at 26% (#324761)
for (const k of ['cluster', 'accord']) {
  const g = mkNode(k, true, 'pending', '');
  g.classList.add('is-selected');
  checks['nontask:' + k] = getComputedStyle(g.querySelector('.node-bg')).fill;
  g.remove();
}
// Proxy node
const pg = document.createElementNS(NS, 'g');
pg.setAttribute('class', 'g-node is-proxy');
pg.innerHTML = '<rect class="node-proxy-bg"/><text class="node-proxy-title">P</text>';
svg.appendChild(pg);
samples.push({
  label: 'proxy title',
  fg: getComputedStyle(pg.querySelector('.node-proxy-title')).fill,
  bg: getComputedStyle(pg.querySelector('.node-proxy-bg')).fill,
  opacity: getComputedStyle(pg).opacity,
});
pg.classList.add('is-selected');
samples.push({
  label: 'proxy sel title',
  fg: getComputedStyle(pg.querySelector('.node-proxy-title')).fill,
  bg: getComputedStyle(pg.querySelector('.node-proxy-bg')).fill,
  opacity: getComputedStyle(pg).opacity,
});
pg.remove();
document.title = 'CONTRAST_RESULT:' + JSON.stringify({ samples, checks });
</script></body></html>`
	pagePath := filepath.Join(dir, "contrast.html")
	if err := os.WriteFile(pagePath, []byte(page), 0600); err != nil {
		t.Fatal(err)
	}
	prof := filepath.Join(dir, "prof")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	out, runErr := exec.CommandContext(ctx, browser, "--headless", "--no-first-run", "--no-default-browser-check",
		"--user-data-dir="+prof, "--dump-dom", "file://"+pagePath).CombinedOutput()
	if runErr != nil {
		t.Fatalf("Chrome contrast cascade failed: %v\n%s", runErr, out)
	}
	m := regexp.MustCompile(`<title>CONTRAST_RESULT:([\s\S]*?)</title>`).FindSubmatch(out)
	if len(m) != 2 {
		t.Fatalf("missing CONTRAST_RESULT marker in Chrome output:\n%s", out)
	}
	var res struct {
		Samples []struct {
			Label   string `json:"label"`
			FG      string `json:"fg"`
			BG      string `json:"bg"`
			Opacity string `json:"opacity"`
		} `json:"samples"`
		Checks map[string]string `json:"checks"`
	}
	if err := json.Unmarshal([]byte(html.UnescapeString(string(m[1]))), &res); err != nil {
		t.Fatalf("parse CONTRAST_RESULT: %v", err)
	}
	mustHex := func(key, want string) {
		raw := res.Checks[key]
		c, ok := resolveCSSColor(raw, nil, 0)
		if !ok {
			t.Fatalf("check %s unparsed color %q", key, raw)
		}
		if c.hex() != want {
			t.Errorf("check %s = %s (raw %q), want %s", key, c.hex(), raw, want)
		}
	}
	mustHex("sel:pending", "#222b3f")
	mustHex("pressed:pending", "#222b3f")
	mustHex("sel:skipped", "#222b3f")
	mustHex("nonDenseTaskSel", "#222b3f")
	mustHex("pendStroke", "#8fd3ff")
	if res.Checks["pendStrokeW"] != "2px" {
		t.Errorf("selected task stroke-width = %q, want 2px", res.Checks["pendStrokeW"])
	}
	mustHex("nontask:cluster", "#324761")
	mustHex("nontask:accord", "#324761")

	white := contrastRGBA{1, 1, 1, 1}
	dark := contrastRGBA{12.0 / 255, 13.0 / 255, 22.0 / 255, 1}
	minRatio := 999.0
	for _, s := range res.Samples {
		if s.Opacity != "1" {
			t.Errorf("%s: opacity = %q, want 1", s.Label, s.Opacity)
		}
		fg, okF := resolveCSSColor(s.FG, nil, 0)
		bg, okB := resolveCSSColor(s.BG, nil, 0)
		if !okF || !okB {
			t.Fatalf("%s: unparsed fg=%q bg=%q", s.Label, s.FG, s.BG)
		}
		for _, bd := range []contrastRGBA{dark, white} {
			if r := assertContrastAA(t, s.Label, fg, bg, bd); r < minRatio {
				minRatio = r
			}
		}
	}
	t.Logf("Chrome cascade contrast OK: %d samples, minRatio=%.3f:1", len(res.Samples), minRatio)
}
