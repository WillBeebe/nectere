package decisions

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// TextprotoMapping preserves round-trip mapping when question or option IDs are sanitized.
type TextprotoMapping struct {
	QuestionKeyToOrig  map[string]string
	ChoiceOptionToOrig map[string]map[string]string
}

// MarshalQuotaBucketExtensionTextproto builds the Stubby request_extensions_file
// payload for Beyond's QuotaBucketExtension (e.g. "developer-transform/shared-g3-gemini-quota").
func MarshalQuotaBucketExtensionTextproto(bucket string) (string, error) {
	b := strings.TrimSpace(bucket)
	team, name, ok := strings.Cut(b, "/")
	team = strings.TrimSpace(team)
	name = strings.TrimSpace(name)
	if !ok || team == "" || name == "" || strings.Contains(name, "/") {
		return "", fmt.Errorf("decisions: invalid quota bucket %q (want team/name)", bucket)
	}
	var out strings.Builder
	out.WriteString("[beyond.QuotaBucketExtension.message_set_extension] {\n")
	out.WriteString("  quota_bucket_key {\n")
	fmt.Fprintf(&out, "    team: %s\n", quoteTextprotoString(team))
	fmt.Fprintf(&out, "    name: %s\n", quoteTextprotoString(name))
	out.WriteString("  }\n")
	out.WriteString("}\n")
	return out.String(), nil
}

// MarshalCreateDecisionTextproto serializes a CreateDecisionRequest into Beyond
// Decisions protobuf text format, sanitizing question keys and option IDs
// (1..128 ASCII chars, <64 options).
func MarshalCreateDecisionTextproto(req CreateDecisionRequest) (string, error) {
	txt, _, err := MarshalCreateDecisionTextprotoWithMapping(req)
	return txt, err
}

// MarshalCreateDecisionTextprotoWithMapping behaves like MarshalCreateDecisionTextproto
// and returns the reverse sanitization mapping for unmapping response keys/options.
func MarshalCreateDecisionTextprotoWithMapping(req CreateDecisionRequest) (string, TextprotoMapping, error) {
	sanReq, mapping, err := prepareCreateDecisionRequest(req)
	if err != nil {
		return "", TextprotoMapping{}, err
	}

	var b strings.Builder
	fmt.Fprintf(&b, "model: %s\n", quoteTextprotoString(sanReq.Model))
	for _, c := range sanReq.Input {
		b.WriteString("input {\n  text {\n")
		fmt.Fprintf(&b, "    text: %s\n", quoteTextprotoString(c.Text.Text))
		b.WriteString("  }\n}\n")
	}
	if sanReq.Temperature > 0 {
		fmt.Fprintf(&b, "temperature: %s\n", strconv.FormatFloat(sanReq.Temperature, 'g', -1, 64))
	}
	if sanReq.ExecutionMode != "" {
		fmt.Fprintf(&b, "execution_mode: %s\n", sanReq.ExecutionMode)
	}

	for _, sKey := range sanReq.QuestionOrder {
		q := sanReq.Questions[sKey]
		b.WriteString("questions {\n")
		fmt.Fprintf(&b, "  key: %s\n", quoteTextprotoString(sKey))
		b.WriteString("  value {\n")
		for _, inst := range q.Instructions {
			b.WriteString("    instructions {\n      text {\n")
			fmt.Fprintf(&b, "        text: %s\n", quoteTextprotoString(inst.Text.Text))
			b.WriteString("      }\n    }\n")
		}
		switch {
		case q.Noul != nil:
			if q.Noul.Criteria != nil && (q.Noul.Criteria.TrueDescription != "" || q.Noul.Criteria.FalseDescription != "") {
				b.WriteString("    noul {\n      criteria {\n")
				if q.Noul.Criteria.TrueDescription != "" {
					fmt.Fprintf(&b, "        true_description: %s\n", quoteTextprotoString(q.Noul.Criteria.TrueDescription))
				}
				if q.Noul.Criteria.FalseDescription != "" {
					fmt.Fprintf(&b, "        false_description: %s\n", quoteTextprotoString(q.Noul.Criteria.FalseDescription))
				}
				b.WriteString("      }\n    }\n")
			} else {
				b.WriteString("    noul {}\n")
			}
		case q.Choice != nil:
			b.WriteString("    choice {\n")
			for _, optID := range q.Choice.OrderedIDs {
				b.WriteString("      criteria {\n")
				fmt.Fprintf(&b, "        key: %s\n", quoteTextprotoString(optID))
				fmt.Fprintf(&b, "        value: %s\n", quoteTextprotoString(q.Choice.Criteria[optID]))
				b.WriteString("      }\n")
			}
			if q.Choice.IncludeNoneOfAbove {
				b.WriteString("      include_none_of_above: true\n")
			}
			b.WriteString("    }\n")
		case q.Score != nil:
			b.WriteString("    score {\n")
			for _, lvl := range q.Score.Criteria {
				fmt.Fprintf(&b, "      criteria: %s\n", quoteTextprotoString(lvl))
			}
			b.WriteString("    }\n")
		}
		b.WriteString("  }\n")
		b.WriteString("}\n")
	}

	return b.String(), mapping, nil
}

func prepareCreateDecisionRequest(req CreateDecisionRequest) (CreateDecisionRequest, TextprotoMapping, error) {
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = DefaultModel
	}
	if len(req.Input) == 0 {
		return CreateDecisionRequest{}, TextprotoMapping{}, errors.New("decisions: CreateDecisionRequest requires non-empty input")
	}
	if len(req.Questions) == 0 {
		return CreateDecisionRequest{}, TextprotoMapping{}, errors.New("decisions: CreateDecisionRequest requires at least one question")
	}
	if len(req.Questions) > MaxQuestions {
		return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: too many questions (%d > %d)", len(req.Questions), MaxQuestions)
	}
	if req.Temperature < 0 || math.IsNaN(req.Temperature) || math.IsInf(req.Temperature, 0) {
		return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: invalid temperature %v", req.Temperature)
	}

	var cleanInput []Content
	for _, c := range req.Input {
		if c.Text == nil || strings.TrimSpace(c.Text.Text) == "" {
			continue
		}
		cleanInput = append(cleanInput, Content{Text: &TextContent{Text: c.Text.Text}})
	}
	if len(cleanInput) == 0 {
		return CreateDecisionRequest{}, TextprotoMapping{}, errors.New("decisions: CreateDecisionRequest input has no non-empty text content")
	}

	qKeys := orderedQuestionKeys(req)
	usedQKeys := make(map[string]bool, len(qKeys))
	mapping := TextprotoMapping{
		QuestionKeyToOrig:  make(map[string]string, len(qKeys)),
		ChoiceOptionToOrig: make(map[string]map[string]string),
	}
	out := CreateDecisionRequest{
		Model:         model,
		Input:         cleanInput,
		ExecutionMode: strings.TrimSpace(req.ExecutionMode),
		Temperature:   req.Temperature,
		Questions:     make(map[string]Question, len(qKeys)),
		QuestionOrder: make([]string, 0, len(qKeys)),
	}

	for _, origQKey := range qKeys {
		q := req.Questions[origQKey]
		sKey := uniqueSanitizedQuestionID(origQKey, usedQKeys)
		mapping.QuestionKeyToOrig[sKey] = origQKey

		var cleanInstr []Content
		for _, inst := range q.Instructions {
			if inst.Text == nil || strings.TrimSpace(inst.Text.Text) == "" {
				continue
			}
			cleanInstr = append(cleanInstr, Content{Text: &TextContent{Text: inst.Text.Text}})
		}
		if len(cleanInstr) == 0 {
			return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: question %q has no instructions", origQKey)
		}

		kindCount := 0
		if q.Noul != nil {
			kindCount++
		}
		if q.Choice != nil {
			kindCount++
		}
		if q.Score != nil {
			kindCount++
		}
		if kindCount != 1 {
			return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: question %q must set exactly one of noul, choice, or score", origQKey)
		}

		cpQ := Question{Instructions: cleanInstr}
		switch {
		case q.Noul != nil:
			nq := &NoulQuestion{}
			if q.Noul.Criteria != nil {
				td := strings.TrimSpace(q.Noul.Criteria.TrueDescription)
				fd := strings.TrimSpace(q.Noul.Criteria.FalseDescription)
				if td != "" || fd != "" {
					nq.Criteria = &NoulCriteria{TrueDescription: td, FalseDescription: fd}
				}
			}
			cpQ.Noul = nq
		case q.Choice != nil:
			if len(q.Choice.Criteria) < 2 {
				return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: choice question %q requires >=2 options, got %d", origQKey, len(q.Choice.Criteria))
			}
			sanCrit, optOrder, revOpts := SanitizeChoiceCriteria(q.Choice.Criteria, q.Choice.OrderedIDs)
			mapping.ChoiceOptionToOrig[sKey] = revOpts
			cpQ.Choice = &ChoiceQuestion{
				Criteria:           sanCrit,
				OrderedIDs:         optOrder,
				IncludeNoneOfAbove: q.Choice.IncludeNoneOfAbove,
			}
		case q.Score != nil:
			if len(q.Score.Criteria) < 2 {
				return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: score question %q requires >=2 criteria levels, got %d", origQKey, len(q.Score.Criteria))
			}
			levels := make([]string, len(q.Score.Criteria))
			for i, lvl := range q.Score.Criteria {
				trimmed := strings.TrimSpace(lvl)
				if trimmed == "" {
					return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: score question %q level %d is empty", origQKey, i)
				}
				levels[i] = trimmed
			}
			cpQ.Score = &ScoreQuestion{Criteria: levels}
		}
		out.Questions[sKey] = cpQ
		out.QuestionOrder = append(out.QuestionOrder, sKey)
	}
	return out, mapping, nil
}

// UnmapResponse restores original question keys and choice option IDs using TextprotoMapping.
func UnmapResponse(resp CreateDecisionResponse, m TextprotoMapping) CreateDecisionResponse {
	if len(resp.Answers) == 0 || (len(m.QuestionKeyToOrig) == 0 && len(m.ChoiceOptionToOrig) == 0) {
		return resp
	}
	out := CreateDecisionResponse{
		Answers:        make(map[string]Answer, len(resp.Answers)),
		PromptFeedback: resp.PromptFeedback,
		Usage:          resp.Usage,
	}
	for sKey, ans := range resp.Answers {
		origKey := sKey
		if mapped, ok := m.QuestionKeyToOrig[sKey]; ok && mapped != "" {
			origKey = mapped
		}
		if ans.Choice != nil {
			if revOpts := m.ChoiceOptionToOrig[sKey]; len(revOpts) > 0 {
				cpChoice := &ChoiceAnswer{
					Choice: ans.Choice.Choice,
				}
				if origOpt, ok := revOpts[cpChoice.Choice]; ok {
					cpChoice.Choice = origOpt
				}
				if len(ans.Choice.Probabilities) > 0 {
					cpChoice.Probabilities = make(map[string]float64, len(ans.Choice.Probabilities))
					for okKey, p := range ans.Choice.Probabilities {
						dst := okKey
						if origOpt, ok := revOpts[okKey]; ok {
							dst = origOpt
						}
						cpChoice.Probabilities[dst] = p
					}
				}
				if len(ans.Choice.LogLikelihoods) > 0 {
					cpChoice.LogLikelihoods = make(map[string]float64, len(ans.Choice.LogLikelihoods))
					for okKey, ll := range ans.Choice.LogLikelihoods {
						dst := okKey
						if origOpt, ok := revOpts[okKey]; ok {
							dst = origOpt
						}
						cpChoice.LogLikelihoods[dst] = ll
					}
				}
				ans.Choice = cpChoice
			}
		}
		out.Answers[origKey] = ans
	}
	return out
}

func orderedQuestionKeys(req CreateDecisionRequest) []string {
	seen := make(map[string]bool, len(req.Questions))
	out := make([]string, 0, len(req.Questions))
	for _, k := range req.QuestionOrder {
		if _, ok := req.Questions[k]; ok && !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	var rest []string
	for k := range req.Questions {
		if !seen[k] {
			rest = append(rest, k)
		}
	}
	slices.Sort(rest)
	return append(out, rest...)
}

func uniqueSanitizedQuestionID(orig string, used map[string]bool) string {
	base := SanitizeQuestionID(orig)
	cand := base
	for suffix := 2; used[cand]; suffix++ {
		tag := "_" + strconv.Itoa(suffix)
		keep := MaxQuestionIDLen - len(tag)
		if keep < 1 {
			keep = 1
		}
		prefix := base
		if len(prefix) > keep {
			prefix = prefix[:keep]
		}
		cand = prefix + tag
	}
	used[cand] = true
	return cand
}

func quoteTextprotoString(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := 0; i < len(s); {
		r, width := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && width == 1 {
			fmt.Fprintf(&b, "\\x%02x", s[i])
			i++
			continue
		}
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 || r == 0x7f {
				fmt.Fprintf(&b, "\\x%02x", r)
			} else {
				b.WriteRune(r)
			}
		}
		i += width
	}
	b.WriteByte('"')
	return b.String()
}

// ParseCreateDecisionTextproto parses a CreateDecisionResponse from protobuf text format.
func ParseCreateDecisionTextproto(raw string) (CreateDecisionResponse, error) {
	p := &tpParser{src: raw}
	var resp CreateDecisionResponse
	for {
		tok, err := p.peek()
		if err != nil {
			return CreateDecisionResponse{}, err
		}
		if tok.kind == tpEOF {
			break
		}
		name, err := p.parseFieldName()
		if err != nil {
			return CreateDecisionResponse{}, err
		}
		switch name {
		case "answers":
			k, ans, err := p.parseAnswerMapEntry()
			if err != nil {
				return CreateDecisionResponse{}, err
			}
			if resp.Answers == nil {
				resp.Answers = make(map[string]Answer)
			}
			resp.Answers[k] = ans
		case "prompt_feedback":
			pf, err := p.parsePromptFeedbackBlock()
			if err != nil {
				return CreateDecisionResponse{}, err
			}
			resp.PromptFeedback = &pf
		case "usage":
			u, err := p.parseUsageBlock()
			if err != nil {
				return CreateDecisionResponse{}, err
			}
			resp.Usage = &u
		default:
			if err := p.skipFieldValue(); err != nil {
				return CreateDecisionResponse{}, err
			}
		}
		p.skipOptionalSep()
	}
	return resp, nil
}

type tpTokKind int

const (
	tpEOF tpTokKind = iota
	tpIdent
	tpString
	tpNumber
	tpPunct // : { } < > [ ] , ;
)

type tpToken struct {
	text string
	kind tpTokKind
}

type tpParser struct {
	src    string
	pos    int
	hasBuf bool
	buf    tpToken
}

func (p *tpParser) skipWSAndComments() {
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			p.pos++
			continue
		}
		if c == '#' {
			for p.pos < len(p.src) && p.src[p.pos] != '\n' {
				p.pos++
			}
			continue
		}
		break
	}
}

func (p *tpParser) peek() (tpToken, error) {
	if p.hasBuf {
		return p.buf, nil
	}
	tok, err := p.nextRaw()
	if err != nil {
		return tpToken{}, err
	}
	p.buf = tok
	p.hasBuf = true
	return tok, nil
}

func (p *tpParser) next() (tpToken, error) {
	if p.hasBuf {
		p.hasBuf = false
		return p.buf, nil
	}
	return p.nextRaw()
}

func (p *tpParser) nextRaw() (tpToken, error) {
	p.skipWSAndComments()
	if p.pos >= len(p.src) {
		return tpToken{kind: tpEOF}, nil
	}
	c := p.src[p.pos]
	switch c {
	case ':', '{', '}', '<', '>', '[', ']', ',', ';':
		p.pos++
		return tpToken{kind: tpPunct, text: string(c)}, nil
	case '"', '\'':
		s, err := p.readString()
		if err != nil {
			return tpToken{}, err
		}
		// Protobuf text format concatenates adjacent string literals.
		for {
			p.skipWSAndComments()
			if p.pos >= len(p.src) || (p.src[p.pos] != '"' && p.src[p.pos] != '\'') {
				break
			}
			more, err := p.readString()
			if err != nil {
				return tpToken{}, err
			}
			s += more
		}
		return tpToken{kind: tpString, text: s}, nil
	}
	if c == '-' || c == '+' || (c >= '0' && c <= '9') || c == '.' {
		start := p.pos
		p.pos++
		for p.pos < len(p.src) {
			ch := p.src[p.pos]
			if (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '.' || ch == '+' || ch == '-' {
				p.pos++
			} else {
				break
			}
		}
		return tpToken{kind: tpNumber, text: p.src[start:p.pos]}, nil
	}
	if isIdentStart(c) {
		start := p.pos
		p.pos++
		for p.pos < len(p.src) && isIdentCont(p.src[p.pos]) {
			p.pos++
		}
		return tpToken{kind: tpIdent, text: p.src[start:p.pos]}, nil
	}
	return tpToken{}, fmt.Errorf("textproto: unexpected byte %q at offset %d", c, p.pos)
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isIdentCont(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

func (p *tpParser) readString() (string, error) {
	quote := p.src[p.pos]
	p.pos++
	var b strings.Builder
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		if c == quote {
			p.pos++
			return b.String(), nil
		}
		if c == '\n' || c == '\r' {
			return "", fmt.Errorf("textproto: newline inside string at offset %d", p.pos)
		}
		if c != '\\' {
			b.WriteByte(c)
			p.pos++
			continue
		}
		p.pos++
		if p.pos >= len(p.src) {
			return "", errors.New("textproto: unterminated escape sequence")
		}
		esc := p.src[p.pos]
		p.pos++
		switch esc {
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 't':
			b.WriteByte('\t')
		case 'a':
			b.WriteByte('\a')
		case 'b':
			b.WriteByte('\b')
		case 'f':
			b.WriteByte('\f')
		case 'v':
			b.WriteByte('\v')
		case '\\', '"', '\'', '?':
			b.WriteByte(esc)
		case 'x', 'X':
			val, err := p.readHexBytes(2)
			if err != nil {
				return "", err
			}
			b.WriteByte(byte(val))
		case 'u':
			val, err := p.readHexBytes(4)
			if err != nil {
				return "", err
			}
			b.WriteRune(rune(val))
		case 'U':
			val, err := p.readHexBytes(8)
			if err != nil {
				return "", err
			}
			b.WriteRune(rune(val))
		default:
			if esc >= '0' && esc <= '7' {
				val := int(esc - '0')
				for k := 0; k < 2 && p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '7'; k++ {
					val = val*8 + int(p.src[p.pos]-'0')
					p.pos++
				}
				b.WriteByte(byte(val))
			} else {
				b.WriteByte(esc)
			}
		}
	}
	return "", errors.New("textproto: unterminated string literal")
}

func (p *tpParser) readHexBytes(n int) (uint64, error) {
	if p.pos+n > len(p.src) {
		return 0, errors.New("textproto: truncated hex escape")
	}
	v, err := strconv.ParseUint(p.src[p.pos:p.pos+n], 16, 64)
	if err != nil {
		return 0, fmt.Errorf("textproto: invalid hex escape: %w", err)
	}
	p.pos += n
	return v, nil
}

func (p *tpParser) skipOptionalSep() {
	for {
		tok, err := p.peek()
		if err != nil || tok.kind != tpPunct || (tok.text != "," && tok.text != ";") {
			return
		}
		_, _ = p.next()
	}
}

func (p *tpParser) parseFieldName() (string, error) {
	tok, err := p.next()
	if err != nil {
		return "", err
	}
	if tok.kind != tpIdent {
		return "", fmt.Errorf("textproto: expected field name, got %q", tok.text)
	}
	return tok.text, nil
}

func (p *tpParser) consumeOptionalColon() error {
	tok, err := p.peek()
	if err != nil {
		return err
	}
	if tok.kind == tpPunct && tok.text == ":" {
		_, _ = p.next()
	}
	return nil
}

func (p *tpParser) expectColon() error {
	tok, err := p.next()
	if err != nil {
		return err
	}
	if tok.kind != tpPunct || tok.text != ":" {
		return fmt.Errorf("textproto: expected ':', got %q", tok.text)
	}
	return nil
}

func (p *tpParser) openBlock() (string, error) {
	if err := p.consumeOptionalColon(); err != nil {
		return "", err
	}
	tok, err := p.next()
	if err != nil {
		return "", err
	}
	switch {
	case tok.kind == tpPunct && tok.text == "{":
		return "}", nil
	case tok.kind == tpPunct && tok.text == "<":
		return ">", nil
	default:
		return "", fmt.Errorf("textproto: expected '{' or '<', got %q", tok.text)
	}
}

func (p *tpParser) isCloseBlock(closeDelim string) (bool, error) {
	tok, err := p.peek()
	if err != nil {
		return false, err
	}
	if tok.kind == tpEOF {
		return false, fmt.Errorf("textproto: unexpected EOF before %q", closeDelim)
	}
	if tok.kind == tpPunct && tok.text == closeDelim {
		_, _ = p.next()
		return true, nil
	}
	return false, nil
}

func (p *tpParser) parseStringScalar() (string, error) {
	if err := p.expectColon(); err != nil {
		return "", err
	}
	tok, err := p.next()
	if err != nil {
		return "", err
	}
	if tok.kind != tpString {
		return "", fmt.Errorf("textproto: expected string, got %q", tok.text)
	}
	return tok.text, nil
}

func (p *tpParser) parseIdentOrStringScalar() (string, error) {
	if err := p.expectColon(); err != nil {
		return "", err
	}
	tok, err := p.next()
	if err != nil {
		return "", err
	}
	if tok.kind != tpIdent && tok.kind != tpString && tok.kind != tpNumber {
		return "", fmt.Errorf("textproto: expected scalar, got %q", tok.text)
	}
	return tok.text, nil
}

func (p *tpParser) parseBoolScalar() (bool, error) {
	if err := p.expectColon(); err != nil {
		return false, err
	}
	tok, err := p.next()
	if err != nil {
		return false, err
	}
	switch strings.ToLower(tok.text) {
	case "true", "1", "t":
		return true, nil
	case "false", "0", "f":
		return false, nil
	default:
		return false, fmt.Errorf("textproto: expected bool, got %q", tok.text)
	}
}

func (p *tpParser) parseFloatScalar() (float64, error) {
	if err := p.expectColon(); err != nil {
		return 0, err
	}
	tok, err := p.next()
	if err != nil {
		return 0, err
	}
	if tok.kind != tpNumber && tok.kind != tpIdent {
		return 0, fmt.Errorf("textproto: expected float, got %q", tok.text)
	}
	v, err := strconv.ParseFloat(strings.TrimSuffix(tok.text, "f"), 64)
	if err != nil {
		return 0, fmt.Errorf("textproto: invalid float %q: %w", tok.text, err)
	}
	return v, nil
}

func (p *tpParser) parseIntScalar() (int64, error) {
	if err := p.expectColon(); err != nil {
		return 0, err
	}
	tok, err := p.next()
	if err != nil {
		return 0, err
	}
	if tok.kind != tpNumber {
		return 0, fmt.Errorf("textproto: expected int, got %q", tok.text)
	}
	v, err := strconv.ParseInt(tok.text, 0, 64)
	if err != nil {
		return 0, fmt.Errorf("textproto: invalid int %q: %w", tok.text, err)
	}
	return v, nil
}

func (p *tpParser) skipFieldValue() error {
	if err := p.consumeOptionalColon(); err != nil {
		return err
	}
	return p.skipAnyValue()
}

func (p *tpParser) skipAnyValue() error {
	tok, err := p.next()
	if err != nil {
		return err
	}
	switch tok.kind {
	case tpString, tpNumber, tpIdent:
		return nil
	case tpPunct:
		switch tok.text {
		case "{", "<":
			closeDelim := "}"
			if tok.text == "<" {
				closeDelim = ">"
			}
			for {
				done, err := p.isCloseBlock(closeDelim)
				if err != nil {
					return err
				}
				if done {
					return nil
				}
				if _, err := p.parseFieldName(); err != nil {
					return err
				}
				if err := p.skipFieldValue(); err != nil {
					return err
				}
				p.skipOptionalSep()
			}
		case "[":
			for {
				nxt, err := p.peek()
				if err != nil {
					return err
				}
				if nxt.kind == tpPunct && nxt.text == "]" {
					_, _ = p.next()
					return nil
				}
				if err := p.skipAnyValue(); err != nil {
					return err
				}
				p.skipOptionalSep()
			}
		}
	}
	return fmt.Errorf("textproto: unexpected token %q while skipping field", tok.text)
}

func (p *tpParser) parseAnswerMapEntry() (string, Answer, error) {
	closeDelim, err := p.openBlock()
	if err != nil {
		return "", Answer{}, err
	}
	var key string
	var val Answer
	for {
		done, err := p.isCloseBlock(closeDelim)
		if err != nil {
			return "", Answer{}, err
		}
		if done {
			break
		}
		field, err := p.parseFieldName()
		if err != nil {
			return "", Answer{}, err
		}
		switch field {
		case "key":
			key, err = p.parseStringScalar()
		case "value":
			val, err = p.parseAnswerBlock()
		default:
			err = p.skipFieldValue()
		}
		if err != nil {
			return "", Answer{}, err
		}
		p.skipOptionalSep()
	}
	return key, val, nil
}

func (p *tpParser) parseAnswerBlock() (Answer, error) {
	closeDelim, err := p.openBlock()
	if err != nil {
		return Answer{}, err
	}
	var ans Answer
	hasApplicability := false
	for {
		done, err := p.isCloseBlock(closeDelim)
		if err != nil {
			return Answer{}, err
		}
		if done {
			break
		}
		field, err := p.parseFieldName()
		if err != nil {
			return Answer{}, err
		}
		switch field {
		case "confidence":
			ans.Confidence, err = p.parseFloatScalar()
		case "applicability":
			hasApplicability = true
			ans.Applicability, err = p.parseFloatScalar()
		case "abstention_log_likelihood":
			ans.AbstentionLogLikelihood, err = p.parseFloatScalar()
		case "noul":
			var na NoulAnswer
			na, err = p.parseNoulAnswerBlock()
			if err == nil {
				ans.Noul = &na
			}
		case "choice":
			var ca ChoiceAnswer
			ca, err = p.parseChoiceAnswerBlock()
			if err == nil {
				ans.Choice = &ca
			}
		case "score":
			var sa ScoreAnswer
			sa, err = p.parseScoreAnswerBlock()
			if err == nil {
				ans.Score = &sa
			}
		default:
			err = p.skipFieldValue()
		}
		if err != nil {
			return Answer{}, err
		}
		p.skipOptionalSep()
	}
	if !hasApplicability && ans.AbstentionLogLikelihood == 0 {
		ans.Applicability = 1.0
	}
	return ans, nil
}

func (p *tpParser) parseNoulAnswerBlock() (NoulAnswer, error) {
	closeDelim, err := p.openBlock()
	if err != nil {
		return NoulAnswer{}, err
	}
	var out NoulAnswer
	hasValue, hasNoul, hasTrueP, hasFalseP := false, false, false, false
	for {
		done, err := p.isCloseBlock(closeDelim)
		if err != nil {
			return NoulAnswer{}, err
		}
		if done {
			break
		}
		field, err := p.parseFieldName()
		if err != nil {
			return NoulAnswer{}, err
		}
		switch field {
		case "value":
			hasValue = true
			out.Value, err = p.parseBoolScalar()
		case "noul":
			hasNoul = true
			out.Noul, err = p.parseFloatScalar()
		case "true_probability":
			hasTrueP = true
			out.TrueProbability, err = p.parseFloatScalar()
		case "false_probability":
			hasFalseP = true
			out.FalseProbability, err = p.parseFloatScalar()
		case "true_log_likelihood":
			out.TrueLogLikelihood, err = p.parseFloatScalar()
		case "false_log_likelihood":
			out.FalseLogLikelihood, err = p.parseFloatScalar()
		default:
			err = p.skipFieldValue()
		}
		if err != nil {
			return NoulAnswer{}, err
		}
		p.skipOptionalSep()
	}
	if !hasNoul && hasTrueP {
		out.Noul = out.TrueProbability
		hasNoul = true
	}
	if !hasTrueP && hasNoul {
		out.TrueProbability = out.Noul
	}
	if !hasFalseP && hasNoul {
		out.FalseProbability = math.Max(0, 1.0-out.Noul)
	}
	if !hasValue && hasNoul {
		out.Value = out.Noul >= 0.5
	}
	return out, nil
}

func (p *tpParser) parseChoiceAnswerBlock() (ChoiceAnswer, error) {
	closeDelim, err := p.openBlock()
	if err != nil {
		return ChoiceAnswer{}, err
	}
	var out ChoiceAnswer
	for {
		done, err := p.isCloseBlock(closeDelim)
		if err != nil {
			return ChoiceAnswer{}, err
		}
		if done {
			break
		}
		field, err := p.parseFieldName()
		if err != nil {
			return ChoiceAnswer{}, err
		}
		switch field {
		case "choice":
			out.Choice, err = p.parseStringScalar()
		case "probabilities":
			var k string
			var v float64
			k, v, err = p.parseStrFloatEntry()
			if err == nil {
				if out.Probabilities == nil {
					out.Probabilities = make(map[string]float64)
				}
				out.Probabilities[k] = v
			}
		case "log_likelihoods":
			var k string
			var v float64
			k, v, err = p.parseStrFloatEntry()
			if err == nil {
				if out.LogLikelihoods == nil {
					out.LogLikelihoods = make(map[string]float64)
				}
				out.LogLikelihoods[k] = v
			}
		default:
			err = p.skipFieldValue()
		}
		if err != nil {
			return ChoiceAnswer{}, err
		}
		p.skipOptionalSep()
	}
	return out, nil
}

func (p *tpParser) parseScoreAnswerBlock() (ScoreAnswer, error) {
	closeDelim, err := p.openBlock()
	if err != nil {
		return ScoreAnswer{}, err
	}
	var out ScoreAnswer
	hasLevel := false
	for {
		done, err := p.isCloseBlock(closeDelim)
		if err != nil {
			return ScoreAnswer{}, err
		}
		if done {
			break
		}
		field, err := p.parseFieldName()
		if err != nil {
			return ScoreAnswer{}, err
		}
		switch field {
		case "score":
			out.Score, err = p.parseFloatScalar()
		case "most_likely_level":
			hasLevel = true
			var lvl int64
			lvl, err = p.parseIntScalar()
			out.MostLikelyLevel = int(lvl)
		case "variance":
			out.Variance, err = p.parseFloatScalar()
		case "probabilities":
			var k int
			var v float64
			k, v, err = p.parseIntFloatEntry()
			if err == nil {
				if out.Probabilities == nil {
					out.Probabilities = make(map[int]float64)
				}
				out.Probabilities[k] = v
			}
		case "log_likelihoods":
			var k int
			var v float64
			k, v, err = p.parseIntFloatEntry()
			if err == nil {
				if out.LogLikelihoods == nil {
					out.LogLikelihoods = make(map[int]float64)
				}
				out.LogLikelihoods[k] = v
			}
		case "legend":
			var k int
			var v string
			k, v, err = p.parseIntStringEntry()
			if err == nil {
				if out.Legend == nil {
					out.Legend = make(map[int]string)
				}
				out.Legend[k] = v
			}
		default:
			err = p.skipFieldValue()
		}
		if err != nil {
			return ScoreAnswer{}, err
		}
		p.skipOptionalSep()
	}
	if !hasLevel && len(out.Probabilities) > 0 {
		bestLvl := 0
		bestProb := -1.0
		for lvl, prob := range out.Probabilities {
			if prob > bestProb || (prob == bestProb && lvl < bestLvl) {
				bestProb = prob
				bestLvl = lvl
			}
		}
		out.MostLikelyLevel = bestLvl
	}
	return out, nil
}

func (p *tpParser) parsePromptFeedbackBlock() (PromptFeedback, error) {
	closeDelim, err := p.openBlock()
	if err != nil {
		return PromptFeedback{}, err
	}
	var out PromptFeedback
	for {
		done, err := p.isCloseBlock(closeDelim)
		if err != nil {
			return PromptFeedback{}, err
		}
		if done {
			break
		}
		field, err := p.parseFieldName()
		if err != nil {
			return PromptFeedback{}, err
		}
		switch field {
		case "block_reason":
			out.BlockReason, err = p.parseIdentOrStringScalar()
		case "block_reason_message":
			out.BlockReasonMessage, err = p.parseStringScalar()
		default:
			err = p.skipFieldValue()
		}
		if err != nil {
			return PromptFeedback{}, err
		}
		p.skipOptionalSep()
	}
	return out, nil
}

func (p *tpParser) parseUsageBlock() (Usage, error) {
	closeDelim, err := p.openBlock()
	if err != nil {
		return Usage{}, err
	}
	var out Usage
	for {
		done, err := p.isCloseBlock(closeDelim)
		if err != nil {
			return Usage{}, err
		}
		if done {
			break
		}
		field, err := p.parseFieldName()
		if err != nil {
			return Usage{}, err
		}
		switch field {
		case "total_input_tokens":
			out.TotalInputTokens, err = p.parseIntScalar()
		case "total_output_tokens":
			out.TotalOutputTokens, err = p.parseIntScalar()
		case "total_tokens":
			out.TotalTokens, err = p.parseIntScalar()
		case "input_tokens_by_modality":
			var k string
			var v int64
			k, v, err = p.parseStrIntEntry()
			if err == nil {
				if out.InputTokensByModality == nil {
					out.InputTokensByModality = make(map[string]int64)
				}
				out.InputTokensByModality[k] = v
			}
		default:
			err = p.skipFieldValue()
		}
		if err != nil {
			return Usage{}, err
		}
		p.skipOptionalSep()
	}
	return out, nil
}

func (p *tpParser) parseStrFloatEntry() (string, float64, error) {
	closeDelim, err := p.openBlock()
	if err != nil {
		return "", 0, err
	}
	var k string
	var v float64
	for {
		done, err := p.isCloseBlock(closeDelim)
		if err != nil {
			return "", 0, err
		}
		if done {
			break
		}
		field, err := p.parseFieldName()
		if err != nil {
			return "", 0, err
		}
		switch field {
		case "key":
			k, err = p.parseStringScalar()
		case "value":
			v, err = p.parseFloatScalar()
		default:
			err = p.skipFieldValue()
		}
		if err != nil {
			return "", 0, err
		}
		p.skipOptionalSep()
	}
	return k, v, nil
}

func (p *tpParser) parseStrIntEntry() (string, int64, error) {
	closeDelim, err := p.openBlock()
	if err != nil {
		return "", 0, err
	}
	var k string
	var v int64
	for {
		done, err := p.isCloseBlock(closeDelim)
		if err != nil {
			return "", 0, err
		}
		if done {
			break
		}
		field, err := p.parseFieldName()
		if err != nil {
			return "", 0, err
		}
		switch field {
		case "key":
			k, err = p.parseIdentOrStringScalar()
		case "value":
			v, err = p.parseIntScalar()
		default:
			err = p.skipFieldValue()
		}
		if err != nil {
			return "", 0, err
		}
		p.skipOptionalSep()
	}
	return k, v, nil
}

func (p *tpParser) parseIntFloatEntry() (int, float64, error) {
	closeDelim, err := p.openBlock()
	if err != nil {
		return 0, 0, err
	}
	var k int
	var v float64
	for {
		done, err := p.isCloseBlock(closeDelim)
		if err != nil {
			return 0, 0, err
		}
		if done {
			break
		}
		field, err := p.parseFieldName()
		if err != nil {
			return 0, 0, err
		}
		switch field {
		case "key":
			var raw int64
			raw, err = p.parseIntScalar()
			k = int(raw)
		case "value":
			v, err = p.parseFloatScalar()
		default:
			err = p.skipFieldValue()
		}
		if err != nil {
			return 0, 0, err
		}
		p.skipOptionalSep()
	}
	return k, v, nil
}

func (p *tpParser) parseIntStringEntry() (int, string, error) {
	closeDelim, err := p.openBlock()
	if err != nil {
		return 0, "", err
	}
	var k int
	var v string
	for {
		done, err := p.isCloseBlock(closeDelim)
		if err != nil {
			return 0, "", err
		}
		if done {
			break
		}
		field, err := p.parseFieldName()
		if err != nil {
			return 0, "", err
		}
		switch field {
		case "key":
			var raw int64
			raw, err = p.parseIntScalar()
			k = int(raw)
		case "value":
			v, err = p.parseStringScalar()
		default:
			err = p.skipFieldValue()
		}
		if err != nil {
			return 0, "", err
		}
		p.skipOptionalSep()
	}
	return k, v, nil
}

func isPrintableASCIIWord(s string) bool {
	if s == "" || len(s) > MaxOptionIDLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] > unicode.MaxASCII || s[i] < 0x20 || s[i] == 0x7f {
			return false
		}
	}
	return true
}
