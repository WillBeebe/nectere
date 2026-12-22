package main

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"

	"github.com/WillBeebe/memoria/scene"
)

func normalized(text string) string {
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
	return strings.Join(words, " ")
}

// Only closed, unambiguous past-view questions can skip inference.
// A lookup never overwrites the view it is asking about.
func recall(memory *scene.Session, text string) string {
	v, _ := memory.Recall(0)
	switch normalized(text) {
	case "what color was it", "what colour was it", "what color was it before", "what colour was it before", "what was the previous color", "what was the previous colour":
		if v.Color != "" {
			return "It looked " + v.Color + "."
		}
	case "what did i show you last time", "what did i show you before", "what did you see last turn", "what was the previous object":
		if v.Object != "" {
			return "My previous guess was " + strings.TrimSpace(v.Color+" "+v.Object) + "."
		}
	default:
		return ""
	}
	return "I don't have that detail from the previous view."
}

var pastOffset = regexp.MustCompile(`\b([0-9]+|[a-z]+) turns? ago\b`)

// Select at most one advisory estimate before inference. Never replay
// prior answers, questions or images. Standalone questions start fresh.
func reference(memory *scene.Session, text string) scene.Estimate {
	t := " " + normalized(text) + " "
	has := func(terms ...string) bool {
		for _, term := range terms {
			if strings.Contains(t, " "+term+" ") {
				return true
			}
		}
		return false
	}
	offset := 0
	if match := pastOffset.FindStringSubmatch(t); match != nil {
		offset = -1
		for i, n := range []string{"one", "two", "three", "four", "five", "six", "seven", "eight"} {
			if match[1] == n || match[1] == string(rune('1'+i)) {
				offset = i
				break
			}
		}
		if offset < 0 {
			return scene.Estimate{}
		}
	}
	temporal := has("before", "previous", "previously", "earlier", "last", "changed", "change", "different", "same", "compare", "compared", "ago", "again", "instead", "still", "was", "were", "did i show", "remember", "what about now")
	if !temporal {
		return scene.Estimate{}
	}
	var v scene.Estimate
	var ok bool
	if offset == 0 && !has("last", "previous", "ago", "changed", "compare", "different", "now") {
		for _, kind := range scene.Vocabulary()["object"][1:] {
			if has(kind) {
				v, ok = memory.Find(kind)
				if !ok {
					return scene.Estimate{}
				}
				break
			}
		}
	}
	if !ok {
		v, _ = memory.Recall(offset)
	}
	if has("color", "colour") && !has("what else", "where", "holding", "position", "doing", "what was it") {
		return scene.Estimate{Color: v.Color}
	}
	return v
}

// Classify the current view without hinting at any earlier values. A
// small recognizer can otherwise repeat an old label in the new focus.
func visualQuestion(text string, prior scene.Estimate) string {
	if prior == (scene.Estimate{}) {
		return text
	}
	return "Describe only the current view for this question. The caller handles earlier views separately. " + text
}

func compareViews(prior, current scene.Estimate, answer string) string {
	if prior == (scene.Estimate{}) {
		return answer
	}
	if prior == (scene.Estimate{Color: prior.Color}) {
		if current.Color != "" {
			return fmt.Sprintf("It looks %s now. It looked %s before.", current.Color, prior.Color)
		}
		return answer + " The earlier color looked " + prior.Color + "."
	}
	parts := []string{}
	for _, pair := range [][2]string{{prior.Color, current.Color}, {prior.Object, current.Object}, {prior.Position, current.Position}, {prior.Action, current.Action}} {
		if pair[0] != "" && pair[1] != "" && pair[0] != pair[1] {
			parts = append(parts, pair[0]+" to "+pair[1])
		}
	}
	if len(parts) > 0 {
		return answer + " I noticed a change from " + strings.Join(parts, " and from ") + "."
	}
	if prior.Object != "" && current.Object != prior.Object {
		return answer + " Previously I saw what looked like a " + strings.TrimSpace(prior.Color+" "+prior.Object) + "."
	}
	return answer
}

func responseFormat() obj {
	fields := obj{}
	for key, values := range scene.Vocabulary() {
		fields[key] = obj{"type": "string", "enum": values}
	}
	return obj{"type": "object", "properties": obj{
		"answer": obj{"type": "string"},
		"focus":  obj{"type": "object", "properties": fields, "required": []string{"object", "color", "position", "action"}, "additionalProperties": false},
	}, "required": []string{"answer", "focus"}, "additionalProperties": false}
}
