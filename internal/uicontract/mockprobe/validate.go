package mockprobe

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxActionsPayloadBytes = 65536
	maxActionCount         = 64
	maxAtMs                = 60000
)

type action struct {
	AtMs   int64  `json:"at_ms"`
	Verb   string `json:"verb"`
	Target string `json:"target"`
}

func validateBrowser(browser string) (string, error) {
	if strings.TrimSpace(browser) == "" {
		return "", errors.New("browser path is empty")
	}
	resolved, err := exec.LookPath(browser)
	if err != nil {
		return "", fmt.Errorf("resolve browser: %w", err)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return "", fmt.Errorf("stat browser: %w", err)
	}
	if info.IsDir() {
		return "", errors.New("browser path is a directory")
	}
	if info.Mode()&0111 == 0 {
		return "", errors.New("browser is not executable")
	}
	return resolved, nil
}

func validateMockPath(mockPath string) ([]byte, error) {
	if strings.TrimSpace(mockPath) == "" {
		return nil, errors.New("mockPath is empty")
	}
	info, err := os.Stat(mockPath)
	if err != nil {
		return nil, fmt.Errorf("stat mockPath: %w", err)
	}
	if info.IsDir() {
		return nil, errors.New("mockPath is a directory")
	}
	data, err := os.ReadFile(mockPath)
	if err != nil {
		return nil, fmt.Errorf("read mockPath: %w", err)
	}
	return data, nil
}

func parseAndValidateActions(raw []byte) ([]action, error) {
	if len(raw) == 0 {
		return nil, errors.New("actionsJSON is empty")
	}
	if len(raw) > maxActionsPayloadBytes {
		return nil, fmt.Errorf("actionsJSON exceeds %d bytes", maxActionsPayloadBytes)
	}
	if !utf8.Valid(raw) {
		return nil, errors.New("actionsJSON is not valid UTF-8")
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("decode actionsJSON start: %w", err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '[' {
		return nil, errors.New("actionsJSON must be a JSON array")
	}

	var actions []action
	var prevAtMs int64 = -1

	for dec.More() {
		if len(actions) >= maxActionCount {
			return nil, fmt.Errorf("actionsJSON exceeds %d actions", maxActionCount)
		}
		a, err := decodeActionObject(dec)
		if err != nil {
			return nil, fmt.Errorf("action[%d]: %w", len(actions), err)
		}
		if a.AtMs < prevAtMs {
			return nil, fmt.Errorf("action[%d]: at_ms %d is less than previous %d", len(actions), a.AtMs, prevAtMs)
		}
		prevAtMs = a.AtMs
		actions = append(actions, a)
	}

	tok, err = dec.Token()
	if err != nil {
		return nil, fmt.Errorf("decode actionsJSON end: %w", err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != ']' {
		return nil, errors.New("expected closing ']' for actionsJSON")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("trailing tokens after actionsJSON array")
	}
	if len(actions) == 0 {
		return nil, errors.New("actionsJSON must contain at least 1 action")
	}
	return actions, nil
}

func decodeActionObject(dec *json.Decoder) (action, error) {
	tok, err := dec.Token()
	if err != nil {
		return action{}, err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return action{}, errors.New("element must be a JSON object")
	}

	var a action
	seen := make(map[string]bool, 3)

	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return action{}, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return action{}, errors.New("object key must be a string")
		}
		if seen[key] {
			return action{}, fmt.Errorf("duplicate key %q", key)
		}
		seen[key] = true

		valTok, err := dec.Token()
		if err != nil {
			return action{}, err
		}
		if valTok == nil {
			return action{}, fmt.Errorf("key %q must not be null", key)
		}

		switch key {
		case "at_ms":
			num, ok := valTok.(json.Number)
			if !ok {
				return action{}, errors.New("at_ms must be a JSON integer")
			}
			s := num.String()
			if strings.ContainsAny(s, ".eE+") {
				return action{}, fmt.Errorf("at_ms %q must be a plain integer", s)
			}
			v, err := strconv.ParseInt(s, 10, 64)
			if err != nil {
				return action{}, fmt.Errorf("invalid at_ms %q: %w", s, err)
			}
			if v < 0 || v > maxAtMs {
				return action{}, fmt.Errorf("at_ms %d out of range [0, %d]", v, maxAtMs)
			}
			a.AtMs = v
		case "verb":
			s, ok := valTok.(string)
			if !ok {
				return action{}, errors.New("verb must be a string")
			}
			a.Verb = s
		case "target":
			s, ok := valTok.(string)
			if !ok {
				return action{}, errors.New("target must be a string")
			}
			a.Target = s
		default:
			return action{}, fmt.Errorf("unknown key %q", key)
		}
	}

	endTok, err := dec.Token()
	if err != nil {
		return action{}, err
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return action{}, errors.New("expected closing '}'")
	}

	if len(seen) != 3 {
		return action{}, errors.New("action must have exact keys at_ms, verb, target")
	}

	if err := validateVerbTarget(a.Verb, a.Target); err != nil {
		return action{}, err
	}
	return a, nil
}

func validateVerbTarget(verb, target string) error {
	switch verb {
	case "reset", "observe":
		if target != "none" {
			return fmt.Errorf("verb %q requires target \"none\", got %q", verb, target)
		}
	case "pointer_enter", "pointer_leave", "keyboard_focus", "keyboard_blur":
		if target != "A" && target != "B" {
			return fmt.Errorf("verb %q requires target \"A\" or \"B\", got %q", verb, target)
		}
	default:
		return fmt.Errorf("unknown verb %q", verb)
	}
	return nil
}
