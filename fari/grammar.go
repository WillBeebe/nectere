package fari

import "errors"

// Validate both outgoing and incoming speech against the same local prefix.
func (s *Stream) check(t turn) error {
	n := len(t.Tokens)
	if t.Tokens == nil || n > s.limits.maxTokens || !hexOfSize(t.Salt, 16) {
		return errors.New("fari: invalid token list or salt")
	}
	ref, found := s.frames[t.ReplyTo]
	if t.ReplyTo != "" && !found {
		return errors.New("fari: unknown reference")
	}
	switch t.Kind {
	case "part", "end", "cancel":
		if t.Kind == "part" && n == 0 || t.Kind == "cancel" && n != 0 {
			return errors.New("fari: part requires tokens and cancel requires none")
		}
		if p, open := s.pending[t.From]; open {
			if t.ReplyTo != p.last || len(p.tokens)+n > s.limits.maxStreamTokens {
				return errors.New("fari: wrong continuation or too many tokens")
			}
			return nil
		}
		if t.Kind != "part" {
			return errors.New("fari: no open utterance")
		}
	case "say", "teach":
		if n == 0 {
			return errors.New("fari: empty utterance")
		}
	case "echo", "refer":
		if !found {
			return errors.New("fari: missing reference")
		}
	case "which":
		if !found || ref.Kind == "which" || ref.Sender == s.authors[t.From] {
			return errors.New("fari: which must cite a peer utterance")
		}
	case "clarify":
		if n == 0 || ref.Kind != "which" || ref.Sender == s.authors[t.From] || s.answered[t.ReplyTo] {
			return errors.New("fari: clarify must answer an open peer question with tokens")
		}
	default:
		return errors.New("fari: unknown frame kind")
	}
	if ref.Kind == "part" || ref.Kind == "cancel" {
		return errors.New("fari: cannot cite unfinished or cancelled speech")
	}
	return nil
}
