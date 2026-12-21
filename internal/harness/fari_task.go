package harness

import (
	"errors"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
)

// RemoteOnly reports that a legacy remote launch has no local membership.
func RemoteOnly(tags []string) bool {
	for _, tag := range tags {
		if strings.EqualFold(strings.TrimSpace(tag), "nectere-remote-only") {
			return true
		}
	}
	return false
}

// A scoped remote launch must never fall back to a local member header,
// ambient bearer or ordinary conversation-based token resolver.
func FariTaskScope(tags []string) string {
	for _, tag := range tags {
		if scope, ok := strings.CutPrefix(tag, "fari-task:"); ok {
			if scope == "" || RemoteOnly(tags) {
				return "invalid"
			}
			return scope
		}
	}
	return ""
}

func (cfg Config) FariTaskToken(scope string) (string, error) {
	if cfg.FariTaskTokenResolver != nil {
		token := cfg.FariTaskTokenResolver(scope)
		if execauth.IsExecToken(token) && !strings.ContainsAny(token, "\r\n\x00") {
			return token, nil
		}
	}
	return "", errors.New("remote Fari task credential unavailable")
}
