package execagents

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/exthelper"
)

// In-tree and extension engines share one wire format and CLI runner.
const (
	ProtocolVersion       = exthelper.ProtocolVersion
	maxAssessmentOutBytes = 4000
)

type (
	TurnRequest     = exthelper.TurnRequest
	TurnResponse    = exthelper.TurnResponse
	Engine          = exthelper.Engine
	IncomingMessage = exthelper.IncomingMessage
	OutgoingMessage = exthelper.OutgoingMessage
	Runner          = exthelper.Runner
)

func NewRunner(engine Engine) *Runner { return exthelper.NewRunner(engine) }

func ServeStdio(ctx context.Context, engine Engine, in io.Reader, out io.Writer) error {
	return exthelper.ServeStdio(ctx, engine, in, out)
}

func RunCLI(binaryName string, engine Engine, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	return exthelper.RunCLI(binaryName, engine, args, stdin, stdout, stderr)
}

func decodePayloadOrPrompt(req TurnRequest, dst any) error { return req.DecodePayload(dst) }

func parseTurnAndNow[T any](req TurnRequest, errPrefix string, nowFn func() time.Time, getNowUTC func(*T) string) (T, time.Time, TurnResponse, error) {
	var in T
	if err := decodePayloadOrPrompt(req, &in); err != nil {
		return in, time.Time{}, TurnResponse{Action: "error", Summary: fmt.Sprintf("invalid %s payload", errPrefix)}, fmt.Errorf("%s: parse payload: %w", errPrefix, err)
	}
	var now time.Time
	if nowFn != nil {
		now = nowFn().UTC()
	}
	if getNowUTC != nil {
		if ts := strings.TrimSpace(getNowUTC(&in)); ts != "" {
			parsed, err := time.Parse(time.RFC3339, ts)
			if err != nil {
				return in, time.Time{}, TurnResponse{Action: "error", Summary: "invalid now_utc"}, fmt.Errorf("%s: invalid now_utc: %w", errPrefix, err)
			}
			now = parsed.UTC()
		}
	}
	return in, now, TurnResponse{}, nil
}

func failClosed(agent, msg string) (TurnResponse, error) {
	return TurnResponse{Action: "fail_closed", Summary: msg}, fmt.Errorf("%s: %s (fail closed)", agent, msg)
}

func parseRFC3339UTC(ts string) (time.Time, bool) {
	if parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(ts)); err == nil {
		return parsed.UTC(), true
	}
	return time.Time{}, false
}

func derefOr(p *bool, def bool) bool {
	if p != nil {
		return *p
	}
	return def
}

func posOr[T ~int | ~int64 | ~float64](v, def T) T {
	if v <= 0 {
		return def
	}
	return v
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func mapSlice[A, B any](in []A, fn func(A) B) []B {
	if len(in) == 0 {
		return nil
	}
	out := make([]B, len(in))
	for i, v := range in {
		out[i] = fn(v)
	}
	return out
}

func truncateString(s string, maxLen int) string {
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	if maxLen <= 3 {
		return s[:maxLen]
	}
	return s[:maxLen-3] + "..."
}

func shortHex(s string) string {
	if s = strings.TrimSpace(s); len(s) <= 12 {
		return s
	}
	return s[:12]
}
