package mcp

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// ContextURIResolution holds the resolved content and metadata returned by
// Executor.ContextResolver for nectere://, sidecar://, and loopback HTTP URIs.
type ContextURIResolution struct {
	URI       string         `json:"uri,omitempty"`
	Kind      string         `json:"kind,omitempty"`
	Title     string         `json:"title,omitempty"`
	MediaType string         `json:"media_type,omitempty"`
	Content   string         `json:"content"`
	Meta      map[string]any `json:"meta,omitempty"`
}

// ContextResolverFunc resolves read-only context URIs without importing internal/server.
type ContextResolverFunc func(ctx context.Context, rawURI string) (ContextURIResolution, error)

// ParsedContextURI represents a strictly validated nectere://context/... or
// nectere://draft/... URI.
type ParsedContextURI struct {
	Raw       string `json:"raw"`
	Canonical string `json:"canonical"`
	Scheme    string `json:"scheme"`
	Kind      string `json:"kind"` // "context" | "draft"
	SwarmID   string `json:"swarm_id,omitempty"`
	Tier      string `json:"tier,omitempty"`
	DraftID   string `json:"draft_id,omitempty"`
	Seq       uint64 `json:"seq,omitempty"`
	HasSeq    bool   `json:"has_seq,omitempty"`
}

var validContextPackageTiers = map[string]struct{}{
	"glance":  {},
	"brief":   {},
	"handoff": {},
	"deep":    {},
}

func isValidContextSegment(seg string, allowAt bool) bool {
	if seg == "" || seg == "." || seg == ".." || len(seg) > 256 {
		return false
	}
	for i := 0; i < len(seg); i++ {
		c := seg[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '-' || c == ':' || (allowAt && c == '@') {
			continue
		}
		return false
	}
	return true
}

func parseStrictUnsignedSeq(raw string) (uint64, error) {
	if raw == "" {
		return 0, errors.New("missing sequence number")
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, fmt.Errorf("invalid sequence %q", raw)
		}
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid sequence %q: %w", raw, err)
	}
	return n, nil
}

func parseContextURLStrict(rawURI string) (*url.URL, string, error) {
	trimmed := strings.TrimSpace(rawURI)
	if trimmed == "" {
		return nil, "", errors.New("URI is required")
	}
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] <= 0x20 || trimmed[i] == 0x7f || trimmed[i] == '\\' {
			return nil, "", fmt.Errorf("invalid character in URI %q", rawURI)
		}
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, "", fmt.Errorf("invalid URI %q: %w", rawURI, err)
	}
	if u.User != nil {
		return nil, "", fmt.Errorf("URI %q must not include userinfo", rawURI)
	}
	lowerEscPath := strings.ToLower(u.EscapedPath())
	if strings.Contains(lowerEscPath, "%2f") || strings.Contains(lowerEscPath, "%5c") {
		return nil, "", fmt.Errorf("escaped path separator is forbidden in URI %q", rawURI)
	}
	return u, trimmed, nil
}

// ParseContextURI strictly validates and parses nectere://context/<swarm_id>/<tier>[@<seq>]
// and nectere://draft/<id> URIs.
func ParseContextURI(rawURI string) (ParsedContextURI, error) {
	u, trimmed, err := parseContextURLStrict(rawURI)
	if err != nil {
		return ParsedContextURI{}, err
	}
	if !strings.EqualFold(u.Scheme, "nectere") {
		return ParsedContextURI{}, fmt.Errorf("unsupported URI scheme %q (expected nectere://)", u.Scheme)
	}
	if u.Port() != "" {
		return ParsedContextURI{}, fmt.Errorf("unexpected port in nectere URI %q", rawURI)
	}
	kind := strings.ToLower(strings.TrimSpace(u.Host))
	if kind == "" {
		return ParsedContextURI{}, fmt.Errorf("missing kind host in URI %q", rawURI)
	}
	if !strings.HasPrefix(u.Path, "/") {
		return ParsedContextURI{}, fmt.Errorf("missing path in nectere URI %q", rawURI)
	}
	relPath := strings.TrimPrefix(u.Path, "/")
	if relPath == "" || strings.HasSuffix(relPath, "/") {
		return ParsedContextURI{}, fmt.Errorf("invalid path in nectere://%s URI %q", kind, rawURI)
	}

	switch kind {
	case "context":
		segs := strings.Split(relPath, "/")
		if len(segs) != 2 {
			return ParsedContextURI{}, fmt.Errorf("expected nectere://context/<swarm_id>/<tier>[@<seq>] in %q", rawURI)
		}
		swarmID, tierSeg := segs[0], segs[1]
		if !isValidContextSegment(swarmID, false) {
			return ParsedContextURI{}, fmt.Errorf("invalid swarm_id %q in context URI", swarmID)
		}
		if !isValidContextSegment(tierSeg, true) {
			return ParsedContextURI{}, fmt.Errorf("invalid tier segment %q in context URI", tierSeg)
		}
		tierPart, seqPart, hasAt := strings.Cut(tierSeg, "@")
		tier := strings.ToLower(tierPart)
		if _, ok := validContextPackageTiers[tier]; !ok {
			return ParsedContextURI{}, fmt.Errorf("unknown context package tier %q (want glance, brief, handoff, or deep)", tierPart)
		}

		var seq uint64
		hasSeq := false
		if hasAt {
			n, sErr := parseStrictUnsignedSeq(seqPart)
			if sErr != nil {
				return ParsedContextURI{}, sErr
			}
			seq = n
			hasSeq = true
		}

		qVals, qErr := url.ParseQuery(u.RawQuery)
		if qErr != nil {
			return ParsedContextURI{}, fmt.Errorf("invalid query in URI %q: %w", rawURI, qErr)
		}
		for k, vals := range qVals {
			if k != "seq" {
				return ParsedContextURI{}, fmt.Errorf("unsupported query parameter %q in context URI", k)
			}
			if len(vals) != 1 {
				return ParsedContextURI{}, errors.New("multiple seq query parameters are not allowed")
			}
			n, sErr := parseStrictUnsignedSeq(vals[0])
			if sErr != nil {
				return ParsedContextURI{}, sErr
			}
			if hasSeq && n != seq {
				return ParsedContextURI{}, fmt.Errorf("conflicting sequence numbers %d and %d", seq, n)
			}
			seq = n
			hasSeq = true
		}

		canonical := fmt.Sprintf("nectere://context/%s/%s", swarmID, tier)
		if hasSeq {
			canonical = fmt.Sprintf("%s@%d", canonical, seq)
		}
		return ParsedContextURI{
			Raw:       trimmed,
			Canonical: canonical,
			Scheme:    "nectere",
			Kind:      "context",
			SwarmID:   swarmID,
			Tier:      tier,
			Seq:       seq,
			HasSeq:    hasSeq,
		}, nil

	case "draft":
		if strings.Contains(relPath, "/") {
			return ParsedContextURI{}, fmt.Errorf("expected nectere://draft/<id> in %q", rawURI)
		}
		if u.RawQuery != "" {
			return ParsedContextURI{}, fmt.Errorf("query parameters are not supported on draft URI %q", rawURI)
		}
		if !isValidContextSegment(relPath, false) {
			return ParsedContextURI{}, fmt.Errorf("invalid draft id %q in draft URI", relPath)
		}
		return ParsedContextURI{
			Raw:       trimmed,
			Canonical: "nectere://draft/" + relPath,
			Scheme:    "nectere",
			Kind:      "draft",
			DraftID:   relPath,
		}, nil

	default:
		return ParsedContextURI{}, fmt.Errorf("unsupported nectere URI kind %q (expected context or draft)", kind)
	}
}

// AuthorizeContextURIForExecToken verifies that rawURI is strictly scoped to
// boundSwarmID when called under a member-scoped exec bearer token.
// It returns scopedBareArtifactDigest when the URI is a bare nectere://artifact/<digest>,
// signaling the caller to search only boundSwarmID instead of global cross-swarm lookup.
func AuthorizeContextURIForExecToken(rawURI, boundSwarmID string) (scopedBareArtifactDigest string, err error) {
	bound := strings.TrimSpace(boundSwarmID)
	if bound == "" {
		return "", errors.New("exec token scope mismatch: missing bound swarm_id")
	}
	u, _, err := parseContextURLStrict(rawURI)
	if err != nil {
		return "", err
	}
	switch strings.ToLower(strings.TrimSpace(u.Scheme)) {
	case "sidecar":
		host := strings.ToLower(strings.TrimSpace(u.Host))
		if host == "" || (u.Path != "/dag_runner" && !strings.HasPrefix(u.Path, "/dag_runner/")) {
			return "", fmt.Errorf("exec token scope forbids sidecar URI %q", rawURI)
		}
		swarmVals := u.Query()["swarm"]
		if len(swarmVals) != 1 || strings.TrimSpace(swarmVals[0]) != bound {
			return "", fmt.Errorf("exec token scope mismatch: sidecar URI must specify swarm=%s", bound)
		}
		return "", nil

	case "http":
		host := strings.ToLower(strings.TrimSpace(u.Hostname()))
		if host != "127.0.0.1" && host != "localhost" {
			return "", fmt.Errorf("exec token scope forbids http host %q", host)
		}
		swarmVals := u.Query()["swarm"]
		if len(swarmVals) != 1 || strings.TrimSpace(swarmVals[0]) != bound {
			return "", fmt.Errorf("exec token scope mismatch: http URI must specify swarm=%s", bound)
		}
		return "", nil

	case "nectere":
		kind := strings.ToLower(strings.TrimSpace(u.Host))
		cleanPath := strings.Trim(u.Path, "/")
		switch kind {
		case "context":
			parsed, pErr := ParseContextURI(rawURI)
			if pErr != nil {
				return "", pErr
			}
			if parsed.SwarmID != bound {
				return "", fmt.Errorf("exec token scope mismatch: URI targets swarm %q, bound to %q", parsed.SwarmID, bound)
			}
			return "", nil

		case "swarm":
			if cleanPath == "" || strings.Contains(cleanPath, "/") || cleanPath != bound {
				return "", fmt.Errorf("exec token scope mismatch: URI targets swarm %q, bound to %q", cleanPath, bound)
			}
			return "", nil

		case "task", "accord", "member", "blackboard":
			targetSwarm, rest, ok := strings.Cut(cleanPath, "/")
			targetSwarm, rest = strings.TrimSpace(targetSwarm), strings.TrimSpace(rest)
			if !ok || targetSwarm == "" || rest == "" {
				return "", fmt.Errorf("invalid nectere://%s URI %q", kind, rawURI)
			}
			if targetSwarm != bound {
				return "", fmt.Errorf("exec token scope mismatch: URI targets swarm %q, bound to %q", targetSwarm, bound)
			}
			return "", nil

		case "artifact":
			if cleanPath == "" {
				return "", fmt.Errorf("invalid artifact URI %q", rawURI)
			}
			segs := strings.Split(cleanPath, "/")
			if len(segs) == 1 {
				dig := strings.TrimSpace(segs[0])
				if !isValidContextSegment(dig, false) {
					return "", fmt.Errorf("invalid artifact digest %q in URI", segs[0])
				}
				return dig, nil
			}
			targetSwarm := strings.TrimSpace(segs[0])
			if targetSwarm != bound || strings.TrimSpace(segs[1]) == "" {
				return "", fmt.Errorf("exec token scope mismatch: URI targets swarm %q, bound to %q", targetSwarm, bound)
			}
			return "", nil

		case "draft", "workspace", "worktree", "peer", "dag", "run", "agent":
			return "", fmt.Errorf("exec token scope forbids host-wide nectere://%s URI", kind)

		default:
			return "", fmt.Errorf("unsupported nectere URI kind %q", kind)
		}

	default:
		return "", fmt.Errorf("unsupported URI scheme %q", u.Scheme)
	}
}

func artifactURIArg(args map[string]any) (string, bool) {
	if uri := strArg(args, "uri"); uri != "" {
		return uri, true
	}
	if hasNonEmptySliceArg(args, "task_names") || hasNonEmptySliceArg(args, "digests") {
		return "", false
	}
	if dig := strArg(args, "digest"); strings.HasPrefix(strings.ToLower(dig), "nectere://") {
		return dig, true
	}
	return "", false
}

func validateSupportedArtifactURI(rawURI string) error {
	u, _, err := parseContextURLStrict(rawURI)
	if err != nil {
		return err
	}
	switch strings.ToLower(strings.TrimSpace(u.Scheme)) {
	case "nectere":
		kind := strings.ToLower(strings.TrimSpace(u.Host))
		if kind == "context" || kind == "draft" {
			_, err := ParseContextURI(rawURI)
			return err
		}
		if strings.Trim(u.Path, "/") == "" {
			return fmt.Errorf("invalid nectere URI path in %q", rawURI)
		}
		return nil
	case "sidecar", "http":
		return nil
	default:
		return fmt.Errorf("unsupported URI scheme %q", u.Scheme)
	}
}
