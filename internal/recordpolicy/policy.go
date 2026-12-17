// Package recordpolicy binds an operator's Fari recording policy to one
// swarm or the local Ada agent gateway and one locally generated key.
// The dashboard cannot write policies.
package recordpolicy

import (
	"crypto/sha256"
	"crypto/subtle"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

//go:embed recording.fari
var template string

// AdaAgents is a distinct private source. An existing swarm policy, even
// with this exact name, cannot authorize the standalone gateway.
const AdaAgents = "ada-agents"

func binding(id string) string {
	if id == AdaAgents {
		return "# source ada-agents"
	}
	return "# swarm " + id
}

// TemplateHash identifies the exact decision compiled into this daemon.
func TemplateHash() string { return (RecordingCaptureResult{}).SourceSHA256() }

// Policy is immutable. The zero value denies both scopes. Callers must
// additionally check Matches before opening a recording for capture.
type Policy struct {
	source                string
	keyHash               [sha256.Size]byte
	instructions, private bool
}

func (p Policy) Allows(private bool) bool {
	if private {
		return p.private
	}
	return p.instructions
}

func (p Policy) Matches(key []byte) bool {
	if p.source == "" || len(key) != 32 {
		return false
	}
	hash := sha256.Sum256(key)
	return subtle.ConstantTimeCompare(hash[:], p.keyHash[:]) == 1
}

func (p Policy) Source() string { return p.source }

func (p Policy) Digest() string {
	if p.source == "" {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(p.source)))
}

func render(id string, hash [32]byte, in RecordingCaptureInput) string {
	return strings.NewReplacer(
		"# swarm unbound", binding(id),
		"# key_sha256 unbound", "# key_sha256 "+hex.EncodeToString(hash[:]),
		"input enabled false", fmt.Sprintf("input enabled %t", in.Enabled),
		"input instructions false", fmt.Sprintf("input instructions %t", in.Instructions),
		"input private_exchanges false", fmt.Sprintf("input private_exchanges %t", in.PrivateExchanges),
	).Replace(template)
}

var invalid = errors.New("invalid recording policy")

// Parse only operator input defaults. Re-rendering and comparing the entire
// file excludes added statements, duplicate inputs and forged host facts.
// Never invoke a compiler or execute code from the local config directory.
func parse(id, source string) (Policy, error) {
	header, ok := strings.CutPrefix(source, "fari 2\n"+binding(id)+"\n# key_sha256 ")
	h, _, _ := strings.Cut(header, "\n")
	var hash [32]byte
	if !ok || len(h) != hex.EncodedLen(len(hash)) {
		return Policy{}, invalid
	}
	if _, err := hex.Decode(hash[:], []byte(h)); err != nil {
		return Policy{}, invalid
	}
	in := RecordingCaptureInput{
		Enabled:          strings.Contains(source, "\n    input enabled true\n"),
		Instructions:     strings.Contains(source, "\n    input instructions true\n"),
		PrivateExchanges: strings.Contains(source, "\n    input private_exchanges true\n"),
		OwnerBound:       true,
	}
	if id == AdaAgents && in.Instructions {
		return Policy{}, invalid
	}
	if source != render(id, hash, in) || fmt.Sprintf("%x", sha256.Sum256([]byte(template))) != TemplateHash() {
		return Policy{}, invalid
	}
	p := Policy{source: source, keyHash: hash}
	for _, private := range []bool{false, true} {
		in.PrivateTurn = private
		result, err := RecordingCapture(in)
		if err != nil {
			return Policy{}, invalid
		}
		granted := result.Ruling == "grant" && result.Value
		if private {
			p.private = granted
		} else {
			p.instructions = granted
		}
	}
	return p, nil
}
