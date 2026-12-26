// Package exthelper forwards Nectere's legacy helper import path
// (github.com/WillBeebe/nectere/v2/exthelper) to the canonical standalone SDK
// at github.com/WillBeebe/nectere/sdk/exthelper while preserving concrete type
// identity, error behavior, and host binary version defaults for existing
// callers.
package exthelper

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"runtime/debug"
	"strings"

	sdkexthelper "github.com/WillBeebe/nectere/sdk/exthelper"
	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const (
	// ProtocolVersion is the Style #3 interactive executable agent NDJSON protocol version.
	ProtocolVersion = sdkexthelper.ProtocolVersion
	// MaxProtocolLineBytes is the scanner limit for a single frame, including its newline.
	MaxProtocolLineBytes = sdkexthelper.MaxProtocolLineBytes

	hostModulePath = "github.com/WillBeebe/nectere/v2"
)

// ExecAuthEnvelope is the member-scoped identity delivered in an init frame.
// Never log the envelope or forward it to child processes.
type ExecAuthEnvelope = sdkexthelper.ExecAuthEnvelope

// TurnRequest represents one deterministic turn dispatched to a Style #3 engine.
type TurnRequest = sdkexthelper.TurnRequest

// TurnResponse is the structured zero-LLM-token output returned by an Engine.
type TurnResponse = sdkexthelper.TurnResponse

// Engine is implemented by a deterministic zero-token helper.
type Engine = sdkexthelper.Engine

// IncomingMessage is the wire envelope parsed from each stdin NDJSON line.
type IncomingMessage = sdkexthelper.IncomingMessage

// OutgoingMessage is the wire envelope emitted as one stdout NDJSON line.
type OutgoingMessage = sdkexthelper.OutgoingMessage

// Runner executes the Style #3 interactive stdin/stdout JSON init/turn loop.
type Runner = sdkexthelper.Runner

// NewRunner creates a Runner for engine using the default loopback HTTPClient.
func NewRunner(engine Engine) *Runner {
	return sdkexthelper.NewRunner(engine)
}

// ServeStdio serves an Engine over standard streams.
func ServeStdio(ctx context.Context, engine Engine, in io.Reader, out io.Writer) error {
	return sdkexthelper.ServeStdio(ctx, engine, in, out)
}

// RunCLI executes the thin CLI entrypoint (--version, --version-json,
// --oneshot [--input <file>], or NDJSON loop), preserving activeconv.BinaryVersion
// as the default host version for in-tree callers when the engine does not
// declare a separate HelperVersion.
func RunCLI(binaryName string, engine Engine, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if isInTreeHostBinary(engine) {
		if handled, code := tryInTreeVersionFlags(binaryName, args, stdout); handled {
			return code
		}
	}
	return sdkexthelper.RunCLIWithOptions(
		binaryName, engine, args, stdin, stdout, stderr,
		sdkexthelper.CLIOptions{HostVersion: activeconv.BinaryVersion},
	)
}

// isInTreeHostBinary reports whether the current process is an in-tree Nectere
// host binary whose engine does not declare an independent HelperVersion. Go
// stamps VCS pseudo-versions onto Main.Version for local git builds, so in-tree
// host binaries must report activeconv.BinaryVersion rather than a VCS helper
// version.
func isInTreeHostBinary(engine Engine) bool {
	if ve, ok := engine.(sdkexthelper.VersionedEngine); ok && ve != nil && strings.TrimSpace(ve.HelperVersion()) != "" {
		return false
	}
	info, ok := debug.ReadBuildInfo()
	return ok && info != nil && info.Main.Path == hostModulePath
}

func tryInTreeVersionFlags(binaryName string, args []string, stdout io.Writer) (bool, int) {
	fs := flag.NewFlagSet(binaryName, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	showVersion := fs.Bool("version", false, "")
	showVersionJSON := fs.Bool("version-json", false, "")
	_ = fs.Bool("oneshot", false, "")
	_ = fs.String("input", "", "")
	if err := fs.Parse(args); err != nil {
		return false, 0
	}
	if !*showVersionJSON && !*showVersion {
		return false, 0
	}
	ver := sdkexthelper.VersionInfo{
		Binary:          strings.TrimSpace(binaryName),
		SDKVersion:      sdkexthelper.EffectiveSDKVersion(),
		HostVersion:     strings.TrimPrefix(strings.TrimSpace(activeconv.BinaryVersion), "v"),
		ProtocolVersion: ProtocolVersion,
	}
	if *showVersionJSON {
		enc := json.NewEncoder(stdout)
		enc.SetEscapeHTML(false)
		_ = enc.Encode(ver)
		return true, 0
	}
	fmt.Fprintf(stdout, "%s %s\n", binaryName, ver.DisplayVersion())
	return true, 0
}

// SubprocessEnv removes host and member credentials before running a child.
func SubprocessEnv(base []string) []string {
	return sdkexthelper.SubprocessEnv(base)
}
