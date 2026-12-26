package exthelper

import (
	"runtime/debug"
	"strings"
)

const (
	// SDKModulePath is the canonical Go module path of the standalone Nectere SDK.
	SDKModulePath = "github.com/WillBeebe/nectere/sdk"
	// TargetReleaseTag is the initial candidate nested-module tag line for this SDK.
	TargetReleaseTag = "sdk/v0.1.0"
)

// SDKVersion is the default semantic version of github.com/WillBeebe/nectere/sdk
// when built from a local checkout or unversioned replacement. It may be
// overridden at link time via -ldflags.
var SDKVersion = "0.1.0"

var readBuildInfo = debug.ReadBuildInfo

// VersionedEngine is optionally implemented by an Engine that reports its own
// helper release version independently of the SDK and host versions.
type VersionedEngine interface {
	HelperVersion() string
}

// VersionInfo reports helper, SDK, host, and protocol versions separately so
// standalone helpers never conflate their own release with a Nectere host build.
type VersionInfo struct {
	Binary          string `json:"binary,omitempty"`
	HelperVersion   string `json:"helper_version,omitempty"`
	SDKVersion      string `json:"sdk_version"`
	HostVersion     string `json:"host_version,omitempty"`
	ProtocolVersion int    `json:"protocol_version"`
}

// DisplayVersion returns the single version token printed by --version
// ("<binary> <version>"). HelperVersion takes precedence, followed by an
// explicitly configured HostVersion (used by host forwarding shims for in-tree
// binaries), and finally SDKVersion.
func (v VersionInfo) DisplayVersion() string {
	if s := strings.TrimSpace(v.HelperVersion); s != "" {
		return s
	}
	if s := strings.TrimSpace(v.HostVersion); s != "" {
		return s
	}
	if s := strings.TrimSpace(v.SDKVersion); s != "" {
		return s
	}
	return EffectiveSDKVersion()
}

// CLIOptions configures explicit version metadata for RunCLIWithOptions.
type CLIOptions struct {
	HelperVersion string
	SDKVersion    string
	HostVersion   string
}

func normalizeVersionToken(v string) string {
	v = strings.TrimSpace(v)
	if v == "" || v == "(devel)" || hasControlChar(v) {
		return ""
	}
	return strings.TrimPrefix(v, "v")
}

// EffectiveSDKVersion resolves the linked github.com/WillBeebe/nectere/sdk
// module version from Go build info, falling back to SDKVersion for local or
// unversioned builds.
func EffectiveSDKVersion() string {
	if info, ok := readBuildInfo(); ok && info != nil {
		if info.Main.Path == SDKModulePath {
			if v := normalizeVersionToken(info.Main.Version); v != "" {
				return v
			}
		}
		for _, dep := range info.Deps {
			if dep == nil || dep.Path != SDKModulePath {
				continue
			}
			if dep.Replace != nil {
				if v := normalizeVersionToken(dep.Replace.Version); v != "" {
					return v
				}
				break
			}
			if v := normalizeVersionToken(dep.Version); v != "" {
				return v
			}
		}
	}
	if v := normalizeVersionToken(SDKVersion); v != "" {
		return v
	}
	return "0.1.0"
}

func resolveHelperVersion(engine Engine, explicit string) string {
	if v := normalizeVersionToken(explicit); v != "" {
		return v
	}
	if ve, ok := engine.(VersionedEngine); ok && ve != nil {
		if v := normalizeVersionToken(ve.HelperVersion()); v != "" {
			return v
		}
	}
	if info, ok := readBuildInfo(); ok && info != nil {
		if info.Main.Path != "" && info.Main.Path != SDKModulePath && !strings.HasSuffix(info.Path, ".test") {
			if v := normalizeVersionToken(info.Main.Version); v != "" {
				return v
			}
		}
	}
	return ""
}

// ResolveVersionInfo computes distinct helper, SDK, and host versions for a
// helper binary and engine without coupling to Nectere host release constants.
func ResolveVersionInfo(binaryName string, engine Engine, opts CLIOptions) VersionInfo {
	sdkVer := normalizeVersionToken(opts.SDKVersion)
	if sdkVer == "" {
		sdkVer = EffectiveSDKVersion()
	}
	return VersionInfo{
		Binary:          strings.TrimSpace(binaryName),
		HelperVersion:   resolveHelperVersion(engine, opts.HelperVersion),
		SDKVersion:      sdkVer,
		HostVersion:     normalizeVersionToken(opts.HostVersion),
		ProtocolVersion: ProtocolVersion,
	}
}
