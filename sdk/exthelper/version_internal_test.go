package exthelper

import (
	"runtime/debug"
	"testing"
)

func TestEffectiveSDKVersion_BuildInfoResolution(t *testing.T) {
	origRead := readBuildInfo
	origSDK := SDKVersion
	t.Cleanup(func() {
		readBuildInfo = origRead
		SDKVersion = origSDK
	})

	SDKVersion = "0.1.0"

	// 1. Versioned SDK dependency in a downstream helper binary.
	readBuildInfo = func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{
			Path: "example.com/my-helper",
			Main: debug.Module{Path: "example.com/my-helper", Version: "v1.7.0"},
			Deps: []*debug.Module{{Path: SDKModulePath, Version: "v0.2.3"}},
		}, true
	}
	if got := EffectiveSDKVersion(); got != "0.2.3" {
		t.Fatalf("versioned dep EffectiveSDKVersion = %q, want 0.2.3", got)
	}
	info := ResolveVersionInfo("my-helper", nil, CLIOptions{})
	if info.HelperVersion != "1.7.0" || info.SDKVersion != "0.2.3" || info.HostVersion != "" {
		t.Fatalf("unexpected ResolveVersionInfo from build info: %+v", info)
	}

	// 2. Local unversioned replace falls back to SDKVersion without leaking "(devel)".
	readBuildInfo = func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{
			Path: "example.com/my-helper",
			Main: debug.Module{Path: "example.com/my-helper", Version: "(devel)"},
			Deps: []*debug.Module{{
				Path:    SDKModulePath,
				Version: "v0.1.0",
				Replace: &debug.Module{Path: "../sdk", Version: "(devel)"},
			}},
		}, true
	}
	if got := EffectiveSDKVersion(); got != "0.1.0" {
		t.Fatalf("local replace EffectiveSDKVersion = %q, want 0.1.0", got)
	}

	// 3. Versioned replace uses replace version.
	readBuildInfo = func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{
			Path: "example.com/my-helper",
			Main: debug.Module{Path: "example.com/my-helper", Version: "(devel)"},
			Deps: []*debug.Module{{
				Path:    SDKModulePath,
				Version: "v0.1.0",
				Replace: &debug.Module{Path: SDKModulePath, Version: "v0.1.5"},
			}},
		}, true
	}
	if got := EffectiveSDKVersion(); got != "0.1.5" {
		t.Fatalf("versioned replace EffectiveSDKVersion = %q, want 0.1.5", got)
	}

	// 4. Main module is SDK itself with tagged version.
	readBuildInfo = func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{
			Path: SDKModulePath + "/exthelper",
			Main: debug.Module{Path: SDKModulePath, Version: "v0.3.0"},
		}, true
	}
	if got := EffectiveSDKVersion(); got != "0.3.0" {
		t.Fatalf("main SDK EffectiveSDKVersion = %q, want 0.3.0", got)
	}

	// 5. Control characters are rejected by normalizeVersionToken.
	if got := normalizeVersionToken("1.0.0\nbad"); got != "" {
		t.Fatalf("normalizeVersionToken allowed control char: %q", got)
	}
}
