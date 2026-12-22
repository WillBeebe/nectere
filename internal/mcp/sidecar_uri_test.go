package mcp

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

func TestSidecarHostResolution(t *testing.T) {
	t.Setenv(EnvSidecarHost, "")
	restore := modelprofile.SetActiveForTest(modelprofile.PublicDefault())
	defer restore()

	if got := SidecarHost(); got != DefaultSidecarHost {
		t.Fatalf("default SidecarHost() = %q, want %q", got, DefaultSidecarHost)
	}
	if got := AuxPaneURI(""); got != NectereAuxPaneURI {
		t.Fatalf("default AuxPaneURI(\"\") = %q, want %q", got, NectereAuxPaneURI)
	}
	if got := AuxPaneURI("swm 1/2"); got != "sidecar://nectere/dag_runner/?view=aux&swarm=swm+1%2F2" {
		t.Fatalf("scoped AuxPaneURI() = %q", got)
	}

	// Overlay modelprofile MCPServerName (<plugin>_nectere) sets sidecar host.
	overlay := modelprofile.PublicDefault()
	overlay.MCPServerName = "overlay-nectere_nectere"
	restoreOverlay := modelprofile.SetActiveForTest(overlay)
	defer restoreOverlay()

	if got := SidecarHost(); got != "overlay-nectere" {
		t.Fatalf("overlay SidecarHost() = %q, want %q", got, "overlay-nectere")
	}
	if got := AuxPaneURI("swm-42"); got != "sidecar://overlay-nectere/dag_runner/?view=aux&swarm=swm-42" {
		t.Fatalf("overlay AuxPaneURI() = %q", got)
	}

	// Explicit NECTERE_SIDECAR_HOST overrides modelprofile.
	t.Setenv(EnvSidecarHost, " /custom-plugin/ ")
	if got := SidecarHost(); got != "custom-plugin" {
		t.Fatalf("env SidecarHost() = %q, want %q", got, "custom-plugin")
	}
	if got := AuxPaneURI("swm-42"); got != "sidecar://custom-plugin/dag_runner/?view=aux&swarm=swm-42" {
		t.Fatalf("env AuxPaneURI() = %q", got)
	}

	// Invalid/unsafe NECTERE_SIDECAR_HOST falls back cleanly.
	for _, bad := range []string{"   ", "bad/host", "bad?host", "bad:host", "bad host"} {
		t.Setenv(EnvSidecarHost, bad)
		if got := SidecarHost(); got != "overlay-nectere" {
			t.Fatalf("invalid env %q SidecarHost() = %q, want %q", bad, got, "overlay-nectere")
		}
	}
}

func TestReadMCPAppResource_RespectsSidecarHost(t *testing.T) {
	t.Setenv(EnvSidecarHost, "")
	restore := modelprofile.SetActiveForTest(modelprofile.PublicDefault())
	defer restore()

	defContent, err := ReadMCPAppResource(MCPAppSwarmCardURI)
	if err != nil {
		t.Fatalf("ReadMCPAppResource default: %v", err)
	}
	if !strings.Contains(defContent.Text, NectereAuxPaneURI) {
		t.Fatalf("default resource missing %q", NectereAuxPaneURI)
	}

	t.Setenv(EnvSidecarHost, "overlay-nectere")
	ovContent, err := ReadMCPAppResource(MCPAppSwarmCardURI)
	if err != nil {
		t.Fatalf("ReadMCPAppResource overlay: %v", err)
	}
	want := "sidecar://overlay-nectere/dag_runner/?view=aux"
	if !strings.Contains(ovContent.Text, want) {
		t.Fatalf("overlay resource missing %q", want)
	}
	if strings.Contains(ovContent.Text, NectereAuxPaneURI) {
		t.Fatalf("overlay resource still contains hardcoded %q", NectereAuxPaneURI)
	}
}
