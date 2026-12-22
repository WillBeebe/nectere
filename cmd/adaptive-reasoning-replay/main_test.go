package main

import (
	"bytes"
	"encoding/json"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/replay/ablation"
)

func TestAdaptiveReasoningReplayZeroSQLiteCLIGuard(t *testing.T) {
	cmd := exec.Command("go", "list", "-deps", ".", "github.com/WillBeebe/nectere/v2/internal/turnloop/replay/ablation")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps failed: %v\n%s", err, string(out))
	}
	forbiddenDeps := []string{
		"database/sql",
		"sqlite",
		"internal/swarm",
		"internal/server",
		"internal/daemon",
		"internal/turnloop/admission",
	}
	for _, dep := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		dep = strings.TrimSpace(dep)
		if dep == "" {
			continue
		}
		for _, bad := range forbiddenDeps {
			if dep == bad || strings.Contains(strings.ToLower(dep), bad) {
				t.Fatalf("CLI binary cmd/adaptive-reasoning-replay must not depend on %q (matched %q)", dep, bad)
			}
		}
	}

	// Verify own Go sources contain zero unsafe/C/network imports.
	fset := token.NewFileSet()
	dirs := []string{".", filepath.Join("..", "..", "internal", "turnloop", "replay", "ablation")}
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("ReadDir %s: %v", dir, err)
		}
		for _, ent := range entries {
			if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".go") {
				continue
			}
			f, err := parser.ParseFile(fset, filepath.Join(dir, ent.Name()), nil, parser.ImportsOnly)
			if err != nil {
				t.Fatalf("ParseFile %s: %v", ent.Name(), err)
			}
			for _, imp := range f.Imports {
				p := strings.Trim(imp.Path.Value, `"`)
				if p == "unsafe" || p == "C" || p == "net/http" {
					t.Fatalf("forbidden direct import %q in %s/%s", p, dir, ent.Name())
				}
			}
		}
	}
}

func TestAdaptiveReasoningReplayCLIMarkdownJSONAndFlags(t *testing.T) {
	var mdBuf, errBuf bytes.Buffer
	if err := runCLI([]string{"--format", "markdown", "--ablation", "all", "--resamples", "5000"}, &mdBuf, &errBuf); err != nil {
		t.Fatalf("runCLI markdown failed: %v\nstderr=%s", err, errBuf.String())
	}
	md := mdBuf.String()
	for _, section := range []string{"Ablation A", "Ablation B", "Ablation C", "Ablation D", "**AllPassed:** `true`"} {
		if !strings.Contains(md, section) {
			t.Fatalf("markdown report missing section %q:\n%s", section, md)
		}
	}

	var jsonBuf bytes.Buffer
	errBuf.Reset()
	if err := runCLI([]string{"--format", "json", "--ablation", "all", "--resamples", "5000"}, &jsonBuf, &errBuf); err != nil {
		t.Fatalf("runCLI json failed: %v\nstderr=%s", err, errBuf.String())
	}
	var rep ablation.Report
	if err := json.Unmarshal(jsonBuf.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal CLI json output: %v", err)
	}
	if !rep.AllPassed {
		t.Fatalf("expected rep.AllPassed=true, got %+v", rep)
	}
	if rep.Config.Resamples != 5000 {
		t.Fatalf("expected 5000 bootstrap resamples, got %d", rep.Config.Resamples)
	}

	// Verify invalid CLI flags reject cleanly.
	errBuf.Reset()
	if err := runCLI([]string{"--format", "yaml"}, &mdBuf, &errBuf); err == nil {
		t.Fatal("expected error for unsupported --format yaml")
	}
	if err := runCLI([]string{"--ablation", "unknown"}, &mdBuf, &errBuf); err == nil {
		t.Fatal("expected error for unsupported --ablation unknown")
	}
}
