package faribuild

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

func localGo(dir string, args ...string) ([]byte, error) {
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go %s: %w\n%s%s", strings.Join(args, " "), err, stderr.Bytes(), out)
	}
	return out, nil
}

// CheckConversation verifies the reviewed runtime and compares the compiler
// output with the exact Go package compiled into Nectere.
func CheckConversation(root, wire, name string) error {
	if name != "caption" && name != "timing" {
		return fmt.Errorf("unknown conversation %q", name)
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	if wire == "" {
		wire = filepath.Join(root, "../fari/wire")
	}
	wire, err = filepath.Abs(wire)
	if err != nil {
		return err
	}
	const module = "github.com/WillBeebe/fari/wire"
	program := "../examples/fari5/" + name + ".fari"
	adapter := "internal/conversation/" + name
	generated, err := localGo(wire, "run", "-mod=readonly", "./cmd/faric", "go", "-package", name, program)
	if err != nil {
		return err
	}
	// Pin every Go file in the selected Fari runtime dependency graph.
	deps, err := localGo(wire, "list", "-mod=readonly", "-deps", "-f", `{{.ImportPath}} {{join .GoFiles " "}}`, "./fari5/runtime")
	if err != nil {
		return err
	}
	files := []string{program, "go.mod", "go.sum"}
	for line := range strings.Lines(string(deps)) {
		if path, ok := strings.CutPrefix(line, module+"/"); ok {
			parts := strings.Fields(path)
			for _, file := range parts[1:] {
				files = append(files, parts[0]+"/"+file)
			}
		}
	}
	slices.Sort(files)
	var pins bytes.Buffer
	for _, path := range files {
		data, err := os.ReadFile(filepath.Join(wire, path))
		if err != nil {
			return err
		}
		fmt.Fprintf(&pins, "%x  %s\n", sha256.Sum256(data), path)
	}
	gen := name + "_gen.go"
	fmt.Fprintf(&pins, "%x  %s\n", sha256.Sum256(generated), gen)
	want, err := os.ReadFile(filepath.Join(root, adapter, "pins.sha256"))
	if err != nil {
		return err
	}
	if !bytes.Equal(pins.Bytes(), want) {
		return fmt.Errorf("review changed Fari sources or compiler output before updating %s pins\n%s", name, pins.Bytes())
	}
	checked, err := os.ReadFile(filepath.Join(root, adapter, gen))
	if err != nil {
		return err
	}
	if !bytes.Equal(checked, generated) {
		return fmt.Errorf("%s is stale: regenerate with the pinned Fari compiler", gen)
	}
	return nil
}
