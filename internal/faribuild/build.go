// Package faribuild runs the stock Fari compiler for Go source generators.
package faribuild

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Plans builds file once and collects the completed routes for each input,
// in order. An empty input selects the program's default.
func Plans(faric, file string, inputs []string) ([]map[string]string, error) {
	dir, err := os.MkdirTemp("", "faribuild-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	program := filepath.Join(dir, "program")
	build := exec.Command(faric, "build", "-target", "go", "-o", program, file)
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		return nil, fmt.Errorf("compile %s: %w", file, err)
	}
	plans := make([]map[string]string, len(inputs))
	for i, input := range inputs {
		plans[i], err = planFor(program, input)
		if err != nil {
			return nil, fmt.Errorf("%s input %d: %w", file, i+1, err)
		}
	}
	return plans, nil
}

// Plan mode writes JSON to stderr and never starts the HTTP listener.
func planFor(program, input string) (map[string]string, error) {
	var plan bytes.Buffer
	run := exec.Command(program, "-plan")
	if input != "" {
		run.Args = append(run.Args, "-input", input)
	}
	run.Stderr = &plan
	if err := run.Run(); err != nil {
		return nil, fmt.Errorf("run: %w: %s", err, &plan)
	}
	var routes map[string]string
	if err := json.Unmarshal(plan.Bytes(), &routes); err != nil {
		return nil, fmt.Errorf("decode route plan: %w", err)
	}
	values := make(map[string]string)
	for path, line := range routes {
		// Fari's HTTP text representation appends exactly one newline.
		name, route := strings.CutPrefix(path, "/")
		value, terminated := strings.CutSuffix(line, "\n")
		if !route || !terminated {
			return nil, fmt.Errorf("invalid Fari response for %q", path)
		}
		values[name] = value
	}
	return values, nil
}

// PublishIfChanged atomically writes data to path only when its contents differ,
// returning true if the file was updated.
func PublishIfChanged(path string, data []byte) (bool, error) {
	if current, err := os.ReadFile(path); err == nil && bytes.Equal(current, data) {
		return false, nil
	} else if err != nil && !os.IsNotExist(err) {
		return false, err
	}
	if err := Publish(path, data); err != nil {
		return false, err
	}
	return true, nil
}

// Publish atomically replaces a build output, creating its directory as needed.
func Publish(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, "faribuild-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if closeErr := f.Close(); closeErr != nil {
		return closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
