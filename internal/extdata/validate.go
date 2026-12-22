// Package extdata validates signed extension components.
package extdata

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/schema"
	"gopkg.in/yaml.v3"
)

// safePath checks containment and every path component before the file is opened.
func safePath(root, rel string) (string, error) {
	if rel == "" || filepath.IsAbs(rel) {
		return "", fmt.Errorf("invalid relative path %q", rel)
	}
	rel = filepath.Clean(rel)
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path escapes root: %q", rel)
	}
	path := root
	for _, part := range strings.Split(rel, string(filepath.Separator)) {
		path = filepath.Join(path, part)
		info, err := os.Lstat(path)
		if err != nil {
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("symlink in path %q", path)
		}
	}
	return path, nil
}

// ValidatePipeline validates the complete composition using the production schema.
func ValidatePipeline(root, entry string) error {
	visiting := map[string]bool{}
	done := map[string]bool{}
	var visit func(string) error
	visit = func(rel string) error {
		rel = filepath.Clean(rel)
		path, err := safePath(root, rel)
		if err != nil {
			return err
		}
		if visiting[rel] {
			return fmt.Errorf("pipeline include cycle at %q", rel)
		}
		if done[rel] {
			return nil
		}
		visiting[rel] = true
		defer delete(visiting, rel)
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var p schema.Pipeline
		if err := yaml.Unmarshal(raw, &p); err != nil {
			return err
		}
		for _, node := range p.Nodes {
			if strings.TrimSpace(node.Uses) == "" {
				continue
			}
			if filepath.IsAbs(node.Uses) {
				return fmt.Errorf("absolute uses path %q", node.Uses)
			}
			if err := visit(filepath.Join(filepath.Dir(rel), node.Uses)); err != nil {
				return err
			}
		}
		done[rel] = true
		return nil
	}
	if filepath.IsAbs(entry) || entry == "" {
		return fmt.Errorf("invalid entry %q", entry)
	}
	if err := visit(entry); err != nil {
		return err
	}
	_, err := schema.LoadFile(filepath.Join(root, entry))
	return err
}

var slugPattern = regexp.MustCompile(`^[a-z0-9]+(?:-[a-z0-9]+)*$`)

// ValidateSkill checks a skill's path, frontmatter and body.
func ValidateSkill(root, entry string) error {
	parts := strings.Split(filepath.ToSlash(entry), "/")
	if len(parts) != 3 || parts[0] != "skills" || !slugPattern.MatchString(parts[1]) || parts[2] != "SKILL.md" {
		return fmt.Errorf("invalid skill path %q", entry)
	}
	path, err := safePath(root, entry)
	if err != nil {
		return err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	lines := strings.Split(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\n")
	if len(lines) < 3 || !isFrontmatterDelimiter(lines[0]) {
		return fmt.Errorf("missing frontmatter")
	}
	end := 1
	for end < len(lines) && !isFrontmatterDelimiter(lines[end]) {
		end++
	}
	if end == len(lines) {
		return fmt.Errorf("unterminated frontmatter")
	}
	var fm struct {
		Name        string `yaml:"name"`
		Description string `yaml:"description"`
	}
	if err := yaml.Unmarshal([]byte(strings.Join(lines[1:end], "\n")), &fm); err != nil {
		return err
	}
	if fm.Name != parts[1] || strings.TrimSpace(fm.Description) == "" || strings.TrimSpace(strings.Join(lines[end+1:], "\n")) == "" {
		return fmt.Errorf("invalid skill name, description or body")
	}
	return nil
}

func isFrontmatterDelimiter(line string) bool {
	// Indented markers can be content in a YAML block scalar.
	return strings.TrimRight(line, " \t") == "---"
}
