package fariui_test

import (
	"bytes"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var (
	corpInternalPattern = regexp.MustCompile(`(?i)(?:` + strings.Join([]string{
		"jet" + "ski",
		"wbe" + "ebe",
		"ss" + "o://",
		"corp" + `\.google`,
		`\bgc` + `ert\b`,
		"zip" + "line",
		"goog" + `lers\.com`,
		"uber" + "proxy",
	}, "|") + `)`)
	githubHostPattern   = regexp.MustCompile(`(?i)github\.com`)
	goModuleImportPath  = regexp.MustCompile(`(?:^\s*(?:[a-zA-Z0-9_.]+\s+)?"github\.com/(?:WillBeebe/(?:fari|nectere)|google/)|e\.useImport\("github\.com/WillBeebe/fari/|goMod\s*\+=\s*".*github\.com/WillBeebe/fari/)`)
)

func TestPublicRepoHygiene(t *testing.T) {
	fariuiDir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(fariuiDir, "manifest.json")); err != nil {
		t.Fatalf("expected to run inside fariui package directory: %v", err)
	}

	var violations []string
	err = filepath.WalkDir(fariuiDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, rerr := filepath.Rel(fariuiDir, path)
		if rerr != nil {
			return rerr
		}
		relSlash := filepath.ToSlash(rel)
		if relSlash == "hygiene_test.go" {
			return nil
		}
		data, rerr := os.ReadFile(path)
		if rerr != nil || bytes.IndexByte(data, 0) >= 0 {
			return rerr
		}
		lines := strings.Split(string(data), "\n")
		isGoFile := filepath.Ext(relSlash) == ".go"
		for idx, line := range lines {
			if corpInternalPattern.MatchString(line) {
				violations = append(violations, fmt.Sprintf("fariui/%s:%d: corp/internal token match", relSlash, idx+1))
			}
			if githubHostPattern.MatchString(line) {
				if isGoFile && goModuleImportPath.MatchString(line) {
					continue
				}
				violations = append(violations, fmt.Sprintf("fariui/%s:%d: github.com reference", relSlash, idx+1))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk fariui: %v", err)
	}

	siblingFari := filepath.Join(fariuiDir, "..", "..", "fari")
	if info, statErr := os.Stat(siblingFari); statErr == nil && info.IsDir() {
		err = filepath.WalkDir(siblingFari, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			rel, rerr := filepath.Rel(siblingFari, path)
			if rerr != nil {
				return rerr
			}
			relSlash := filepath.ToSlash(rel)
			if d.IsDir() {
				switch d.Name() {
				case ".git", "__pycache__":
					return filepath.SkipDir
				}
				if relSlash == "bench" {
					return filepath.SkipDir
				}
				return nil
			}
			if strings.HasSuffix(relSlash, ".pyc") {
				return nil
			}
			data, rerr := os.ReadFile(path)
			if rerr != nil || bytes.IndexByte(data, 0) >= 0 {
				return rerr
			}
			inFari4Compiler := strings.HasPrefix(relSlash, "wire/fari4/")
			lines := strings.Split(string(data), "\n")
			for idx, line := range lines {
				if corpInternalPattern.MatchString(line) {
					// Pre-existing non-rewrite conformance benchmark helper in codegen_test.go.
					if relSlash == "wire/fari4/codegen/codegen_test.go" && strings.Contains(line, "bundlePath :=") {
						continue
					}
					violations = append(violations, fmt.Sprintf("fari/%s:%d: corp/internal token match", relSlash, idx+1))
				}
				if inFari4Compiler && githubHostPattern.MatchString(line) && !goModuleImportPath.MatchString(line) {
					violations = append(violations, fmt.Sprintf("fari/%s:%d: non-import github.com reference", relSlash, idx+1))
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk ../fari: %v", err)
		}
	}

	if len(violations) > 0 {
		t.Fatalf("public-repo hygiene check failed (%d violation(s)):\n%s", len(violations), strings.Join(violations, "\n"))
	}
}
