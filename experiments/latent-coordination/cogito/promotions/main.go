// Command promotions validates the experiment register, replays the frozen
// Memoria trial and verifies historical receipts before any pin update.
package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/memory/elora/shared/learned/transfer/imagination/replay"
)

const (
	register = "PROMOTIONS.md"
	manifest = "promotions.sha256"
	studies  = "memory/elora/shared/learned"
	trial    = studies + "/transfer/imagination"
)

type record struct{ decision, evidence string }

var link = regexp.MustCompile(`\]\(([^)]+)\)`)

func registry(root fs.FS) (map[string]record, error) {
	b, err := fs.ReadFile(root, register)
	if err != nil {
		return nil, err
	}
	_, table, ok := strings.Cut(string(b), "## Protocol register\n")
	if !ok {
		return nil, fmt.Errorf("missing protocol register")
	}
	rows := map[string]record{}
	for _, line := range strings.Split(table, "\n") {
		if !strings.HasPrefix(line, "| [") {
			continue
		}
		parts := strings.Split(line, "|")
		links := link.FindAllStringSubmatch(line, -1)
		if len(parts) != 5 || len(links) != 2 {
			return nil, fmt.Errorf("invalid protocol row: %s", line)
		}
		name, decision, item := links[0][1], strings.TrimSpace(parts[2]), links[1][1]
		switch decision {
		case "Control", "Study", "Hold", "Baseline":
		default:
			return nil, fmt.Errorf("unknown decision for %s", name)
		}
		if _, ok := rows[name]; ok {
			return nil, fmt.Errorf("duplicate protocol %s", name)
		}
		info, err := fs.Stat(root, item)
		if err != nil || !info.Mode().IsRegular() {
			return nil, fmt.Errorf("missing evidence %q for %q", item, name)
		}
		rows[name] = record{decision, item}
	}
	return rows, nil
}

func hash(root fs.FS, name string) (string, error) {
	f, err := root.Open(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

func isArchivedBulkArtifact(file string) bool {
	for _, ext := range []string{".jsonl", ".jsonl.gz", ".json.gz", ".pgn", ".ftm"} {
		if strings.HasSuffix(file, ext) {
			return true
		}
	}
	switch file {
	case studies + "/chess/eval.json",
		studies + "/transfer/autonomy/evidence/eval00.txt.gz",
		studies + "/transfer/autonomy/evidence/eval01.txt.gz",
		studies + "/transfer/autonomy/evidence/eval10.txt.gz",
		studies + "/transfer/autonomy/evidence/eval11.txt.gz":
		return true
	}
	return false
}

func history(root fs.FS, name string) (int, error) {
	raw, err := fs.ReadFile(root, name)
	if err != nil {
		return 0, err
	}
	base := path.Dir(name)
	if path.Base(name) == "locked.sha256" && path.Base(base) == "generations" {
		base += "/tests"
	}
	n := 0
	for line := range strings.Lines(string(raw)) {
		want, file, ok := strings.Cut(strings.TrimSuffix(line, "\n"), "  ")
		if !ok || path.IsAbs(file) || file == "" {
			return 0, fmt.Errorf("invalid receipt %s line %d", name, n+1)
		}
		file = path.Join(base, file)
		got, err := hash(root, file)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) && isArchivedBulkArtifact(file) {
				continue
			}
			return 0, fmt.Errorf("%s: %w", name, err)
		}
		if got != want {
			return 0, fmt.Errorf("changed historical evidence %s", file)
		}
		n++
	}
	if n == 0 && len(bytes.TrimSpace(raw)) == 0 {
		return 0, fmt.Errorf("empty manifest %s", name)
	}
	return n, nil
}

func branchFile(name string) bool {
	rel, ok := strings.CutPrefix(name, trial+"/")
	if !ok {
		return false
	}
	switch path.Dir(rel) {
	case ".":
		return slices.Contains([]string{".cpp", ".cjs", ".py", ".sh"}, path.Ext(rel))
	case "reader", "replay":
		return path.Ext(rel) == ".go" || path.Ext(rel) == ".fari"
	}
	return strings.HasPrefix(rel, "evidence/") && (path.Ext(rel) == ".json" || path.Ext(rel) == ".gz")
}

func pins(root fs.FS, rows map[string]record) ([]byte, int, error) {
	files := map[string]bool{register: true, studies + "/transfer/strategy.hpp": true}
	for _, r := range rows {
		files[r.evidence] = true
	}
	var checked, protocols int
	err := fs.WalkDir(root, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if name != "." && strings.HasPrefix(d.Name(), ".") {
				return fs.SkipDir
			}
			return nil
		}
		if d.Name() == "PROTOCOL.md" {
			if _, ok := rows[name]; !ok {
				return fmt.Errorf("unregistered protocol %s", name)
			}
			protocols++
			files[name] = true
		}
		if branchFile(name) {
			files[name] = true
		}
		if strings.HasPrefix(name, studies+"/") && strings.HasSuffix(name, ".sha256") {
			n, err := history(root, name)
			if err != nil {
				return err
			}
			checked += n
			files[name] = true
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	if protocols != len(rows) {
		return nil, 0, fmt.Errorf("register contains a missing protocol")
	}
	// Preserve the component-wise ordering of the original manifest.
	names := slices.SortedFunc(maps.Keys(files), func(a, b string) int {
		return slices.Compare(strings.Split(a, "/"), strings.Split(b, "/"))
	})
	var data bytes.Buffer
	for _, name := range names {
		digest, err := hash(root, name)
		if err != nil {
			return nil, 0, err
		}
		fmt.Fprintf(&data, "%s  %s\n", digest, name)
	}
	return data.Bytes(), checked, nil
}

func run(dir string, write bool) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	rows, err := registry(root.FS())
	if err != nil {
		return err
	}
	data, n, err := pins(root.FS(), rows)
	if err != nil {
		return err
	}
	if !write {
		saved, err := root.ReadFile(manifest)
		if err != nil {
			return err
		}
		if !bytes.Equal(data, saved) {
			return fmt.Errorf("protocol, evidence or implementation changed. Review %s", manifest)
		}
	}
	results, err := replay.Verify(filepath.Join(dir, trial, "evidence"), "")
	if err != nil {
		return err
	}
	if !results.Promote && rows[trial+"/PROTOCOL.md"].decision != "Hold" {
		return fmt.Errorf("failed branch trial must remain on hold")
	}
	if write {
		if err := root.WriteFile(manifest, data, 0644); err != nil {
			return err
		}
	}
	fmt.Printf("Verified %d decisions, %d historical entries and %d pins. Branch promotion eligible: %t\n", len(rows), n, bytes.Count(data, []byte("\n")), results.Promote)
	return nil
}

func main() {
	write := flag.Bool("write-pins", false, "refresh reviewed protocol and evidence pins")
	flag.Parse()
	if flag.NArg() > 1 {
		log.Fatal("usage: promotions [--write-pins] [COGITO_DIR]")
	}
	dir := flag.Arg(0)
	if dir == "" {
		dir = "."
		if _, err := os.Stat(register); os.IsNotExist(err) {
			dir = "experiments/latent-coordination/cogito"
		}
	}
	if err := run(dir, *write); err != nil {
		log.Fatal(err)
	}
}
