// Command guidegen evaluates each Fari program over the complete input space.
// Only the portable data is shipped. The scheduler never shells out to faric.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
)

func main() {
	dir := flag.String("dir", "internal/modelguide/guides", "source directory containing catalog.json")
	out := flag.String("out", "internal/modelguide/bundle.json", "portable output")
	faric := flag.String("faric", "", "path to faric")
	check := flag.Bool("check", false, "verify existing output without writing")
	auto := flag.Bool("auto", false, "compile only when the local source or alias catalog changed")
	flag.Parse()
	if *dir != "internal/modelguide/guides" && *out == "internal/modelguide/bundle.json" {
		log.Fatal("set -out for a separate guide collection")
	}
	if *auto && !*check && current(*dir, *out) {
		return
	}
	if err := generate(*dir, *out, *faric, *check); err != nil {
		log.Fatal(err)
	}
}

func generate(dir, out, compiler string, check bool) error {
	catalog, err := os.ReadFile(filepath.Join(dir, "catalog.json"))
	if err != nil {
		return err
	}
	var aliases map[string][]string
	if err = json.Unmarshal(catalog, &aliases); err != nil {
		return err
	}
	paths, err := filepath.Glob(filepath.Join(dir, "*.fari"))
	if err != nil {
		return err
	}
	if len(aliases) != len(paths) {
		return fmt.Errorf("catalog has %d entries for %d programs", len(aliases), len(paths))
	}
	fc, err := faribuild.ResolveCompiler(compiler, false)
	if err != nil {
		return err
	}
	tmp, err := os.MkdirTemp("", "nectere-model-guides-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	if err := os.Mkdir(filepath.Join(tmp, "rules"), 0700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(tmp, "go.mod"), []byte("module guides\n\ngo 1.26.0\n"), 0600); err != nil {
		return err
	}
	var run strings.Builder
	run.WriteString(`package main
import("encoding/json";"os";"guides/rules";"fmt")
func main(){
 var cases []struct{Role,Tier string; ReadOnly bool ` + "`json:\"read_only\"`" + `}
 if err:=json.NewDecoder(os.Stdin).Decode(&cases);err!=nil{panic(err)}
 enc:=json.NewEncoder(os.Stdout)
 for _,w:=range cases{
`)
	bundle := policy.Bundle{Schema: policy.Schema, Guides: make(map[string]policy.Guide)}
	var ids []string
	for i, path := range paths {
		id := strings.TrimSuffix(filepath.Base(path), ".fari")
		if _, ok := aliases[id]; !ok || !policy.ValidID(id) {
			return fmt.Errorf("invalid or unlisted guide %q", id)
		}
		ids = append(ids, id)
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		sort.Strings(aliases[id])
		bundle.Guides[id] = policy.Guide{Aliases: aliases[id], Digest: policy.Digest(string(src)), Source: string(src), Rules: map[string]policy.Rule{}}
		fn := fmt.Sprintf("G%d", i)
		code, err := faribuild.Generate(fc, faribuild.ResolvedTarget{Target: faribuild.Target{Package: "rules", Func: fn}, SourcePath: path, DisplaySrc: path})
		if err != nil {
			return err
		}
		if err = os.WriteFile(filepath.Join(tmp, "rules", fn+".go"), code, 0600); err != nil {
			return err
		}
		fmt.Fprintf(&run, `{ r,err:=rules.%[1]sAssignment(rules.%[1]sAssignmentInput{Role:w.Role,Tier:w.Tier,ReadOnly:w.ReadOnly})
        if err!=nil{panic(fmt.Errorf("%[2]s: %%w",err))}
        if err:=enc.Encode([3]string{r.Ruling,r.Value,r.Reason});err!=nil{panic(err)} }
`, fn, id)
	}
	run.WriteString("}}\n")
	if err := os.WriteFile(filepath.Join(tmp, "main.go"), []byte(run.String()), 0600); err != nil {
		return err
	}
	cases := policy.Cases()
	inputs, _ := json.Marshal(cases)
	cmd := exec.Command("go", "run", "-mod=readonly", ".")
	cmd.Dir = tmp
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off")
	cmd.Stdin = bytes.NewReader(inputs)
	cmd.Stderr = os.Stderr
	data, err := cmd.Output()
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	for _, w := range cases {
		for _, id := range ids {
			var r [3]string
			if err = dec.Decode(&r); err != nil {
				return err
			}
			var rule policy.Rule
			switch r[0] {
			case "grant":
				rule.Score, err = strconv.Atoi(r[1])
				if err != nil {
					return fmt.Errorf("%s: score %q is not a number", id, r[1])
				}
				rule.Brief = r[2]
			case "deny":
				rule.Deny = r[2]
			default:
				return fmt.Errorf("%s: %s must grant or deny", id, w.Key())
			}
			bundle.Guides[id].Rules[w.Key()] = rule
		}
	}
	for _, g := range bundle.Guides {
		for _, w := range cases {
			if w.Tier != "" {
				continue
			}
			prefix := w.Key()
			rule := g.Rules[prefix]
			if slices.ContainsFunc(policy.Tiers, func(t string) bool { return g.Rules[prefix+t] != rule }) {
				continue
			}
			for _, t := range policy.Tiers {
				delete(g.Rules, prefix+t)
			}
			g.Rules[prefix+"*"] = rule
		}
	}
	if _, err = bundle.Index(); err != nil {
		return err
	}
	encoded, err := json.MarshalIndent(bundle, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	prev, err := os.ReadFile(out)
	if bytes.Equal(prev, encoded) {
		return nil
	}
	if check {
		return fmt.Errorf("stale %s, regenerate model guides", out)
	}
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	tmpFile, err := os.CreateTemp(filepath.Dir(out), ".bundle-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmpFile.Name())
	_, err = tmpFile.Write(encoded)
	closeErr := tmpFile.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(tmpFile.Name(), out)
}

// A source checkout builds without a compiler as long as the bundled source
// and all aliases match. Full check mode always recompiles every outcome.
func current(dir, out string) bool {
	var bundle policy.Bundle
	data, err := os.ReadFile(out)
	if err != nil || json.Unmarshal(data, &bundle) != nil {
		return false
	}
	if _, err := bundle.Index(); err != nil {
		return false
	}
	var aliases map[string][]string
	data, err = os.ReadFile(filepath.Join(dir, "catalog.json"))
	if err != nil || json.Unmarshal(data, &aliases) != nil || len(aliases) != len(bundle.Guides) {
		return false
	}
	paths, err := filepath.Glob(filepath.Join(dir, "*.fari"))
	if err != nil || len(paths) != len(aliases) {
		return false
	}
	for id, g := range bundle.Guides {
		names, ok := aliases[id]
		sort.Strings(names)
		if !ok || !slices.Equal(names, g.Aliases) {
			return false
		}
		src, err := os.ReadFile(filepath.Join(dir, id+".fari"))
		if err != nil || string(src) != g.Source {
			return false
		}
	}
	return true
}
