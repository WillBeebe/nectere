// Command tapergen evaluates each Fari 2 model taper program over the complete
// 96-state input space, scalar parameter table, and declared pair_kv table.
// Only the portable bundle JSON is shipped. The scheduler never invokes faric.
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
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

func main() {
	dir := flag.String("dir", "internal/modeltaper/tapers", "source directory containing catalog.json")
	out := flag.String("out", "internal/modeltaper/bundle.json", "portable output")
	faric := flag.String("faric", "", "path to faric")
	check := flag.Bool("check", false, "verify existing output without writing")
	auto := flag.Bool("auto", false, "compile only when local source or alias catalog changed")
	flag.Parse()
	if *dir != "internal/modeltaper/tapers" && *out == "internal/modeltaper/bundle.json" {
		log.Fatal("set -out for a separate taper collection")
	}
	if *auto && !*check && current(*dir, *out) {
		return
	}
	if err := generate(*dir, *out, *faric, *check); err != nil {
		log.Fatal(err)
	}
}

var pairLiteralRe = regexp.MustCompile(`"([a-z0-9][a-z0-9._-]{0,95}->[a-z0-9][a-z0-9._-]{0,95})"\s*->`)

func extractDeclaredPairs(src string) []string {
	idx := strings.Index(src, "decision pair_kv")
	if idx < 0 {
		return nil
	}
	block := src[idx:]
	matches := pairLiteralRe.FindAllStringSubmatch(block, -1)
	seen := make(map[string]struct{}, len(matches))
	var out []string
	for _, m := range matches {
		if _, ok := seen[m[1]]; ok {
			continue
		}
		seen[m[1]] = struct{}{}
		out = append(out, m[1])
	}
	sort.Strings(out)
	return out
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
	sort.Strings(paths)
	if len(aliases) != len(paths) {
		return fmt.Errorf("catalog has %d entries for %d programs", len(aliases), len(paths))
	}
	fc, err := faribuild.ResolveCompiler(compiler, false)
	if err != nil {
		return err
	}
	tmp, err := os.MkdirTemp("", "nectere-model-tapers-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	if err := os.Mkdir(filepath.Join(tmp, "rules"), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(tmp, "go.mod"), []byte("module tapers\n\ngo 1.26.0\n"), 0o600); err != nil {
		return err
	}

	type progInfo struct {
		id    string
		fn    string
		src   string
		pairs []string
	}
	var progs []progInfo
	for i, p := range paths {
		id := strings.TrimSuffix(filepath.Base(p), ".fari")
		if _, ok := aliases[id]; !ok || !policy.ValidID(id) {
			return fmt.Errorf("invalid or unlisted taper %q", id)
		}
		srcBytes, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		fn := fmt.Sprintf("T%d", i)
		code, err := faribuild.Generate(fc, faribuild.ResolvedTarget{
			Target:     faribuild.Target{Package: "rules", Func: fn},
			SourcePath: p,
			DisplaySrc: p,
		})
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(tmp, "rules", fn+".go"), code, 0o600); err != nil {
			return err
		}
		progs = append(progs, progInfo{
			id:    id,
			fn:    fn,
			src:   string(srcBytes),
			pairs: extractDeclaredPairs(string(srcBytes)),
		})
	}

	var run strings.Builder
	run.WriteString(`package main
import("encoding/json";"fmt";"os";"tapers/rules")
type payload struct{
	Cases []struct {
		D string ` + "`json:\"direction\"`" + `
		C string ` + "`json:\"category\"`" + `
		X string ` + "`json:\"ctx_bin\"`" + `
		K string ` + "`json:\"cache_state\"`" + `
		R string ` + "`json:\"remaining_bin\"`" + `
	} ` + "`json:\"cases\"`" + `
	ParamKeys         []string ` + "`json:\"param_keys\"`" + `
	OptionalParamKeys []string ` + "`json:\"optional_param_keys\"`" + `
}
func main(){
	var in payload
	if err:=json.NewDecoder(os.Stdin).Decode(&in); err!=nil { panic(err) }
	enc:=json.NewEncoder(os.Stdout)
`)
	for _, pr := range progs {
		fmt.Fprintf(&run, `
	for _, s := range in.Cases {
		r, err := rules.%[1]sTaper(rules.%[1]sTaperInput{Direction:s.D, Category:s.C, CtxBin:s.X, CacheState:s.K, RemainingBin:s.R})
		if err != nil { panic(fmt.Errorf("%[2]s taper: %%w", err)) }
		if err := enc.Encode([3]string{r.Ruling, r.Value, r.Reason}); err != nil { panic(err) }
	}
	for _, k := range in.ParamKeys {
		r, err := rules.%[1]sParam(rules.%[1]sParamInput{Key:k})
		if err != nil { panic(fmt.Errorf("%[2]s param %%s: %%w", k, err)) }
		if err := enc.Encode([3]string{r.Ruling, r.Value, r.Reason}); err != nil { panic(err) }
	}
	for _, k := range in.OptionalParamKeys {
		r, err := rules.%[1]sParam(rules.%[1]sParamInput{Key:k})
		if err != nil { panic(fmt.Errorf("%[2]s opt_param %%s: %%w", k, err)) }
		if err := enc.Encode([3]string{r.Ruling, r.Value, r.Reason}); err != nil { panic(err) }
	}
`, pr.fn, pr.id)
		for _, pair := range pr.pairs {
			fmt.Fprintf(&run, `
	{
		r, err := rules.%[1]sPairKv(rules.%[1]sPairKvInput{Pair:%[3]s})
		if err != nil { panic(fmt.Errorf("%[2]s pair_kv: %%w", err)) }
		if err := enc.Encode([3]string{r.Ruling, r.Value, r.Reason}); err != nil { panic(err) }
	}
`, pr.fn, pr.id, strconv.Quote(pair))
		}
	}
	run.WriteString("}\n")
	if err := os.WriteFile(filepath.Join(tmp, "main.go"), []byte(run.String()), 0o600); err != nil {
		return err
	}

	cases := policy.Cases()
	reqBytes, err := json.Marshal(struct {
		Cases             []policy.State `json:"cases"`
		ParamKeys         []string       `json:"param_keys"`
		OptionalParamKeys []string       `json:"optional_param_keys"`
	}{cases, policy.ParamKeys, policy.OptionalParamKeys})
	if err != nil {
		return err
	}
	cmd := exec.Command("go", "run", "-mod=readonly", ".")
	cmd.Dir = tmp
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off")
	cmd.Stdin = bytes.NewReader(reqBytes)
	cmd.Stderr = os.Stderr
	outBytes, err := cmd.Output()
	if err != nil {
		return err
	}

	dec := json.NewDecoder(bytes.NewReader(outBytes))
	bundle := policy.Bundle{Schema: policy.Schema, Tapers: make(map[string]policy.Taper, len(progs))}
	for _, pr := range progs {
		exact := make(map[string]policy.Rule, len(cases))
		for _, s := range cases {
			var r [3]string
			if err := dec.Decode(&r); err != nil {
				return err
			}
			var rule policy.Rule
			switch r[0] {
			case "grant":
				rule = policy.Rule{Action: r[1], Reason: r[2]}
			case "deny":
				rule = policy.Rule{Deny: r[2]}
			default:
				return fmt.Errorf("%s: %s must grant or deny", pr.id, s.Key())
			}
			if !rule.Valid() {
				return fmt.Errorf("%s: invalid rule for %s: %+v", pr.id, s.Key(), rule)
			}
			exact[s.Key()] = rule
		}
		params := policy.DefaultParams()
		for _, k := range policy.ParamKeys {
			var r [3]string
			if err := dec.Decode(&r); err != nil {
				return err
			}
			if r[0] != "grant" {
				return fmt.Errorf("%s: param %q must be granted", pr.id, k)
			}
			if err := params.Set(k, r[1]); err != nil {
				return fmt.Errorf("%s: %w", pr.id, err)
			}
		}
		for _, k := range policy.OptionalParamKeys {
			var r [3]string
			if err := dec.Decode(&r); err != nil {
				return err
			}
			if r[0] == "grant" {
				if err := params.Set(k, r[1]); err != nil {
					return fmt.Errorf("%s: %w", pr.id, err)
				}
			}
		}
		var pairs map[string]policy.PairRule
		if len(pr.pairs) > 0 {
			pairs = make(map[string]policy.PairRule, len(pr.pairs))
			for _, pair := range pr.pairs {
				var r [3]string
				if err := dec.Decode(&r); err != nil {
					return err
				}
				if r[0] != "grant" {
					return fmt.Errorf("%s: pair_kv %q must be granted", pr.id, pair)
				}
				prRule := policy.PairRule{Status: policy.KVStatus(r[1]), Reason: r[2]}
				if !prRule.Valid() {
					return fmt.Errorf("%s: invalid pair_kv %q: %+v", pr.id, pair, prRule)
				}
				pairs[pair] = prRule
			}
		}
		names := make([]string, len(aliases[pr.id]))
		copy(names, aliases[pr.id])
		sort.Strings(names)
		bundle.Tapers[pr.id] = policy.Taper{
			Aliases: names,
			Digest:  policy.Digest(pr.src),
			Source:  pr.src,
			Rules:   policy.CompactRules(exact),
			Pairs:   pairs,
			Params:  params,
		}
	}
	if _, err := bundle.Index(); err != nil {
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
		return fmt.Errorf("stale %s, regenerate model tapers", out)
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
	if err := os.Chmod(tmpFile.Name(), 0o644); err != nil {
		return err
	}
	return os.Rename(tmpFile.Name(), out)
}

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
	if err != nil || json.Unmarshal(data, &aliases) != nil || len(aliases) != len(bundle.Tapers) {
		return false
	}
	paths, err := filepath.Glob(filepath.Join(dir, "*.fari"))
	if err != nil || len(paths) != len(aliases) {
		return false
	}
	for id, t := range bundle.Tapers {
		rawAliases, ok := aliases[id]
		if !ok {
			return false
		}
		names := append([]string(nil), rawAliases...)
		sort.Strings(names)
		if !slices.Equal(names, t.Aliases) {
			return false
		}
		src, err := os.ReadFile(filepath.Join(dir, id+".fari"))
		if err != nil || string(src) != t.Source {
			return false
		}
	}
	return true
}
