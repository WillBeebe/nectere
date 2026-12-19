// Compile only self-contained submissions under a separate, restricted process.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Case struct {
	ID, Tests, Broken, Correct string
	Imports                    []string
}
type Result struct {
	Pass bool
	Why  string
}

func check(e error) {
	if e != nil {
		panic(e)
	}
}
func code(c Case, s string) (string, error) {
	s = strings.TrimSpace(s)
	for _, tag := range []string{"~~~go", "```go", "```"} {
		if strings.HasPrefix(s, tag) && strings.HasSuffix(s, tag[:3]) {
			s = strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(s, tag), tag[:3]))
			break
		}
	}
	if len(s) > 16384 || strings.Contains(s, "//go:") || strings.Contains(s, "//line") || strings.Contains(s, "/*line") {
		return "", fmt.Errorf("submit only the requested Go declarations")
	}
	declarations := func(x string) (string, error) {
		f, e := parser.ParseFile(token.NewFileSet(), "repair.go", "package repair\n"+x, 0)
		if e != nil {
			return "", e
		}
		var names []string
		for _, d := range f.Decls {
			switch v := d.(type) {
			case *ast.FuncDecl:
				if v.Name.Name == "init" || v.Body == nil {
					return "", fmt.Errorf("unexpected function")
				}
				names = append(names, v.Name.Name)
			case *ast.GenDecl:
				if v.Tok == token.IMPORT {
					return "", fmt.Errorf("imports are supplied")
				}
				names = append(names, v.Tok.String())
			}
		}
		return strings.Join(names, ","), nil
	}
	want, e := declarations(c.Broken)
	if e != nil {
		return "", e
	}
	got, e := declarations(s)
	if e != nil {
		return "", e
	}
	if got != want {
		return "", fmt.Errorf("preserve exactly the original declaration names and order")
	}
	var b strings.Builder
	b.WriteString("package repair\nimport (\n\"testing\"\n")
	for _, v := range c.Imports {
		switch v {
		case "cmp", "fmt", "math", "net/url", "path/filepath", "slices", "sort", "strconv", "strings", "time", "unicode/utf8", "encoding/json", "maps", "path", "unicode", "bytes", "regexp", "errors", "math/bits", "encoding/hex":
			b.WriteString(strconv.Quote(v) + "\n")
		default:
			return "", fmt.Errorf("unrecognized fixture import %s", v)
		}
	}
	return b.String() + ")\n" + s + "\n" + c.Tests + "\n", nil
}
func score(c Case, s string) Result {
	src, e := code(c, s)
	if e != nil {
		return Result{false, e.Error()}
	}
	tmp, e := os.MkdirTemp("", "go-repair-")
	check(e)
	defer os.RemoveAll(tmp)
	check(os.WriteFile(filepath.Join(tmp, "repair_test.go"), []byte(src), 0600))
	ctx, cancel := context.WithTimeout(context.Background(), 22*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-vet=off", "-timeout=3s", "-count=1", "repair_test.go")
	cmd.Dir = tmp
	cmd.Env = []string{"GOPROXY=off", "GOTOOLCHAIN=local", "GOSUMDB=off", "GOWORK=off", "CGO_ENABLED=0", "GOMAXPROCS=2", "GOMEMLIMIT=128MiB", "HOME=" + tmp, "PATH=" + os.Getenv("PATH"), "GOCACHE=" + os.Getenv("GOCACHE")}
	b, e := cmd.CombinedOutput()
	if ctx.Err() != nil {
		panic("compiler deadline")
	}
	if e == nil {
		return Result{true, "passed"}
	}
	if !strings.Contains(string(b), "repair_test.go") && !strings.Contains(string(b), "FAIL: TestRepair") {
		panic(fmt.Sprintf("unexpected compiler failure %.280s", b))
	}
	return Result{false, fmt.Sprintf("Please correct the code and resubmit all declarations. Regression suite: %.360s", strings.ReplaceAll(string(b), tmp, "."))}
}
func main() {
	var cases []Case
	b, e := os.ReadFile("cases.json")
	check(e)
	check(json.Unmarshal(b, &cases))
	if len(os.Args) == 2 && os.Args[1] == "preflight" {
		for _, c := range cases {
			if r := score(c, c.Correct); !r.Pass {
				panic(c.ID + r.Why)
			}
			if r := score(c, c.Broken); r.Pass || !strings.Contains(r.Why, "FAIL: TestRepair") {
				panic(c.ID + r.Why)
			}
		}
		fmt.Println("validated", len(cases))
		return
	}
	lo, e := strconv.Atoi(os.Args[1])
	check(e)
	hi, e := strconv.Atoi(os.Args[2])
	check(e)
	for time.Now().Before(deadline) {
		var wg sync.WaitGroup
		for n := lo; n <= hi; n++ {
			paths, e := filepath.Glob(fmt.Sprintf("trials/%03d/*.go.txt", n))
			check(e)
			for _, p := range paths {
				out := strings.TrimSuffix(p, ".go.txt") + ".score"
				if _, e := os.Stat(out); e == nil {
					continue
				}
				wg.Go(func() {
					b, e := os.ReadFile(p)
					check(e)
					r := score(cases[(n-1)/2], string(b))
					data, e := json.Marshal(r)
					check(e)
					check(os.WriteFile(out+".tmp", data, 0600))
					check(os.Rename(out+".tmp", out))
					fmt.Println(p, r.Pass)
				})
			}
		}
		wg.Wait()
		if _, e := os.Stat("stop-judge"); e == nil {
			return
		}
		time.Sleep(230 * time.Millisecond)
	}
}

var deadline = time.Now().Add(55 * time.Minute)
