// Command schedgen compiles Fari scheduling descriptions for the MCP build.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"go/format"
	"log"
	"maps"
	"os"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nectere/v2/internal/mcp/internal/schedtext"
)

const source = "internal/mcp/node_sched_desc.fari"
const output = "dist/.fari/node_sched_desc.go"

func generate(file, faric string) ([]byte, error) {
	src, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	values, err := schedtext.Parse(string(src))
	if err != nil {
		return nil, err
	}
	if faric != "" {
		plans, err := faribuild.Plans(faric, file, []string{""})
		if err != nil {
			return nil, err
		}
		if !maps.Equal(values, plans[0]) {
			return nil, fmt.Errorf("%s: static evaluation and faric disagree", file)
		}
		values = plans[0]
	}
	var b bytes.Buffer
	b.WriteString("package mcp\n\n// Shared tool-schema descriptions for node-label scheduling (see docs/NODE_SCHEDULING.md).\nconst (\n")
	for _, name := range schedtext.Names {
		fmt.Fprintf(&b, "%s = %q\n", name, values[name])
	}
	b.WriteString(")\n")
	return format.Source(b.Bytes())
}

func main() {
	log.SetFlags(0)
	faricFlag := flag.String("faric", "", "explicit faric executable (overrides FARIC and PATH; when absent uses static subset)")
	check := flag.Bool("check", false, "verify existing overlay output matches generated source without writing")
	flag.Parse()

	compilerPath, err := faribuild.ResolveCompiler(*faricFlag, true)
	if err != nil {
		if !errors.Is(err, faribuild.ErrCompilerNotFound) {
			log.Fatal(err)
		}
		compilerPath = ""
	}
	data, err := generate(source, compilerPath)
	if err != nil {
		log.Fatal(err)
	}
	if *check {
		current, err := os.ReadFile(output)
		if err != nil {
			log.Fatal(err)
		}
		if !bytes.Equal(current, data) {
			log.Fatalf("%s is out of date for %s; run make generate-fari", output, source)
		}
		return
	}
	if _, err := faribuild.PublishIfChanged(output, data); err != nil {
		log.Fatal(err)
	}
}
