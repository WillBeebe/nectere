// Command schedgen compiles Fari scheduling descriptions for the MCP build.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"go/format"
	"log"
	"maps"
	"os"
	"os/exec"

	"github.com/WillBeebe/nectere/internal/faribuild"
	"github.com/WillBeebe/nectere/internal/mcp/internal/schedtext"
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
	defaultCompiler, _ := exec.LookPath("faric")
	faric := flag.String("faric", defaultCompiler, "faric executable (empty uses only the static subset)")
	flag.Parse()
	data, err := generate(source, *faric)
	if err != nil {
		log.Fatal(err)
	}
	if err := faribuild.Publish(output, data); err != nil {
		log.Fatal(err)
	}
}
