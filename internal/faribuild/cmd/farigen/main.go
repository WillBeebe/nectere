// Command farigen discovers fari.gen.json and <name>.fari.gen.json manifests
// and regenerates or verifies their declared generated artifacts.
package main

import (
	"flag"
	"io"
	"log"
	"os"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func main() {
	log.SetFlags(0)
	log.SetPrefix("farigen: ")

	auto := flag.Bool("auto", false, "verify committed Source SHA256 digests when faric is unavailable")
	build := flag.Bool("build", false, "build cmd/faric into a temp dir from -fari-wire when faric is unavailable")
	check := flag.Bool("check", false, "verify outputs without writing files")
	faric := flag.String("faric", "", "explicit faric executable path (overrides FARIC and PATH)")
	wireDir := flag.String("fari-wire", "", "explicit fari/wire checkout path when -build is enabled")
	manifest := flag.String("manifest", "", "process one specific fari.gen.json manifest instead of walking directories")
	verbose := flag.Bool("v", false, "print per-target status")
	flag.Parse()

	var out io.Writer
	if *verbose {
		out = os.Stdout
	}
	opts := faribuild.Options{
		Faric:         *faric,
		WireDir:       *wireDir,
		BuildCompiler: *build,
		Auto:          *auto,
		Check:         *check,
		Out:           out,
	}

	var err error
	if *manifest != "" {
		_, err = faribuild.SyncManifest(*manifest, opts)
	} else {
		roots := flag.Args()
		if len(roots) == 0 {
			roots = []string{"."}
		}
		_, err = faribuild.SyncTree(roots, opts)
	}
	if err != nil {
		log.Fatal(err)
	}
}
