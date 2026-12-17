// Command farigen discovers fari.gen.json and <name>.fari.gen.json manifests
// and regenerates or verifies their declared *_gen.go Go libraries.
package main

import (
	"flag"
	"io"
	"log"
	"os"

	"github.com/WillBeebe/nectere/internal/faribuild"
)

func main() {
	log.SetFlags(0)
	log.SetPrefix("farigen: ")

	auto := flag.Bool("auto", false, "verify committed Source SHA256 digests when faric is unavailable")
	check := flag.Bool("check", false, "verify outputs without writing files")
	faric := flag.String("faric", "", "explicit faric executable path (overrides FARIC and PATH)")
	manifest := flag.String("manifest", "", "process one specific fari.gen.json manifest instead of walking directories")
	verbose := flag.Bool("v", false, "print per-target status")
	flag.Parse()

	var out io.Writer
	if *verbose {
		out = os.Stdout
	}
	opts := faribuild.Options{
		Faric: *faric,
		Auto:  *auto,
		Check: *check,
		Out:   out,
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
