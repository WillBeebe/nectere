// Command projectiongen regenerates or verifies the snapshot policy declared in
// fari.gen.json via internal/faribuild.
package main

import (
	"flag"
	"io"
	"log"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func manifestPath() string {
	sub := filepath.Join("projectiongen", faribuild.ManifestName)
	if _, err := os.Stat(sub); err == nil {
		return sub
	}
	return faribuild.ManifestName
}

func main() {
	log.SetFlags(0)
	auto := flag.Bool("auto", false, "verify the committed Source SHA256 digest when faric is unavailable")
	check := flag.Bool("check", false, "verify generated output without writing files")
	faric := flag.String("faric", "", "explicit faric executable path (overrides FARIC and PATH)")
	verbose := flag.Bool("v", false, "print verification or generation status")
	flag.Parse()

	var out io.Writer
	if *verbose {
		out = os.Stdout
	}
	_, err := faribuild.SyncManifest(manifestPath(), faribuild.Options{
		Faric: *faric,
		Auto:  *auto,
		Check: *check,
		Out:   out,
	})
	if err != nil {
		log.Fatal(err)
	}
}
