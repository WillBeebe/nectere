// Freeze the nine decisions per game before opening any evaluation logs.
package main

import (
	"encoding/json"
	"flag"
	"log"
	"os"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/memory/elora/shared/learned/transfer/imagination/replay"
)

func main() {
	refit := flag.Bool("refit", false, "rebuild the training rooms before selecting branches")
	verify := flag.Bool("verify", false, "refit, verify and print the paired report")
	logs := flag.String("logs", "", "directory of fresh uncompressed simulator logs")
	flag.Parse()
	if flag.NArg() != 1 || (*logs != "" && !*verify && !*refit) {
		log.Fatal("usage: reader [-refit|-verify] [-logs DIR] EVIDENCE")
	}
	dir := flag.Arg(0)
	enc := json.NewEncoder(os.Stdout)
	if *verify {
		report, err := replay.Verify(dir, replay.Logs(*logs))
		if err != nil {
			log.Fatal(err)
		}
		enc.SetIndent("", "  ")
		if err := enc.Encode(report); err != nil {
			log.Fatal(err)
		}
		return
	}
	actions, err := replay.Decisions(dir, replay.Logs(*logs), *refit)
	if err != nil {
		log.Fatal(err)
	}
	if err := enc.Encode(actions); err != nil {
		log.Fatal(err)
	}
}
