// Command nectere-guides inspects model guides and replays signed settlements.
// It has no provider access and never updates the running scheduler.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	name := flag.String("model", "", "model ID or alias to evaluate")
	role := flag.String("role", "implement", "implement, design, plan, review or research")
	tier := flag.String("tier", "", "trivial, standard, complex or critical")
	read := flag.Bool("read-only", false, "this task cannot write")
	evidence := flag.String("evidence", "", "local swarm or evidence directory to replay")
	pin := flag.String("coordinator", "", "require this Nexum public ID on every observation")
	candidate := flag.String("candidate", "", "evaluate a candidate bundle on top of installed guides")
	propose := flag.String("propose", "", "create a new Fari source directory with proposed score changes")
	flag.Parse()
	if flag.NArg() != 0 {
		return errors.New("unexpected arguments, see -help")
	}
	if err := modelguide.Err(); err != nil {
		return err
	}
	c := modelguide.Active()
	if *candidate != "" {
		data, err := os.ReadFile(*candidate)
		if err != nil {
			return err
		}
		c, err = c.WithOverlay(data)
		if err != nil {
			return err
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if *evidence == "" {
		if *pin != "" || *propose != "" {
			return errors.New("-coordinator and -propose require -evidence")
		}
		if *name == "" {
			return enc.Encode(c.IDs())
		}
		work := modelguide.Work{Role: *role, Tier: *tier, ReadOnly: *read}
		if !work.Valid() {
			return errors.New("invalid role or tier")
		}
		return enc.Encode(c.Evaluate(*name, work))
	}
	if *name != "" {
		return errors.New("choose either -model or -evidence")
	}
	rows, err := c.Replay(*evidence, *pin)
	if err != nil {
		return err
	}
	if err := enc.Encode(rows); err != nil {
		return err
	}
	if *propose != "" {
		src := map[string]string{}
		aliases := map[string][]string{}
		for _, id := range c.IDs() {
			if id == "default" {
				continue
			}
			text, err := c.Proposal(id, rows)
			if err != nil {
				return err
			}
			if text != "" {
				src[id] = text
				_, aliases[id] = c.Source(id)
			}
		}
		if len(src) == 0 {
			fmt.Fprintln(os.Stderr, "No change meets the evidence threshold.")
			return nil
		}
		if err := os.Mkdir(*propose, 0700); err != nil {
			return err
		}
		for id, data := range src {
			if err := os.WriteFile(filepath.Join(*propose, id+".fari"), []byte(data), 0600); err != nil {
				return err
			}
		}
		catalog, err := json.MarshalIndent(aliases, "", "  ")
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(*propose, "catalog.json"), append(catalog, '\n'), 0600)
	}
	return nil
}
