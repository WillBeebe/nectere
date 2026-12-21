// Command nectere-tapers inspects Fari 2 model taper profiles, replays signed
// taper observations, exports editable `.fari` files, and verifies or rolls
// back the hash-chained runtime overlay history. It needs no provider access.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	model := flag.String("model", "", "model ID or alias to evaluate")
	direction := flag.String("direction", "down", "down or up")
	category := flag.String("category", "model_tier", "thinking_effort or model_tier")
	ctxTokens := flag.Int64("ctx-tokens", 64000, "live prompt context tokens (binned automatically)")
	cacheCold := flag.Bool("cache-cold", false, "treat KV cache as already cold/expired")
	remaining := flag.Int("remaining-calls", 6, "expected remaining model calls after switch")
	pair := flag.String("pair", "", "directional pair from->to for learned KV-cache lookup")
	evidence := flag.String("evidence", "", "local swarm or evidence directory to replay")
	pin := flag.String("coordinator", "", "require this Nexum public ID on every observation")
	candidate := flag.String("candidate", "", "evaluate a candidate bundle on top of installed tapers")
	propose := flag.String("propose", "", "write proposed Fari 2 overlay source files into this directory")
	exportDir := flag.String("export-fari", "", "export the active catalog's `.fari` sources and catalog.json into this directory")
	overlayPath := flag.String("overlay", "", "overlay bundle path (defaults to NECTERE_MODEL_TAPERS or ~/.config/nectere/model-tapers/bundle.json)")
	history := flag.Bool("history", false, "print and verify the hash-chained overlay snapshot history")
	rollback := flag.Uint64("rollback", 0, "roll back the overlay to this snapshot seq (requires -do-rollback)")
	doRollback := flag.Bool("do-rollback", false, "execute overlay rollback to -rollback seq (0 = previous snapshot)")
	flag.Parse()
	if flag.NArg() != 0 {
		return errors.New("unexpected arguments, see -help")
	}
	if err := modeltaper.Err(); err != nil {
		return err
	}
	ovPath := strings.TrimSpace(*overlayPath)
	if ovPath == "" {
		ovPath = modeltaper.DefaultPath()
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")

	if *history {
		entries, err := modeltaper.VerifyHistory(ovPath)
		if err != nil {
			return err
		}
		return enc.Encode(map[string]any{"overlay": ovPath, "verified": true, "entries": entries})
	}
	if *doRollback {
		entry, _, err := modeltaper.RollbackOverlay(ovPath, *rollback, "nectere-tapers", fmt.Sprintf("cli rollback to seq %d", *rollback))
		if err != nil {
			return err
		}
		return enc.Encode(entry)
	}

	c := modeltaper.Active()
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
	if *exportDir != "" {
		if err := modeltaper.ExportFariDir(*exportDir, c.Bundle()); err != nil {
			return err
		}
		return enc.Encode(map[string]any{"exported": *exportDir, "count": len(c.IDs())})
	}
	if *pair != "" {
		from, to, ok := strings.Cut(*pair, "->")
		if !ok {
			return errors.New("-pair must be formatted as from->to")
		}
		status, reason, found := c.PairKV(from, to)
		return enc.Encode(map[string]any{"pair": policy.NormalizePair(from, to), "status": status, "reason": reason, "found": found})
	}
	if *evidence == "" {
		if *pin != "" || *propose != "" {
			return errors.New("-coordinator and -propose require -evidence")
		}
		if *model == "" {
			return enc.Encode(c.IDs())
		}
		st := policy.State{
			Direction:    strings.TrimSpace(*direction),
			Category:     strings.TrimSpace(*category),
			ContextBin:   policy.BinContext(*ctxTokens),
			CacheState:   policy.BinCacheState(*cacheCold),
			RemainingBin: policy.BinRemaining(*remaining),
		}
		if !st.Valid() {
			return errors.New("invalid direction or category")
		}
		return enc.Encode(map[string]any{
			"advice": c.Evaluate(*model, st),
			"params": c.ParamsFor(*model),
		})
	}
	if *model != "" {
		return errors.New("choose either -model or -evidence")
	}
	rows, pairs, err := c.ReplayDir(*evidence, *pin)
	if err != nil {
		return err
	}
	var obs []modeltaper.Observation
	_ = modeltaper.WalkEvidence(*evidence, *pin, func(o modeltaper.Observation) error {
		obs = append(obs, o)
		return nil
	})
	ps := c.Propose(obs, modeltaper.MinimumSamples, modeltaper.MinimumKVSamples)
	if err := enc.Encode(map[string]any{"rules": rows, "pairs": pairs, "proposals": ps}); err != nil {
		return err
	}
	if *propose != "" {
		if !ps.HasChanges() {
			fmt.Fprintln(os.Stderr, "No taper change meets the evidence threshold.")
			return nil
		}
		existing, _, err := modeltaper.LoadOverlayBundle(ovPath)
		if err != nil {
			return err
		}
		ov, changed, err := c.BuildOverlay(existing, ps)
		if err != nil {
			return err
		}
		if len(changed) == 0 {
			fmt.Fprintln(os.Stderr, "No taper change differed from active overlay.")
			return nil
		}
		return modeltaper.ExportFariDir(*propose, ov)
	}
	return nil
}
