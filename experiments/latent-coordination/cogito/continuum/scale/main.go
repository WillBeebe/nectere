package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
)

func verify(dir string, names ...string) map[string]int {
	results := map[string]int{}
	if len(names) == 0 {
		names = []string{"small", "large"}
	}
	for _, name := range names {
		e := loadEngine(dir, name)
		results[name] = e.parity(dir + "/" + name + ".parity.json")
		fmt.Fprintln(os.Stderr, name, e.model.Parameters(), "parameters,", results[name], "CUDA/Go checks passed")
	}
	return results
}

func main() {
	dir := flag.String("dir", "checkpoints", "training and checkpoint directory")
	model := flag.String("model", "large", "baseline, small, large or billion")
	task := flag.String("task", "verify", "parallel-load, parallel-time, parallel-score, parallel-paths, reconsider-score, reconsider-prepare, experience-routes, experience-score, experience-prepare, prepare, verify, score, serve, predict, billion-inputs, billion-verify, billion-local, billion-score or billion-report")
	port := flag.Int("port", 8180, "loopback comparison port")
	flag.Parse()
	switch *task {
	case "parallel-load":
		loadPanel(*dir)
	case "parallel-time":
		timePanel(*dir)
	case "parallel-score":
		parallelStudy(*dir)
	case "parallel-paths":
		laneStudy(*dir)
	case "reconsider-score":
		reviewStudy(*dir)
	case "reconsider-prepare":
		reviewPrepare(*dir)
	case "experience-routes":
		routeStudy(*dir)
	case "experience-score":
		scoreExperience(*dir)
	case "experience-prepare":
		prepareExperience(*dir)
	case "billion-report":
		billionReport(*dir)
	case "billion-local":
		billionLocal(*dir)
	case "billion-score":
		scoreBillion(*dir)
		copyLimits(*dir)
	case "billion-inputs":
		billionInputs(*dir)
	case "billion-verify":
		verify(*dir, "billion")
	case "serve":
		serve(*dir, *port)
	case "prepare":
		must(os.MkdirAll(*dir, 0755))
		prepare(*dir)
	case "verify":
		verify(*dir)
	case "score":
		paths := flag.Args()
		if len(paths) == 0 {
			paths = []string{"asr.jsonl", "kokoro.jsonl"}
		}
		score(*dir, paths)
	case "predict":
		var e engine
		if *model != "baseline" {
			if *model != "small" && *model != "large" && *model != "billion" {
				panic("unknown model")
			}
			e = loadEngine(*dir, *model)
		}
		for _, text := range flag.Args() {
			f, ok := e.predict(text)
			must(json.NewEncoder(os.Stdout).Encode(map[string]any{"proposal": f, "preview": ok}))
		}
	default:
		flag.Usage()
		os.Exit(2)
	}
}
