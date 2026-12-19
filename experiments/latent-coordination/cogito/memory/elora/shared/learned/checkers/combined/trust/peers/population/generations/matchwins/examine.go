//go:build ignore

package main

import (
	"fmt"
	"math/rand/v2"
	"os"
)

func learner(l *league, g int) contender {
	dir := winDir(g)
	var t trialLog
	read(dir+"/selection.json", &t)
	require(t.Gen == g && t.Winner == fileHash(dir+"/teachers.ftm"))
	return contender{nets: loadHeads(g), prior: decodeLessons(dir, &l.champ.router, g)}
}
func randomDraft(l *league) *library {
	rng := rand.New(rand.NewPCG(8131, 613))
	var log trialLog
	read(winDir(10)+"/selection.json", &log)
	old := decodeLessons(winDir(9), &l.champ.router, -1)
	fresh := decodeLessons(winDir(10)+"/challengers", &l.champ.router, 10)
	var entries packet
	for k, row := range log.Choices {
		mask := make([]bool, len(row))
		for i, c := range row {
			mask[i] = c.Advance
		}
		rng.Shuffle(len(row), func(i, j int) { mask[i], mask[j] = mask[j], mask[i] })
		entries[k] = make(map[int]linearRule)
		for i, c := range row {
			if mask[i] {
				entries[k][c.New] = fresh.entries[k][c.New]
			} else {
				entries[k][c.Old] = old.entries[k][c.Old]
			}
		}
	}
	writePacket("random", entries)
	return decodeLessons("random", &l.champ.router, 10)
}
func evaluateBatch(l *league, dir, arm string, seed uint64, level int, c contender) []logRow {
	var schedule []fixture
	for i := range 6 {
		schedule = append(schedule, fixture{name: arm, level: level, student: c, dir: dir, seed: seed + uint64(i)})
	}
	var rows []logRow
	wins := 0
	for _, s := range l.playSeries(schedule, nil) {
		rows = append(rows, s.Row)
		wins += s.Row.Wins
	}
	fmt.Println(dir, arm, seed, wins)
	return rows
}
func runPanels(gpu *gpu, b book) {
	l := newLeague(gpu, b)
	first, last := learner(l, 1), learner(l, 10)
	controls := map[string]contender{
		"previous": {nets: l.original, prior: decodeLessons("lessons", &l.champ.router, 0)},
		"g1":       first, "g10": last,
		"alone":   {nets: last.nets},
		"founder": {nets: last.nets, prior: decodeLessons("lessons", &l.champ.router, -1)},
		"draft":   {nets: last.nets, prior: decodeLessons(winDir(10)+"/draft", &l.champ.router, 10)},
		"random":  {nets: last.nets, prior: randomDraft(l)},
	}
	arms := []string{"g10", "g1", "previous", "alone", "founder", "draft", "random"}
	for tier, dir := range []string{"fixed", "champion"} {
		must(os.MkdirAll(dir+"/results", 0700))
		var all []logRow
		for i := range 3 {
			for j := range arms {
				arm := arms[(i+j)%len(arms)]
				rows := evaluateBatch(l, dir, arm, uint64(1400001+tier*10000+6*i), 9*tier, controls[arm])
				all = append(all, rows...)
			}
		}
		dump(dir+"/results/batches.json", all)
	}
}
func diagnostics(gpu *gpu, b book) {
	l := newLeague(gpu, b)
	must(os.MkdirAll("diagnostics/results", 0700))
	var rows []logRow
	for g := 1; g <= 10; g++ {
		results := evaluateBatch(l, "diagnostics", fmt.Sprintf("g%d", g), 1420001, 0, learner(l, g))
		rows = append(rows, results...)
	}
	dump("diagnostics/results/batches.json", rows)
}
func init() {
	commands["panels"] = func() { useGPU(runPanels) }
	commands["diagnostics"] = func() { useGPU(diagnostics) }
}
