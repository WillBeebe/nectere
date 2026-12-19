//go:build ignore

package main

import (
	"fmt"
	"os"
)

type school struct {
	Generation, Level     int
	Inherited, Checkpoint string
	Batches               []logRow
	Decisions             [games]int
}

func winDir(g int) string {
	if g == 0 {
		return "lessons"
	}
	return fmt.Sprintf("school/g%02d", g)
}
func startSeed(g int) uint64 { return uint64(1100000 + 1000*g) }
func fitGeneration(l *league, g int) {
	dir := winDir(g)
	old := winDir(g - 1)
	must(os.MkdirAll(dir, 0700))
	log := school{Generation: g, Level: g - 1, Inherited: fileHash(old + "/teachers.ftm")}
	cfg := contender{prior: decodeLessons(old, &l.champ.router, -1)}
	data := new(bankData)
	for i := range games {
		data[i] = make([]sample, 0, 3500)
	}
	for phase := range 2 {
		for j := 0; j < 96; j += 6 {
			var batch []fixture
			for x := range 6 {
				index := phase*96 + j + x
				f := fixture{name: "self", student: cfg, level: g - 1, self: true, seed: startSeed(g) + uint64(index+1), explore: 65}
				if phase == 1 {
					f.explore = 45
				}
				if index >= 128 {
					f.self = false
					f.name = "ladder"
				}
				batch = append(batch, f)
			}
			for _, s := range l.playSeries(batch, data) {
				log.Batches = append(log.Batches, s.Row)
			}
			if (j+6)%24 == 0 {
				fmt.Println("trained games per head", g, phase*96+j+6, log.Batches[len(log.Batches)-1].MS)
			}
		}
		nets := new(population)
		chunks(games, func(id int) {
			require(len(data[id]) > 0)
			log.Decisions[id] = len(data[id])
			nets[id] = fitHead(data[id], uint64(2100000+g*2000+phase*1000+id))
		})
		cfg.nets = nets
	}
	dump(dir+"/heads.json.gz", cfg.nets)
	log.Checkpoint = fileHash(dir + "/heads.json.gz")
	dump(dir+"/fit.json", log)
	fmt.Println("frozen", g, log.Checkpoint)
}
func init() {
	commands["first"] = func() { useGPU(func(g *gpu, b book) { fitGeneration(newLeague(g, b), 1) }) }
}
