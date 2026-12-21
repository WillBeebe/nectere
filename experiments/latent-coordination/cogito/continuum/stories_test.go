package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
)

type report struct {
	Parser          string   `json:"parser"`
	Stories         int      `json:"stories"`
	AbstainedBefore int      `json:"abstained_before_transfer"`
	Composed        int      `json:"correct_after_reopen"`
	Passed          int      `json:"passed_all_stages"`
	Failures        []string `json:"failures"`
}

func (p *report) story(t *testing.T, item, box, holder string) string {
	dir := t.TempDir()
	db, err := open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	session := "before"
	turn := func(mind, phrase string) page {
		p, err := db.run(command{Session: session, Mind: mind, Action: "turn", Text: phrase})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	lesson := turn("atlas", "My "+item+" is in the "+box+".")
	if lesson.Reply.Op != "save" || len(lesson.Facts) != 1 {
		return "encode item"
	}
	if turn("atlas", "My journal is under the pillow.").Reply.Op != "save" {
		return "encode private fact"
	}
	if turn("lumen", holder+" has the "+box+".").Reply.Op != "save" {
		return "encode holder"
	}
	if turn("lumen", holder+" is at the station.").Reply.Op != "save" {
		return "encode place"
	}
	q := "Where is my " + item + "?"
	if turn("lumen", q).Reply.Op != "unknown" {
		return "before transfer"
	}
	p.AbstainedBefore++
	sent, err := db.run(command{Session: session, Mind: "atlas", Action: "teach", ID: lesson.Facts[0].ID})
	if err != nil || sent.Receipt == nil || sent.Receipt.Root == "" {
		return "delivery"
	}
	db, err = open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	session = "after"
	check := func(place string) bool {
		got := turn("lumen", q)
		fs := got.Reply.Evidence
		return got.Model == p.Parser && got.Reply.Op == "where" && len(got.Facts) == 3 && len(fs) == 3 && fs[0].Subject == item && fs[0].Object == box && fs[0].From == "atlas" && fs[0].Proof == sent.Receipt.Root && fs[1].Subject == box && fs[1].Verb == "with" && fs[1].Object == holder && fs[1].From == "" && fs[2].Subject == holder && fs[2].Object == place && fs[2].From == "" && strings.Contains(got.Reply.Answer, place)
	}
	if !check("station") {
		return "compose after reopen"
	}
	p.Composed++
	if turn("lumen", "Where is my journal?").Reply.Op != "unknown" {
		return "unrelated memory"
	}
	trial := turn("lumen", "If I moved the "+box+" to the studio, where would my "+item+" be?")
	if trial.Reply.Op != "imagine" || !strings.Contains(trial.Reply.Answer, "studio") || !check("station") {
		return "simulation"
	}
	if turn("lumen", "Actually, "+holder+" is at the library.").Reply.Op != "save" || !check("library") {
		return "correction"
	}
	return ""
}
func TestIndependentStories(t *testing.T) {
	r := report{Parser: meaning.Fingerprint(), Failures: []string{}}
	for i, item := range []string{"passport", "compass", "notebook", "umbrella", "necklace", "thermometer", "flute", "hairbrush", "calculator", "charger"} {
		for j, box := range []string{"green backpack", "silver case", "amber pouch", "canvas tote", "red suitcase", "violet satchel", "striped rucksack", "yellow pack", "orange duffel", "black trunk"} {
			holder := []string{"Mara", "Dev", "Luis", "Nina", "Petra"}[(i+j)%5]
			r.Stories++
			if stage := r.story(t, item, box, holder); stage != "" {
				r.Failures = append(r.Failures, fmt.Sprintf("%s / %s / %s: %s", item, box, holder, stage))
			} else {
				r.Passed++
			}
		}
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	b = append(b, '\n')
	t.Log(string(b))
	if path := os.Getenv("CONTINUUM_REPORT"); path != "" {
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.Write(b); err != nil {
			t.Fatal(err)
		}
		if err = f.Close(); err != nil {
			t.Fatal(err)
		}
		return
	}
	pinned, err := os.ReadFile("stories.json")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(pinned, b) {
		t.Fatal("results differ from frozen regression panel")
	}
}
