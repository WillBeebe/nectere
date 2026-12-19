package main

import (
	"bytes"
	"os"
	"testing"
)

func TestLabMatchesReplay(t *testing.T) {
	page, err := os.ReadFile("../graph-lab.html")
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile("../results.json")
	if err != nil {
		t.Fatal(err)
	}
	want, err := render(page, data)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(page, want) {
		t.Error("lab is stale. Run go run ./render from the corrections directory")
	}
}

func TestScriptBoundary(t *testing.T) {
	page := []byte(`<script type="application/json" id="cases"></script>`)
	lab, err := render(page, []byte(`{"goal":"</script><script>alert('oops')</script>"}`))
	if err != nil || bytes.Count(lab, []byte("</script>")) != 1 {
		t.Errorf("embedded data escaped its script element: %s (%v)", lab, err)
	}
	if _, err := render(page, []byte("{")); err == nil {
		t.Error("accepted incomplete results")
	}
}
