// Command render refreshes the standalone lab's data after a replay.
// Run from the corrections directory with go run ./render.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
)

func render(page, data []byte) ([]byte, error) {
	const tag = `<script type="application/json" id="cases">`
	before, rest, found := bytes.Cut(page, []byte(tag))
	if !found {
		return nil, errors.New("missing cases script")
	}
	_, after, found := bytes.Cut(rest, []byte("</script>"))
	if !found {
		return nil, errors.New("missing cases script terminator")
	}
	// Validate the input and escape HTML delimiters, including </script>.
	encoded, err := json.Marshal(json.RawMessage(data))
	if err != nil {
		return nil, err
	}
	return bytes.Join([][]byte{before, []byte(tag + "\n"), encoded, []byte("\n</script>"), after}, nil), nil
}

func main() {
	page, err := os.ReadFile("graph-lab.html")
	if err != nil {
		panic(err)
	}
	data, err := os.ReadFile("results.json")
	if err != nil {
		panic(err)
	}
	lab, err := render(page, data)
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile("graph-lab.html", lab, 0644); err != nil {
		panic(err)
	}
	fmt.Println("Refreshed graph-lab.html from results.json")
}
