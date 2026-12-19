//go:build ignore

// A packet is a single immutable FARI indexed timeline, ordered by observation.
package main

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/WillBeebe/fari/wire/timeline"
)

func parse(path string) ([]timeline.Event, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var rows []timeline.Event
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		key, value, ok := strings.Cut(sc.Text(), "\t")
		k, e1 := strconv.ParseUint(key, 10, 64)
		v, e2 := strconv.ParseUint(value, 10, 64)
		if !ok || e1 != nil || e2 != nil || v == 0 {
			return nil, fmt.Errorf("invalid key or value on line %d", len(rows)+1)
		}
		if len(rows) >= timeline.MaxBlockV1 {
			return nil, errors.New("too many observations in packet")
		}
		rows = append(rows, timeline.Event{Observation: k, Decision: v, Confidence: 1})
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(rows, func(a, b timeline.Event) int {
		if a.Observation < b.Observation {
			return -1
		}
		if a.Observation > b.Observation {
			return 1
		}
		return 0
	})
	for i := range rows {
		if i > 0 && rows[i-1].Observation == rows[i].Observation {
			return nil, fmt.Errorf("duplicate key %d", rows[i].Observation)
		}
		rows[i].Time = uint64(i + 1)
	}
	return rows, nil
}

func run() error {
	args := os.Args[1:]
	write := len(args) == 3 && args[0] == "write"
	if !write && !(len(args) == 2 && args[0] == "read") {
		return errors.New("usage: wire write DIR entries.tsv | wire read DIR")
	}
	store := timeline.Store{Dir: args[1], Seat: "teachers"}
	var expected []timeline.Event
	var head timeline.Head
	if write {
		rows, err := parse(args[2])
		if err != nil {
			return err
		}
		expected = rows
		head, err = store.AppendIndexedV1("", rows, 32)
		if err != nil {
			return err
		}
	}
	w, err := store.Window(timeline.MaxIndexRows)
	if err != nil {
		return err
	}
	if w.Head.Blocks != 1 || w.Head.Events > uint64(timeline.MaxBlockV1) {
		return errors.New("expected a single FARI block in teachers.ftm")
	}
	got, err := w.Recent(timeline.MaxIndexRows)
	if err != nil {
		return err
	}
	if uint64(len(got)) != w.Head.Events || (write && (head != w.Head || !slices.Equal(got, expected))) {
		return errors.New("FARI round-trip mismatch")
	}
	for i, e := range got {
		if e.Decision == 0 || e.Time != uint64(i+1) || e.Confidence != 1 || (i > 0 && got[i-1].Observation >= e.Observation) {
			return fmt.Errorf("invalid event %d", i+1)
		}
		row, ok, err := w.Latest(e.Observation)
		if err != nil {
			return err
		}
		if !ok || row != e {
			return fmt.Errorf("index mismatch for key %d", e.Observation)
		}
	}
	if write {
		return nil
	}
	out := bufio.NewWriter(os.Stdout)
	for _, e := range got {
		if _, err := fmt.Fprintf(out, "%d\t%d\n", e.Observation, e.Decision); err != nil {
			return err
		}
	}
	return out.Flush()
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
