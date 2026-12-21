// Command seed warms a new isolated trial from one local population.
// Only observations and digests survive. Run before starting the daemon.
package main

import (
	"cmp"
	"context"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	_ "modernc.org/sqlite"
	"os"
	"path/filepath"
	"slices"
)

func main() {
	if len(os.Args) != 3 || os.Args[1] == "" || os.Args[2] == "" {
		fmt.Fprintln(os.Stderr, "usage: seed SOURCE_SWARMS NEW_DATA_DIR")
		os.Exit(2)
	}
	rows, err := swarm.ReadMemoriaHistory(context.Background(), os.Args[1])
	if err != nil || len(rows) == 0 {
		fmt.Fprintln(os.Stderr, "no readable roots")
		os.Exit(1)
	}
	slices.SortFunc(rows, func(x, y *swarm.SwarmSnapshot) int {
		if d := x.UpdatedAt.Compare(y.UpdatedAt); d != 0 {
			return d
		}
		return cmp.Compare(x.SwarmID, y.SwarmID)
	})
	target := filepath.Join(os.Args[2], "memoria", experience.Room)
	if err = os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		panic(err)
	}
	tmp, err := os.MkdirTemp(filepath.Dir(target), ".seed-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmp)
	store := experience.NewStore(tmp)
	var n int
	for _, r := range rows {
		events := swarm.MemoriaEvents(r)
		if err = store.Learn(r.SwarmID, events); err != nil {
			panic(err)
		}
		n += len(events)
	}
	model, err := store.Pin("offline-trial-seed-check")
	if err != nil {
		panic(err)
	}
	fmt.Printf("tasks=%d published=%d\n", n, model.Forecast(0, 0).Samples)
	for i := range 3 {
		for j := range 3 {
			f := model.Forecast(i, j)
			fmt.Printf("scope=%d deps=%d n=%d p_long=%.3f\n", i, j, f.Evidence, f.Probabilities[2])
		}
	}
	if _, err = os.Lstat(target); !os.IsNotExist(err) {
		panic("target already exists")
	}
	if err = os.Rename(tmp, target); err != nil {
		panic(err)
	}
}
