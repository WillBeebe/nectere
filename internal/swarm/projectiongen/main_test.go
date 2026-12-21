package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestProjectionLibrary(t *testing.T) {
	targets, err := faribuild.LoadManifest(faribuild.ManifestName)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 1 {
		t.Fatalf("expected 1 declared target, got %d", len(targets))
	}
	target := targets[0]
	src, err := os.ReadFile(target.SourcePath)
	if err != nil {
		t.Fatal(err)
	}
	current, err := os.ReadFile(target.OutputPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := faribuild.CheckGenerated(target.Package, src, current); err != nil {
		t.Fatal(err)
	}
	if faribuild.CheckGenerated(target.Package, append(src, '\n'), current) == nil ||
		faribuild.CheckGenerated(target.Package, src, current[1:]) == nil ||
		faribuild.CheckGenerated(target.Package, src, nil) == nil {
		t.Fatal("accepted stale source, invalid compiler header or missing output")
	}

	t.Run("native", func(t *testing.T) {
		faric, err := faribuild.ResolveCompiler("", true)
		if errors.Is(err, faribuild.ErrCompilerNotFound) {
			t.Skip("faric unavailable")
		}
		if err != nil {
			t.Fatal(err)
		}
		got, err := faribuild.Generate(faric, target)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, current) {
			t.Fatal("checked-in snapshot policy differs from faric go output")
		}

		// Compare the linked function to a full Fari conversation for each
		// combination of writer capability, opt-in and full replacement.
		var inputs [][]uint16
		var words []string
		for _, writer := range []uint16{1, 8} {
			for _, optIn := range []uint16{3, 10} {
				for _, all := range []uint16{5, 12} {
					inputs = append(inputs, []uint16{writer, optIn, all})
					words = append(words, fmt.Sprintf("<%02d><%02d><%02d>", writer, optIn, all))
				}
			}
		}
		plans, err := faribuild.Plans(faric, target.SourcePath, words)
		if err != nil {
			t.Fatal(err)
		}
		for i, input := range inputs {
			want := plans[i]["snapshot"]
			if len(plans[i]) != 1 || (want != "rows" && want != "full") {
				t.Fatalf("%s: invalid snapshot plan %v", words[i], plans[i])
			}
			got, err := swarm.DirtySnapshotChoice(input)
			if err != nil || got != want {
				t.Errorf("%s: library returned %q, %v, want %q", words[i], got, err, want)
			}
		}
	})
}
