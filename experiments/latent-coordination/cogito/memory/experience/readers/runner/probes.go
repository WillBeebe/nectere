package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/memory/experience/readers/evidence"
)

// This panel predates the reader comparison. Reuse the same extended cases
// and sandboxed judge, without sending results to workers or changing scores.
const panelHash = "8c59a0b3ac950de7718793a546e38a409d411c9ab0ac55193fbcff1c19a25960"

func readFile(path string) []byte {
	b, err := os.ReadFile(path)
	check(err)
	return b
}

func passed(path string) bool {
	var grade struct{ Pass *bool }
	required(path, &grade)
	require(grade.Pass != nil, "missing verdict")
	return *grade.Pass
}

func panel(assignments []assignment, stage bool) {
	var rows []row
	var details []evidence.Detail
	required("rows.json", &rows)
	required("details.json", &details)
	require(len(rows) == 100 && len(assignments) == 100 && len(details) == 100, "expected full cohort")
	const dest = "../supp"
	hash := fmt.Sprintf("%x", sha256.Sum256(readFile(dest+"/cases.json")))
	require(hash == panelHash, "unexpected supplemental suite")
	var results []evidence.Probes
	for i, a := range assignments {
		r, d := rows[i], details[i]
		require(a.Arm == r.Arm && r.Arm == d.Arm && a.Pair == r.Pair && r.Pair == d.Pair && r.Verified, "verify primary trial first")
		item := evidence.Probes{Pair: r.Pair, Arm: r.Arm}
		dir := fmt.Sprintf("trials/%03d", i+1)
		if stage {
			check(os.MkdirAll(filepath.Join(dest, dir), 0700))
		}
		for g := 1; g <= d.RepairRetries+1; g++ {
			base := fmt.Sprintf("%s/%d", dir, g)
			if _, err := os.Stat(base + ".score"); os.IsNotExist(err) && !r.Completed && g == d.RepairRetries+1 {
				continue
			}
			copyBase := filepath.Join(dest, base)
			src := readFile(base + ".go.txt")
			if stage {
				f, err := os.OpenFile(copyBase+".go.txt", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
				check(err)
				_, err = f.Write(src)
				check(err)
				check(f.Close())
				continue
			}
			require(bytes.Equal(src, readFile(copyBase+".go.txt")), "probe artifact changed")
			p, q := passed(base+".score"), passed(copyBase+".score")
			require(p || !q, "original failure disappeared")
			if r.Completed && g == d.RepairRetries+1 {
				require(p, "accepted repair failed primary suite")
			}
			item.Primary = append(item.Primary, p)
			item.Extended = append(item.Extended, q)
		}
		results = append(results, item)
	}
	if !stage {
		write("secondary.json", results)
	}
}
