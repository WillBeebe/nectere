// Run this file from Fari's wire module. The checked-in vector lets Nectere
// test both readers without a Fari checkout or a local module replacement.
package main

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/WillBeebe/fari/wire/fari5"
	"github.com/WillBeebe/fari/wire/file"
	"github.com/WillBeebe/nexum/v3/nex"
)

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func main() {
	source := must(os.ReadFile("../examples/fari5/timing.fari"))
	program := must(fari5.Compile(source, "timing.fari")).Explain()
	// Public, deterministic test material. Never use this identity for releases.
	seed := sha256.Sum256([]byte("synthetic Fari aggregate fixture signing"))
	enc := sha256.Sum256([]byte("synthetic Fari aggregate fixture encryption"))
	id := nex.Identity{Signing: ed25519.NewKeyFromSeed(seed[:]), Encryption: enc[:]}
	pub := must(id.Public())
	const report = `{"fixture":"timing","synthetic":true,"trials":2,"answers":1,"abstentions":1}`
	options := file.SignOptions{
		ContentKind:  "attestation",
		CreatedAtUTC: time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC),
		Labels: map[string]string{
			"program_sha256":   program.SourceDigest,
			"interface_sha256": program.InterfaceDigest,
			"report_sha256":    fmt.Sprintf("%x", sha256.Sum256([]byte(report))),
		},
	}
	embedded := must(file.Sign(id, []byte(report), options))
	options.Detached = true
	detached := must(file.Sign(id, []byte(report), options))
	fmt.Fprintf(os.Stderr, "signer %s\n%v\n", pub.ID(), options.Labels)
	raw := must(json.MarshalIndent(map[string]any{
		"signer": pub, "report": report, "embedded": embedded, "detached": detached,
	}, "", "  "))
	fmt.Println(string(raw))
}
