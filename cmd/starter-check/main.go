// Command starter-check validates Starter Memoria bundle integrity,
// provenance, compatibility environment, and Contract E freshness milestones
// in report or release mode.
package main

import (
	"crypto/ed25519"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

func runCLI(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("starter-check", flag.ContinueOnError)
	fs.SetOutput(stderr)

	mode := fs.String("mode", modeReport, "Check mode: report or release")
	jsonOut := fs.Bool("json", false, "Emit structured JSON report to stdout")
	bundlePath := fs.String("bundle", "", "Optional path to a starter bundle JSON file (default: embedded bundle)")
	pinSHA256 := fs.String("pin-sha256", "", "Optional comma-separated 64-char hex SHA-256 digest pin(s)")
	trustPubkey := fs.String("trust-pubkey", "", "Optional comma-separated 64-char hex Ed25519 public key(s)")
	keyID := fs.String("key-id", "", "Optional signer key_id associated with --trust-pubkey")
	maxAge := fs.Duration("max-age", 0, "Optional max-age override (0 uses DefaultMaxAge; negative disables max-age in report mode only)")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(stderr, "starter-check: unexpected positional arguments")
		return 2
	}

	switch *mode {
	case modeReport, modeRelease:
	default:
		fmt.Fprintf(stderr, "starter-check: unsupported --mode %q (expected report or release)\n", *mode)
		return 2
	}

	if *mode == modeRelease && *maxAge < 0 {
		fmt.Fprintln(stderr, "starter-check: disabling --max-age is not permitted in release mode")
		return 2
	}

	opts := checkOptions{
		Mode:          *mode,
		MaxAge:        *maxAge,
		MaxAgeDisable: *maxAge < 0,
		Clock:         func() time.Time { return time.Now().UTC() },
	}

	if pins, err := parseHexList(*pinSHA256); err != nil {
		fmt.Fprintf(stderr, "starter-check: invalid --pin-sha256: %v\n", err)
		return 2
	} else if len(pins) > 0 {
		opts.Trust.PinnedDigests = pins
	}

	if pubHexes, err := parseHexList(*trustPubkey); err != nil {
		fmt.Fprintf(stderr, "starter-check: invalid --trust-pubkey: %v\n", err)
		return 2
	} else if len(pubHexes) > 0 {
		trimKeyID := sanitizeBoundedToken(strings.TrimSpace(*keyID), 64, false)
		for _, hexKey := range pubHexes {
			pub, pErr := parsePublicKeyHex(hexKey)
			if pErr != nil {
				fmt.Fprintf(stderr, "starter-check: invalid --trust-pubkey: %v\n", pErr)
				return 2
			}
			opts.Trust.TrustedPublicKeys = append(opts.Trust.TrustedPublicKeys, pub)
			if trimKeyID != "" {
				if opts.Trust.TrustedKeys == nil {
					opts.Trust.TrustedKeys = make(map[string]ed25519.PublicKey)
				}
				opts.Trust.TrustedKeys[trimKeyID] = pub
			}
		}
	}

	if strings.TrimSpace(*bundlePath) != "" {
		raw, err := readBoundedRegularFile(strings.TrimSpace(*bundlePath))
		if err != nil {
			fmt.Fprintf(stderr, "starter-check: %v\n", err)
			return 1
		}
		opts.RawBytes = raw
	}

	rep := evaluateStarter(opts)
	if *jsonOut {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(rep); err != nil {
			fmt.Fprintf(stderr, "starter-check: encode report: %v\n", err)
			return 1
		}
	} else {
		fmt.Fprint(stdout, formatTextReport(rep))
	}

	if !rep.OK {
		return 1
	}
	return 0
}

func main() {
	os.Exit(runCLI(os.Args[1:], os.Stdout, os.Stderr))
}
