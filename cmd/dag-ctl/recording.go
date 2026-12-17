package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"path/filepath"

	"github.com/WillBeebe/nectere/internal/recordpolicy"
)

func cmdRecording(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("dag-ctl recording", flag.ContinueOnError)
	fs.SetOutput(out)
	id := fs.String("swarm", "", "swarm ID to authorize on this machine")
	key := fs.String("key-out", "", "new recording key file in an existing owner-controlled directory outside the workspace")
	instructions := fs.Bool("instructions", false, "allow exact instruction payloads")
	private := fs.Bool("private", false, "allow private exchanges between local participants with their permission")
	off := fs.Bool("off", false, "disable capture and keep the key and history")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *id == "" {
		return errors.New("use dag-ctl recording --swarm ID with --off or --key-out PATH and at least one scope")
	}
	if *off {
		if *key != "" || *instructions || *private {
			return errors.New("--off cannot be combined with --key-out, --instructions or --private")
		}
		path, err := recordpolicy.Disable(*id)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "Recording disabled in %s\nTo allow capture again, change 'input enabled false' to 'input enabled true' in that file.\n", path)
		return nil
	}
	if *key == "" || !*instructions && !*private {
		return errors.New("choose --instructions, --private or both and specify a new --key-out PATH")
	}
	keyPath, err := filepath.Abs(*key)
	if err != nil {
		return err
	}
	path, err := recordpolicy.Create(*id, keyPath, *instructions, *private)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Created Fari policy %s\nCreated private recording key %s\n", path, keyPath)
	fmt.Fprintln(out, "Keep the key private. Open Replay in the local dashboard and select the key file to start recording.")
	fmt.Fprintln(out, "Record only with permission. Anyone who can hear the audio can recover its contents.")
	return nil
}
