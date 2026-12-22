package main

import (
	"context"
	"errors"
	"io"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
)

func runMemoriaRecall(args []string, input io.Reader, output io.Writer) error {
	flags := newExpFlagSet("exp memoria-recall", "Usage: dag-ctl exp memoria-recall --reader PATH --snapshot PATH --scope SCOPE [--list]", output)
	reader := flags.String("reader", "", "explicit path to the local Memoria reader executable")
	snapshot := flags.String("snapshot", "", "Memoria snapshot file")
	scope := flags.String("scope", "", "one authorized memory scope")
	list := flags.Bool("list", false, "print the available room names and exit")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *reader == "" || filepath.Base(*reader) == *reader || *snapshot == "" || !memread.ValidScope(*scope) {
		return errors.New("exp memoria-recall requires a reader path, snapshot and valid scope")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, *reader, "--snapshot", *snapshot, "--scope", *scope)
	return exchangeMemoria(ctx, cmd, *scope, *list, input, output)
}

func exchangeMemoria(ctx context.Context, cmd *exec.Cmd, scope string, list bool, input io.Reader, output io.Writer) error {
	failed := errors.New("exp memoria-recall could not run the local reader")
	to, err := cmd.StdinPipe()
	if err != nil {
		return failed
	}
	defer to.Close()
	from, err := cmd.StdoutPipe()
	if err != nil {
		return failed
	}
	defer from.Close()
	// Reader stderr may contain private paths, questions or passages.
	if err := cmd.Start(); err != nil {
		return failed
	}
	client, err := memread.Dial(ctx, scope, from, to)
	// Bootstrap is complete. All requests now travel over Comlink.
	to.Close()
	from.Close()
	if err == nil {
		err = client.Serve(ctx, list, input, output)
		if closeErr := client.Close(); err == nil {
			err = closeErr
		}
	}
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return errors.New("exp memoria-recall rejected request or reader call")
	}
	if err := cmd.Wait(); err != nil {
		return failed
	}
	return nil
}
