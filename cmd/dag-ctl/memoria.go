package main

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

func runMemoriaTrial(args []string, stdout io.Writer) error {
	flags := newExpFlagSet("exp memoria-trial", "Usage: dag-ctl exp memoria-trial --data-dir DIR", stdout)
	dir := flags.String("data-dir", "", "local daemon data directory")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *dir == "" {
		return errors.New("exp memoria-trial requires --data-dir")
	}
	if info, err := os.Stat(*dir); err != nil || !info.IsDir() {
		return errors.New("exp memoria-trial needs an existing directory")
	}
	report, err := experience.NewStore(filepath.Join(*dir, "memoria", experience.Room)).Report(time.Now())
	if err != nil {
		return err
	}
	return json.NewEncoder(stdout).Encode(report)
}

// Read-only. Keep the originator's pin even if a publisher advances current.
func runExpMemoria(args []string, stdout io.Writer) error {
	flags := newExpFlagSet("exp memoria", "Usage: dag-ctl exp memoria --dir DIR --room ROOM --version SHA256 --history ABC", stdout)
	dir := flags.String("dir", "", "root directory of local Memoria rooms")
	room := flags.String("room", "", "population to query")
	version := flags.String("version", "", "pinned snapshot digest")
	history := flags.String("history", "", "two to six symbols from ABC")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *dir == "" || *room == "" || *version == "" {
		return errors.New("exp memoria requires --dir, --room, --version and --history")
	}
	n := len(*history)
	if n < 2 || n > 6 || strings.Trim(*history, "ABC") != "" {
		return errors.New("exp memoria requires a history of two to six symbols from ABC")
	}
	root, err := os.OpenRoot(*dir)
	if err != nil {
		return err
	}
	defer root.Close()
	bank, err := memoria.Open(root.FS(), *room, *version)
	if err != nil {
		return err
	}
	forecast, err := bank.Query(int((*history)[n-2]-'A'), int((*history)[n-1]-'A'))
	if err != nil {
		return err
	}
	return json.NewEncoder(stdout).Encode(forecast)
}
