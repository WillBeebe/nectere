package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
)

func TestExpMemoriaRecallFlags(t *testing.T) {
	var out bytes.Buffer
	if err := runExp([]string{"memoria-recall", "--help"}, &out, jevDeps{}); !errors.Is(err, flag.ErrHelp) || !strings.Contains(out.String(), "--reader") {
		t.Fatal(err, out.String())
	}
	for _, args := range [][]string{
		{},
		{"--snapshot", "snapshot", "--scope", "project"},
		{"--reader", "on-path", "--snapshot", "snapshot", "--scope", "project"},
		{"--reader", "./unused", "--snapshot", "snapshot", "--scope", "../project"},
		{"--reader", "./unused", "--snapshot", "snapshot", "--scope", "project", "other"},
	} {
		out.Reset()
		err := runExp(append([]string{"memoria-recall"}, args...), &out, jevDeps{})
		if err == nil || !strings.Contains(err.Error(), "requires") || out.Len() != 0 {
			t.Fatal(err, out.String())
		}
	}
}

func TestMemoriaReaderProcess(t *testing.T) {
	for _, mode := range []string{"read", "list", "foreign"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMemoriaReaderHelper$")
			cmd.Env = append(os.Environ(), "DAG_CTL_MEMORIA_TEST_READER="+mode)
			var out bytes.Buffer
			in := strings.NewReader(`{"question":"Question","rooms":["first"],"limit":1}` + "\n")
			err := exchangeMemoria(ctx, cmd, "project", mode == "list", in, &out)
			if cmd.ProcessState == nil {
				t.Fatal("child not reaped")
			}
			if mode == "foreign" {
				if err == nil || out.Len() != 0 || strings.Contains(err.Error(), "private") {
					t.Fatal("foreign hit disclosed")
				}
				return
			}
			want := `{"hits":[{"id":"A","text":"Result"}],"candidates":1}` + "\n"
			if mode == "list" {
				want = `["first","second"]` + "\n"
			}
			if err != nil || out.String() != want {
				t.Fatal(err, out.String())
			}
		})
	}
}

// Invoked in a separate process with independent Comlink identities.
func TestMemoriaReaderHelper(t *testing.T) {
	mode := os.Getenv("DAG_CTL_MEMORIA_TEST_READER")
	if mode == "" {
		return
	}
	fmt.Fprintln(os.Stderr, "private")
	grant := memread.Grant{Scope: "project", Version: 1, Rooms: []memread.Room{
		{Name: "first", IDs: []string{"A"}}, {Name: "second", IDs: []string{"B"}},
	}}
	err := memread.Answer(t.Context(), os.Stdin, os.Stdout, grant, func(req memread.Request) ([]memread.Hit, error) {
		if mode == "list" || len(req.IDs) != 1 || req.IDs[0] != "A" || req.Question != "Question" || req.Limit != 1 {
			return nil, errors.New("unexpected request")
		}
		if mode == "foreign" {
			return []memread.Hit{{ID: "B", Text: "private"}}, nil
		}
		return []memread.Hit{{ID: "A", Text: "Result"}}, nil
	})
	if err != nil {
		os.Exit(3)
	}
	os.Exit(0)
}
