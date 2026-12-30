package main

import (
	"context"
	"io"
	"net/http"
	"os"

	"github.com/WillBeebe/nectere/v2/voicecli"
)

func runTimingFile(ctx context.Context, hc *http.Client, base, swarmID, token, task, path string) error {
	return voicecli.RunTimingFile(ctx, hc, base, swarmID, token, task, path, os.Stdin, os.Stdout)
}

type timingClient struct {
	http  *http.Client
	path  string
	token string
}

func (c timingClient) run(ctx context.Context, task string, in io.Reader, out io.Writer) error {
	return voicecli.RunTimingEndpoint(ctx, c.http, c.path, c.token, task, in, out)
}
