package extcheck

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// Helper checks a previously authenticated executable descriptor. Stage the
// exact signed bytes so the CLI checks and the managed launch use one binary.
func Helper(ctx context.Context, pluginRoot string, desc swarm.AgentDescriptor, witness bool) error {
	if !desc.ExtensionHelper || desc.CommandSpec == nil || desc.ExtensionWitness != witness {
		return errors.New("expected a verified executable descriptor matching the declared capability")
	}
	return withFixture(ctx, &desc, func(f *fixture) error {
		root := filepath.Join(filepath.Dir(f.dir), "plugin")
		cmd := desc.CommandSpec.EffectiveCommand()
		if err := stageBinary(pluginRoot, root, cmd, desc.ExtensionSHA256); err != nil {
			return err
		}
		closeServer, err := f.loopback()
		if err != nil {
			return err
		}
		defer closeServer()
		if err := f.manager.EnableExecutableRuntime(root); err != nil {
			return err
		}
		d, _ := f.manager.AgentRegistry().Get(desc.Name)
		if witness && d.DefaultRole != swarm.RoleVerifier {
			return errors.New("managed witnesses require the verifier role")
		}
		member, err := f.spawn(ctx, "candidate", d.DefaultRole, d.Name)
		if err != nil {
			return err
		}
		env, ok := f.manager.ExecAuthEnvelope(f.initial.SwarmID, member.Name)
		if !ok || member.Transport != swarm.TransportExec || env.PublicID != member.PublicID {
			return errors.New("missing member-scoped executable identity")
		}
		call := func(token string) bool {
			args := map[string]any{"swarm_id": env.SwarmID, activeconv.CallerExecTokenField: token}
			return !f.mcp.Execute(ctx, "nex_swarm_status", args).IsError
		}
		if !call(env.ExecToken) || call(env.ExecToken+".invalid") {
			return errors.New("exec identity verification failed")
		}
		if err := checkCLI(ctx, filepath.Join(root, cmd), f.dir, d.Name, env, witness); err != nil {
			return err
		}
		if !witness {
			return nil
		}
		worker, err := f.spawn(ctx, "worker", swarm.RoleWorker, "")
		if err != nil {
			return err
		}
		if err := f.task(ctx, "match", worker, member, false); err != nil {
			return err
		}
		return f.task(ctx, "mismatch", worker, member, true)
	})
}

func stageBinary(src, dst, cmd, digest string) error {
	if !filepath.IsLocal(cmd) || filepath.Dir(cmd) != "bin" || filepath.Clean(cmd) != cmd {
		return errors.New("helper must be packaged under bin")
	}
	root, err := os.OpenRoot(src)
	if err != nil {
		return err
	}
	defer root.Close()
	if bin, err := root.Lstat("bin"); err != nil || !bin.IsDir() {
		return errors.New("expected a regular bin directory")
	}
	info, err := root.Lstat(cmd)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		return errors.New("expected an executable file")
	}
	in, err := root.Open(cmd)
	if err != nil {
		return err
	}
	defer in.Close()
	if opened, err := in.Stat(); err != nil || !os.SameFile(info, opened) {
		return errors.New("helper changed while staging")
	}
	if err := os.MkdirAll(filepath.Join(dst, "bin"), 0700); err != nil {
		return err
	}
	out, err := os.OpenFile(filepath.Join(dst, cmd), os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0500)
	if err != nil {
		return err
	}
	h := sha256.New()
	_, err = io.Copy(io.MultiWriter(out, h), io.LimitReader(in, info.Size()+1))
	if err := errors.Join(err, out.Close()); err != nil {
		return err
	}
	if hex.EncodeToString(h.Sum(nil)) != digest {
		return errors.New("helper digest differs from signed manifest")
	}
	return nil
}

// Use the real sidecar authentication middleware and executor, exposed only
// on an ephemeral loopback socket for the duration of this fixture.
func (f *fixture) loopback() (func(), error) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen for local helper: %w", err)
	}
	if err := f.manager.SetSidecarURL("http://" + listener.Addr().String()); err != nil {
		listener.Close()
		return nil, err
	}
	s := server.New(server.Config{DataDir: f.mcp.DataDir, Token: f.mcp.Token, HMACKey: f.mcp.HMACKey,
		MCP: f.mcp, Swarms: f.manager})
	mux := http.NewServeMux()
	mux.Handle("POST /api/mcp/call", s.Handler())
	mux.Handle("GET /api/swarms/"+f.initial.SwarmID, s.Handler())
	httpd := &http.Server{Handler: mux, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}
	go httpd.Serve(listener)
	return func() {
		httpd.Close()
		s.Close()
	}, nil
}
