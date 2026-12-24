package exchange

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (e *endpoint) refresh(ctx context.Context, a compute.Allowance) error {
	if !slices.ContainsFunc(e.config.Quotas, func(q compute.QuotaAuthority) bool {
		return q.AllowGrant && q.Account == a.Account && q.Bucket == a.Bucket && q.Provider == e.config.Machine.ID
	}) {
		return compute.ErrQuotaNotAuthoritative
	}
	f, err := os.Open(e.config.TelemetryFile)
	if err != nil {
		return compute.ErrQuotaMissing
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() > 1<<20 {
		return compute.ErrQuotaInvalid
	}
	b, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	var reports []compute.Telemetry
	if err != nil || int64(len(b)) != st.Size() || decode(b, &reports) != nil {
		return compute.ErrQuotaInvalid
	}
	// Each file is an atomic snapshot. Two entries for the same authority
	// and window are ambiguous even if the first one appears current.
	var match *compute.Telemetry
	for i := range reports {
		r := &reports[i]
		if r.Provider == e.config.Machine.ID && r.Account == a.Account && r.Bucket == a.Bucket && r.Reset.Equal(a.Reset) {
			if match != nil {
				return compute.ErrQuotaConflict
			}
			match = r
		}
	}
	if match == nil {
		return compute.ErrQuotaMissing
	}
	db := e.ledgerDB()
	if db == nil {
		return errors.New("ledger database unavailable for quota refresh")
	}
	return compute.RefreshQuota(ctx, db, *match, time.Now())
}

// StoreOpener opens a compute.Store (for example *commons.ComputeStore backed
// by a unified *commons.Service scheduler and SQLite WAL) given the loaded
// exchange Config and the provider's Ed25519 Grant signing key.
type StoreOpener func(ctx context.Context, cfg Config, signingKey ed25519.PrivateKey) (compute.Store, error)

func Serve(ctx context.Context, b *comlinkbridge.Bridge, config string) error {
	return ServeWithStore(ctx, b, config, nil)
}

// ServeWithStore launches the local/paired compute exchange endpoint using the
// caller-supplied compute.Store opener (falling back to standalone
// compute.OpenLedger when opener is nil).
func ServeWithStore(ctx context.Context, b *comlinkbridge.Bridge, config string, opener StoreOpener) error {
	c, err := Load(config)
	if err != nil {
		return err
	}
	keys, err := loadKeys(c.Credential)
	if err != nil {
		return err
	}
	if !c.usesMultiProfileMode() {
		r, err := compute.NewProviderRunner(c.Profile.Spec, c.Profile.Isolation, c.Dir)
		if err != nil {
			return err
		}
		return serveWithFactoryAndOpener(ctx, b, c, keys, r, nil, opener)
	}
	profiles := c.AllProfiles()
	isolation := profiles[0].Isolation
	factory := func(spec leaseworker.Spec) (compute.Runner, error) {
		return compute.NewProviderRunner(spec, isolation, c.Dir)
	}
	return serveWithFactoryAndOpener(ctx, b, c, keys, nil, factory, opener)
}

func serve(ctx context.Context, b *comlinkbridge.Bridge, c Config, k secrets, runner compute.Runner) error {
	return serveWithFactory(ctx, b, c, k, runner, nil)
}

func newConfiguredEndpoint(ctx context.Context, b *comlinkbridge.Bridge, c Config, k secrets, l compute.Store, runner compute.Runner, factory func(leaseworker.Spec) (compute.Runner, error)) (*endpoint, error) {
	pub, err := k.public()
	if err != nil || !pub.valid() || pub.Party.PartyID != c.Machine.ID {
		return nil, errors.New("invalid local compute key binding")
	}
	var db *sql.DB
	if dp, ok := l.(interface{ DB() *sql.DB }); ok {
		db = dp.DB()
	}
	var recip *compute.ReciprocityLedger
	if c.hasAnyReciprocity() {
		if db == nil {
			return nil, errors.New("ledger database unavailable for reciprocity ledger")
		}
		recip, err = compute.NewReciprocityLedger(db, c.Machine.ID)
		if err != nil {
			return nil, fmt.Errorf("init reciprocity ledger: %w", err)
		}
		if err := ensureRemoteSettlementSchema(ctx, db); err != nil {
			return nil, fmt.Errorf("init remote settlement schema: %w", err)
		}
		for _, pc := range c.AllPeers() {
			if pol := c.reciprocityFor(pc); pol != nil {
				if err := recip.ConfigurePeer(ctx, pc.Pins.Party.PartyID, *pol); err != nil {
					return nil, fmt.Errorf("configure reciprocity for %q: %w", pc.Pins.Party.PartyID, err)
				}
			}
		}
	}

	e := &endpoint{config: c, keys: k, bridge: b, ledger: l, reciprocity: recip}

	var evidenceBuilder func(compute.Job, string, *nex.Identity) ([]byte, error)
	if c.ArtifactDir != "" {
		artifactDir := c.ArtifactDir
		maxArtifactBytes := c.MaxArtifactBytes
		evidenceBuilder = func(j compute.Job, ws string, builder *nex.Identity) ([]byte, error) {
			return compute.BuildEvidenceAuto(j, ws, builder, artifactDir, maxArtifactBytes)
		}
	}

	var onSettle func(context.Context, compute.Decision)
	if recip != nil {
		onSettle = func(cbCtx context.Context, d compute.Decision) {
			_, _ = e.settleReciprocity(cbCtx, d)
		}
	}

	var a *compute.Authority
	if c.usesMultiProfileMode() || evidenceBuilder != nil || onSettle != nil || factory != nil {
		rf := factory
		if rf == nil && runner != nil {
			rf = func(leaseworker.Spec) (compute.Runner, error) { return runner, nil }
		}
		a, err = compute.NewMultiProfileAuthority(ctx, l, pub.Grant, compute.AuthorityOptions{
			Profiles:        c.AllProfiles(),
			MaxConcurrent:   c.effectiveMaxConcurrent(),
			WorkspaceRoot:   c.WorkspaceRoot,
			RunnerFactory:   rf,
			EvidenceBuilder: evidenceBuilder,
			OnSettle:        onSettle,
		}, &k.Builder, nil)
	} else {
		a, err = compute.NewAuthority(ctx, l, runner, pub.Grant, c.Profile, &k.Builder, nil)
	}
	if err != nil {
		return nil, err
	}
	e.authority = a
	return e, nil
}

func serveWithFactory(ctx context.Context, b *comlinkbridge.Bridge, c Config, k secrets, runner compute.Runner, factory func(leaseworker.Spec) (compute.Runner, error)) error {
	return serveWithFactoryAndOpener(ctx, b, c, k, runner, factory, nil)
}

func serveWithFactoryAndOpener(ctx context.Context, b *comlinkbridge.Bridge, c Config, k secrets, runner compute.Runner, factory func(leaseworker.Spec) (compute.Runner, error), opener StoreOpener) error {
	if err := c.validate(); err != nil {
		return err
	}
	pub, err := k.public()
	if err != nil || !pub.valid() || pub.Party.PartyID != c.Machine.ID {
		return errors.New("invalid local compute key binding")
	}
	peers := c.AllPeers()
	for _, pc := range peers {
		if bytes.Equal(pub.Grant, pc.Pins.Grant) || pub.Party.PublicKey == pc.Pins.Party.PublicKey || pub.Builder.ID() == pc.Pins.Builder.ID() {
			return errors.New("invalid local compute key binding")
		}
	}
	if c.Machine.Labels == nil {
		c.Machine.Labels = map[string]string{}
	} else {
		labelsCopy := make(map[string]string, len(c.Machine.Labels)+1)
		for lk, lv := range c.Machine.Labels {
			labelsCopy[lk] = lv
		}
		c.Machine.Labels = labelsCopy
	}
	profiles := c.AllProfiles()
	c.Machine.Labels["isolation"] = profiles[0].Isolation
	var l compute.Store
	if opener != nil {
		l, err = opener(ctx, c, k.Grant)
	} else {
		l, err = compute.OpenLedger(compute.LedgerConfig{Path: filepath.Join(c.Dir, "provider.sqlite"), Machine: c.Machine, Key: k.Grant})
	}
	if err != nil {
		return err
	}
	defer l.Close()
	if len(c.Quotas) > 0 {
		dp, ok := l.(interface{ DB() *sql.DB })
		if !ok || dp.DB() == nil {
			return errors.New("ledger database unavailable for quota configuration")
		}
		for _, q := range c.Quotas {
			if err := compute.ConfigureQuotaAuthority(ctx, dp.DB(), q); err != nil {
				return err
			}
		}
	}
	e, err := newConfiguredEndpoint(ctx, b, c, k, l, runner, factory)
	if err != nil {
		return err
	}
	a := e.authority
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := a.Shutdown(stop); err != nil {
			log.Printf("compute shutdown: %v", err)
		}
	}()
	// The ledger's process lock permits only one socket owner. Never remove
	// another file type, even when it occupies the configured socket path.
	sock := filepath.Join(c.Dir, "compute.sock")
	if info, err := os.Lstat(sock); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return errors.New("unexpected compute socket path")
		}
		if err := os.Remove(sock); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	listener, err := net.Listen("unix", sock)
	if err != nil {
		return err
	}
	defer listener.Close()
	if err = os.Chmod(sock, 0600); err != nil {
		return err
	}
	if len(peers) > 0 {
		// Install the restricted dispatch policy before permitting any circuits.
		// Existing harness peers continue using their own transport policies.
		workers, err := comlinkbridge.ParseAllowedWorkers(os.Getenv(comlinkbridge.EnvAllowedWorkers))
		if err != nil {
			return err
		}
		for _, pc := range peers {
			if pin, ok := workers[pc.Peer]; ok && pin != "" && pin != pc.DaemonID {
				return errors.New("conflicting daemon key")
			}
			workers[pc.Peer] = pc.DaemonID
		}
		for _, pc := range peers {
			if err = b.SetCompute(pc.Peer, e.quoteFor(pc.Peer), e.handle); err != nil {
				return err
			}
		}
		var entries []string
		for peer, pin := range workers {
			if pin != "" {
				peer += "=" + pin
			}
			entries = append(entries, peer)
		}
		slices.Sort(entries)
		if err := b.Federation.SetAllowedWorkers(strings.Join(entries, ",")); err != nil {
			return err
		}
		b.Federation.TriggerRedialAll()
	}
	srv := &http.Server{Handler: http.HandlerFunc(e.local), ReadTimeout: 10 * time.Second, WriteTimeout: 45 * time.Second, IdleTimeout: 10 * time.Second, MaxHeaderBytes: 4096}
	defer srv.Close()
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(listener) }()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, pc := range peers {
		pc := pc
		go func() {
			for ctx.Err() == nil {
				probe, finish := context.WithTimeout(ctx, 5*time.Second)
				err := e.probePeer(probe, pc)
				finish()
				wait := 2 * time.Second
				if err == nil {
					wait = 10 * time.Second
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(wait):
				}
			}
		}()
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-serveErr:
			return err
		case <-tick.C:
			limit, done := context.WithTimeout(ctx, 5*time.Second)
			err := a.Reconcile(limit)
			done()
			if err != nil && ctx.Err() == nil {
				log.Printf("compute reconciliation: %v", err)
			}
		}
	}
}

func (e *endpoint) local(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/compute" {
		http.NotFound(w, r)
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<10))
	var cmd Command
	if err != nil || decode(data, &cmd) != nil {
		http.Error(w, "invalid compute command", 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 40*time.Second)
	defer cancel()
	resp, err := e.request(ctx, cmd)
	if err != nil {
		resp = Response{Error: err.Error()}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// Call connects a local harness to the same reservation authority as every
// other harness on this host. It never opens the ledger or loads private keys.
func Call(ctx context.Context, dir string, cmd Command) (Response, error) {
	var out Response
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(dir, "compute.sock"))
	}}
	defer tr.CloseIdleConnections()
	raw, err := json.Marshal(cmd)
	if err != nil {
		return out, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", "http://localhost/compute", bytes.NewReader(raw))
	if err != nil {
		return out, err
	}
	resp, err := tr.RoundTrip(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return out, fmt.Errorf("compute: %s", resp.Status)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&out); err != nil {
		return out, err
	}
	if out.Error != "" {
		return out, errors.New(out.Error)
	}
	return out, nil
}
