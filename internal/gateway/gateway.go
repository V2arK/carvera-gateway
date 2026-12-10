// Package gateway wires the machine link, client server, file relay and
// discovery into one service.
package gateway

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/V2arK/carvera-gateway/internal/discovery"
	"github.com/V2arK/carvera-gateway/internal/files"
	"github.com/V2arK/carvera-gateway/internal/machine"
	"github.com/V2arK/carvera-gateway/internal/server"
	"github.com/V2arK/carvera-gateway/internal/status"
	"github.com/V2arK/carvera-gateway/internal/trace"
)

// advertiseEvery matches the machine's own broadcast interval, so the apps'
// device lists treat the gateway like a machine.
const advertiseEvery = time.Second

// Config is the gateway's deployment settings.
type Config struct {
	// Name is the advertised machine name.
	Name string
	// Port is the TCP port advertised to discovering apps.
	Port int
	// Advertise turns the UDP discovery broadcast on.
	Advertise bool
	// StateDir holds the config.txt fallback copy and the copies of
	// uploaded files; if it cannot be used the config copy is kept in
	// memory only and no uploaded files are kept.
	StateDir string
	// TracePath is the serial trace file; empty turns the trace off.
	TracePath string
	Link      machine.Config
}

// Run serves clients on ln through the serial port from open until ctx
// ends, and returns once every component has stopped. If a component fails
// or stops on its own, the others are stopped and its error is returned.
func Run(ctx context.Context, cfg Config, open machine.Opener, ln net.Listener, log *slog.Logger) error {
	tracer, err := trace.Open(cfg.TracePath, log.With("component", "trace"))
	if err != nil {
		return err
	}
	// Closed after wg.Wait, once the link has written its last frame.
	defer tracer.Close()
	cfg.Link.Tracer = tracer
	cache := &status.Cache{}
	// The server is the link's sink but needs the link first.
	link := machine.New(open, cfg.Link, cache, nil, log.With("component", "link"))
	config := files.NewConfigCopy(cfg.StateDir, log.With("component", "config"))
	uploads := files.NewUploadCopies(cfg.StateDir, cfg.Link.DecompressQuiet, log.With("component", "uploads"))
	link.SetTextObserver(uploads.NoteText)
	relay := files.NewRelay(link, config, uploads, cfg.Link.FirstMD5Wait, log.With("component", "files"))
	srv := server.New(link, relay, config, uploads, cache, cfg.Link, log.With("component", "server"))
	link.SetSink(srv)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	// stopped records why a component returned and stops the rest: a
	// component returning while ctx is live leaves the service half-working,
	// which systemd should see as a failure and restart.
	stopped := func(name string, err error) {
		if err == nil && ctx.Err() == nil {
			err = fmt.Errorf("%s stopped unexpectedly", name)
		}
		if err != nil {
			errOnce.Do(func() { firstErr = fmt.Errorf("%s: %w", name, err) })
		}
		cancel()
	}
	wg.Go(func() { stopped("link", link.Run(runCtx)) })
	wg.Go(func() { stopped("server", srv.Serve(runCtx, ln)) })
	if cfg.Advertise {
		startDiscovery(runCtx, &wg, cfg, log.With("component", "discovery"))
	}
	wg.Wait()
	return firstErr
}

// startDiscovery advertises the gateway. Without a broadcast socket the apps
// can still connect by address, so a failure is logged, not fatal.
func startDiscovery(ctx context.Context, wg *sync.WaitGroup, cfg Config, log *slog.Logger) {
	send, err := discovery.UDPSender()
	if err != nil {
		log.Error("discovery disabled", "err", err)
		return
	}
	wg.Go(func() {
		discovery.Run(ctx, cfg.Name, cfg.Port, advertiseEvery, send, discovery.SystemTargets, log)
	})
}
