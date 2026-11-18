// Package server accepts the controller apps over TCP, routes their frames
// to the machine link and relays machine output back. Every client is equal:
// any of them may command, halt or transfer files.
package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/V2arK/carvera-gateway/internal/files"
	"github.com/V2arK/carvera-gateway/internal/machine"
	"github.com/V2arK/carvera-gateway/internal/status"
)

// Server implements machine.Sink for the connected clients.
type Server struct {
	link    *machine.Link
	relay   *files.Relay
	config  *files.ConfigCopy
	uploads *files.UploadCopies
	cache   *status.Cache
	cfg     machine.Config
	log     *slog.Logger
	// writeTimeout is clientWriteTimeout; tests shorten it.
	writeTimeout time.Duration

	lastID atomic.Uint64

	mu      sync.RWMutex
	clients map[uint64]*client
}

// New builds a Server. Pass it to link.SetSink before the link runs.
func New(link *machine.Link, relay *files.Relay, config *files.ConfigCopy, uploads *files.UploadCopies, cache *status.Cache, cfg machine.Config, log *slog.Logger) *Server {
	return &Server{
		link:         link,
		relay:        relay,
		config:       config,
		uploads:      uploads,
		cache:        cache,
		cfg:          cfg,
		log:          log,
		writeTimeout: clientWriteTimeout,
		clients:      make(map[uint64]*client),
	}
}

// Serve accepts clients on ln until ctx ends, then closes every connection
// and returns once their goroutines have finished.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	defer wg.Wait()
	go func() {
		<-ctx.Done()
		if err := ln.Close(); err != nil {
			s.log.Debug("closing listener", "err", err)
		}
	}()
	for {
		nc, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		c := s.newClient(nc)
		wg.Go(func() { s.serveClient(ctx, c) })
	}
}

// Deliver queues wire for one client. It runs on the link's goroutine, so
// it only enqueues.
func (s *Server) Deliver(clientID uint64, wire []byte) {
	s.mu.RLock()
	c := s.clients[clientID]
	s.mu.RUnlock()
	if c != nil {
		c.queue(wire)
	}
}

// Broadcast queues wire for every client. It runs on the link's goroutine,
// so it only enqueues.
func (s *Server) Broadcast(wire []byte) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, c := range s.clients {
		c.queue(wire)
	}
}

func (s *Server) register(c *client) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clients[c.id] = c
}

func (s *Server) unregister(c *client) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.clients, c.id)
}
