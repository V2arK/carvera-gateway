package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

const (
	// sendQueue bounds what a slow client can hold back; beyond it, output
	// for that client is dropped rather than stalling the machine link.
	sendQueue = 256
	// transferInbox holds a client's B-frames until its transfer reads them;
	// clients send one frame per request, so a few slots are plenty.
	transferInbox = 16
	readBuffer    = 16384
)

var (
	errClientGone  = errors.New("server: client disconnected")
	errRecvTimeout = errors.New("server: client receive timeout")
	errSuperseded  = errors.New("server: client started another transfer")
)

// client is one TCP connection. The read loop routes its frames; the write
// loop is the only writer to the socket, so frames never interleave.
type client struct {
	id  uint64
	nc  net.Conn
	log *slog.Logger
	out chan []byte
	// gone closes when the connection ends; queued and transfer sends stop.
	gone chan struct{}
	// isActive is set by the first valid frame; until then the client gets
	// nothing, because any reply would break the controllers' raw probe.
	isActive atomic.Bool

	// mu orders the end of the connection against a transfer's FollowUp, so
	// a follow-up route is never set for a client the link already forgot.
	mu       sync.Mutex
	isClosed bool

	// xfer is the transfer the client's B-frames go to; touched only by the
	// read loop.
	xfer *transfer
}

// transfer is one file transfer running in its own goroutine; it is the
// relay's view of the client.
type transfer struct {
	c    *client
	in   chan frame.Frame
	done chan struct{}
	// superseded closes when the client sends a new B0: it has moved on, so
	// this transfer gets no more client frames. Sends still work, because a
	// finished transfer may still be relaying the firmware's closing text.
	superseded chan struct{}
}

func (s *Server) newClient(nc net.Conn) *client {
	id := s.lastID.Add(1)
	return &client{
		id:   id,
		nc:   nc,
		log:  s.log.With("client", id, "remote", nc.RemoteAddr().String()),
		out:  make(chan []byte, sendQueue),
		gone: make(chan struct{}),
	}
}

// serveClient runs one connection to its end, then makes the link forget
// the client and waits for the client's goroutines.
func (s *Server) serveClient(ctx context.Context, c *client) {
	c.log.Info("client connected")
	s.register(c)
	// The client's own context also stops its transfer's Open wait.
	ctx, cancel := context.WithCancel(ctx)
	// Server shutdown ends the read loop by closing the socket.
	stopClose := context.AfterFunc(ctx, func() { c.nc.Close() })
	var wg sync.WaitGroup
	wg.Go(c.writeLoop)

	s.readLoop(ctx, c, &wg)

	s.unregister(c)
	c.mu.Lock()
	c.isClosed = true
	close(c.gone)
	c.mu.Unlock()
	stopClose()
	cancel()
	if err := c.nc.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		c.log.Debug("closing client connection", "err", err)
	}
	s.link.Forget(c.id)
	wg.Wait()
	c.log.Info("client disconnected")
}

func (s *Server) readLoop(ctx context.Context, c *client, wg *sync.WaitGroup) {
	// Clients send correct CRCs; a bad one is noise, as the probe bytes are.
	sc := frame.NewScanner(frame.MaxClientLen, true)
	buf := make([]byte, readBuffer)
	for {
		n, err := c.nc.Read(buf)
		for _, it := range sc.Feed(buf[:n]) {
			if it.Frame == nil {
				continue
			}
			c.isActive.Store(true)
			s.route(ctx, c, *it.Frame, wg)
		}
		if err != nil {
			return
		}
	}
}

func (c *client) writeLoop() {
	for {
		select {
		case wire := <-c.out:
			if _, err := c.nc.Write(wire); err != nil {
				c.log.Info("client write failed", "err", err)
				// Closing ends the read loop, which cleans up.
				c.nc.Close()
				return
			}
		case <-c.gone:
			return
		}
	}
}

// queue hands wire to the write loop without blocking; it runs on the
// link's goroutine, so a full queue drops the frame instead of waiting.
func (c *client) queue(wire []byte) {
	if !c.isActive.Load() {
		return
	}
	select {
	case c.out <- wire:
	default:
		c.log.Warn("client send queue full; dropping frame", "len", len(wire))
	}
}

// Send implements files.ClientIO. Transfer frames must not be lost, so it
// waits for room in the client's queue for as long as the connection lasts.
func (x *transfer) Send(f frame.Frame) error {
	select {
	case x.c.out <- frame.Encode(f):
		return nil
	case <-x.c.gone:
		return errClientGone
	}
}

// Recv implements files.ClientIO with the B-frames the read loop forwards.
func (x *transfer) Recv(timeout time.Duration) (frame.Frame, error) {
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case f := <-x.in:
		return f, nil
	case <-x.c.gone:
		return frame.Frame{}, errClientGone
	case <-x.superseded:
		return frame.Frame{}, errSuperseded
	case <-t.C:
		return frame.Frame{}, errRecvTimeout
	}
}
