package server

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/V2arK/carvera-gateway/internal/files"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

const (
	// transferFollowQuiet keeps routing the firmware's post-transfer text
	// (decompression progress, upload or download success) to the
	// transfer's client until it has been quiet this long.
	transferFollowQuiet = 5 * time.Second
	statusQuery         = '?'
	opDownload          = "download"
)

// lineTooLong is shared by every rejection; the write loop only reads it.
var lineTooLong = frame.Encode(frame.Text("error: line too long\n"))

// linkTakeover is the refusal of a line that would change the serial link.
var linkTakeover = frame.Encode(frame.Text("error: not allowed through the gateway: it would change the serial link\n"))

// route handles one valid frame from c.
func (s *Server) route(ctx context.Context, c *client, f frame.Frame, wg *sync.WaitGroup) {
	switch f.Type {
	case frame.TypeCtrlSingle:
		s.routeA1(c, f.Payload)
	case frame.TypeCtrlMulti:
		s.routeA2(c, f.Payload)
	case frame.TypeFileStart, frame.TypeFileMD5, frame.TypeFileView, frame.TypeFileData,
		frame.TypeFileEnd, frame.TypeFileCancel, frame.TypeFileRetry:
		s.routeTransfer(ctx, c, f, wg)
	default:
		c.log.Debug("dropping client frame of unknown type", "type", f.Type)
	}
}

func (s *Server) routeA1(c *client, payload []byte) {
	if len(payload) != 1 {
		c.log.Debug("dropping A1 frame", "len", len(payload))
		return
	}
	if payload[0] == statusQuery {
		s.answerStatus(c)
		return
	}
	// The link decides on its own goroutine whether a transfer is running:
	// realtime bytes cancel it, other bytes (the jog keepalive) are dropped.
	s.link.Realtime(c.origin(), payload[0])
}

// answerStatus replies from the cache. A stale status gets no reply, so the
// client shows that communication is lost; during a transfer or a
// decompression the link does not poll, so the last status is served
// unchanged.
func (s *Server) answerStatus(c *client) {
	payload, ok := s.cache.Get(time.Now(), s.cfg.StatusMaxAge)
	if !ok && (s.link.SessionActive() || s.link.Decompressing()) {
		payload, ok = s.cache.Last()
	}
	if !ok {
		return
	}
	c.queue(frame.Encode(frame.Frame{Type: frame.TypeStatus, Payload: payload}))
}

func (s *Server) routeA2(c *client, payload []byte) {
	text, ok := proto.NormalizeA2(payload)
	if !ok {
		// NormalizeA2 refuses empty and too-long lines alike; only the
		// latter is the sender's mistake worth telling it about.
		if strings.TrimSpace(strings.TrimRight(string(payload), "\r\n")) == "" {
			return
		}
		c.log.Warn("rejecting line too long", "len", len(payload))
		c.queue(lineTooLong)
		return
	}
	if proto.TakesOverLink(text) {
		c.log.Warn("refusing line that would change the serial link", "line", text)
		c.queue(linkTakeover)
		return
	}
	if proto.IsPriority(text) {
		s.link.Priority(c.origin(), text)
		return
	}
	if proto.IsDiagnose(text) {
		// The link answers from its shared copy or one read for everyone.
		s.link.Diagnose(c.id)
		return
	}
	done := s.link.Submit(c.id, text)
	if files.MovesOrRemoves(text) {
		s.uploads.ForgetLine(text)
		// An upload granted the link ahead of this queued line is kept
		// after the forget above, of a file the line then moves or deletes.
		go func() {
			<-done
			s.uploads.ForgetLine(text)
		}()
	}
	if files.ForgetsConfig(text) {
		s.config.Forget()
		// A config download granted the link before this line runs would
		// remember the old file under the new generation; forgetting again
		// once the line has ended drops it.
		go func() {
			<-done
			s.config.Forget()
		}()
	}
}

// routeTransfer feeds c's current transfer, or starts one on B0. B-frames
// with no transfer running are dropped.
func (s *Server) routeTransfer(ctx context.Context, c *client, f frame.Frame, wg *sync.WaitGroup) {
	prev := c.xfer
	if prev != nil {
		select {
		case <-prev.done:
			prev, c.xfer = nil, nil
		default:
		}
	}
	if f.Type != frame.TypeFileStart {
		if prev == nil {
			c.log.Debug("dropping B-frame outside a transfer", "type", f.Type)
			return
		}
		// Never wait here: the read loop must keep routing this client's
		// `?` and halt. A frame the relay is not ready for is dropped; both
		// sides re-request what they miss.
		select {
		case prev.in <- f:
		default:
			c.log.Warn("transfer not reading; dropping client B-frame", "type", f.Type)
		}
		return
	}
	x := &transfer{
		c:          c,
		in:         make(chan frame.Frame, transferInbox),
		done:       make(chan struct{}),
		superseded: make(chan struct{}),
	}
	c.xfer = x
	if prev != nil {
		close(prev.superseded)
	}
	wg.Go(func() {
		defer close(x.done)
		// The previous transfer may still hold the link while it relays
		// the firmware's closing text (or, if the client abandoned it,
		// while it cancels); the new one starts once it has let go.
		if prev != nil {
			select {
			case <-prev.done:
			case <-ctx.Done():
				return
			}
		}
		select {
		case <-x.superseded:
			// The client sent yet another B0 meanwhile; only the newest runs.
			c.log.Debug("skipping superseded transfer")
			return
		default:
		}
		s.runTransfer(ctx, c, x, f)
	})
}

func (s *Server) runTransfer(ctx context.Context, c *client, x *transfer, b0 frame.Frame) {
	var isStarted bool
	var err error
	// Upload also refuses a malformed B0 to the client.
	switch op, path, _ := proto.ParseB0(b0.Payload); {
	case op == opDownload:
		isStarted, err = s.relay.Download(ctx, c.id, x, b0)
		if errors.Is(err, files.ErrRefused) {
			// The firmware prints nothing more about a refused transfer, so
			// no follow-up route either way.
			s.serveCopy(ctx, c, x, path, err)
			return
		}
	case files.IsConfigPath(path, true):
		// Dropped again when the upload ends: the firmware writes
		// config.txt only as it decompresses, after its B4.
		s.config.Forget()
		isStarted, err = s.relay.Upload(ctx, c.id, x, b0)
		s.config.Forget()
	default:
		isStarted, err = s.relay.Upload(ctx, c.id, x, b0)
	}
	if err != nil {
		c.log.Warn("transfer failed", "err", err)
	}
	// Without a machine B0 the firmware prints nothing about this transfer,
	// so a follow-up route would only take other clients' broadcasts.
	if !isStarted {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.isClosed {
		s.link.FollowUp(c.id, transferFollowQuiet)
	}
}

// serveCopy answers a download refused for cause from the config copy or an
// upload copy, or with the busy refusal the client would have got without
// one.
func (s *Server) serveCopy(ctx context.Context, c *client, x *transfer, path string, cause error) {
	var served bool
	var err error
	if files.IsConfigPath(path, false) {
		served, err = s.config.Serve(ctx, x)
	} else {
		served, err = s.uploads.Serve(ctx, x, files.NormalizePath(path, false))
	}
	switch {
	case err != nil:
		c.log.Warn("serving stored copy failed", "path", path, "err", err)
	case !served:
		c.log.Info("download refused: machine busy and no copy held", "path", path)
		files.RefuseBusy(x, c.log, cause)
	}
}
