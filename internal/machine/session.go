package machine

import (
	"context"
	"errors"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

var (
	// ErrBusy means the link cannot be lent for a transfer now.
	ErrBusy = errors.New("machine: link busy")
	// ErrCancelled means the session ended: the link took it back, or it was closed.
	ErrCancelled = errors.New("machine: session cancelled")
	// ErrTimeout means Recv saw no machine frame in time.
	ErrTimeout = errors.New("machine: receive timeout")
)

const (
	// openWait bounds how long Open waits for the in-flight transaction.
	openWait = 5 * time.Second
	// sessionBuffer holds machine frames until the owner calls Recv; the
	// transfer protocol is request/response, so a few frames suffice.
	sessionBuffer = 64
)

// Session is exclusive use of the link for one file transfer. While it is
// held there are no status polls and no transactions.
type Session struct {
	l     *Link
	owner uint64
	req   *openReq
	in    chan frame.Frame
	done  chan struct{}
	// isEnded is owned by the Run goroutine and guards closing done.
	isEnded bool
	// isMachineDone is set, on the Run goroutine, once the machine sent B4
	// or B5: the firmware has left the transfer and only closing text is
	// still relayed, so lines may queue again.
	isMachineDone bool
	// isQueueAllowed is set, on the Run goroutine, for a session that is
	// known to end within seconds (a config.txt download the gateway may
	// finish on its own), so lines queue behind it instead of being refused.
	isQueueAllowed bool
}

type openReq struct {
	client uint64
	reply  chan openResult
	timer  *time.Timer
	// isIdleOnly refuses the request while a job may be active (OpenIdle).
	isIdleOnly bool
}

type openResult struct {
	s   *Session
	err error
}

func (r *openReq) finish(s *Session, err error) {
	if r.timer != nil {
		r.timer.Stop()
	}
	r.reply <- openResult{s: s, err: err}
}

// Open lends the link to clientID for a transfer. It returns ErrBusy at once
// if another session exists, a halt is being confirmed, a priority line is
// still being re-sent, or a blocking (120 s) command is in flight, and after
// 5 s if the link stays busy.
func (l *Link) Open(ctx context.Context, clientID uint64) (*Session, error) {
	return l.openReq(ctx, &openReq{client: clientID, reply: make(chan openResult, 1)})
}

func (l *Link) openReq(ctx context.Context, req *openReq) (*Session, error) {
	if !l.post(l.reqs, func() { l.requestOpen(req) }) {
		return nil, ErrBusy
	}
	select {
	case r := <-req.reply:
		return r.s, r.err
	case <-ctx.Done():
		l.post(l.reqs, func() { l.abandonOpen(req) })
		return nil, ctx.Err()
	case <-l.stopped:
		return nil, ErrBusy
	}
}

func (l *Link) requestOpen(req *openReq) {
	if l.refuseIdleOnly(req) {
		return
	}
	// A pending priority re-send would land inside the transfer.
	if l.session != nil || l.pendingOpen != nil || l.halt != nil || l.pendingPriority != nil ||
		(l.cur != nil && l.cur.rule.Limit == proto.LongLimit) {
		req.finish(nil, ErrBusy)
		return
	}
	l.pendingOpen = req
	req.timer = time.AfterFunc(openWait, func() {
		l.post(l.reqs, func() {
			if l.pendingOpen == req {
				l.pendingOpen = nil
				req.finish(nil, ErrBusy)
			}
		})
	})
}

// abandonOpen undoes an Open whose caller gave up, including one granted
// just before the caller stopped waiting.
func (l *Link) abandonOpen(req *openReq) {
	if l.pendingOpen == req {
		l.pendingOpen = nil
		req.timer.Stop()
		return
	}
	if l.session != nil && l.session.req == req {
		l.endSession()
	}
}

// grantOpen lends the link once the gate would let a B0 out (pump checks
// that), so the session's B0 never meets an unanswered `?`; polls then
// pause until the session ends.
func (l *Link) grantOpen() {
	req := l.pendingOpen
	l.pendingOpen = nil
	// A play line may have been written while the request waited.
	if l.refuseIdleOnly(req) {
		return
	}
	l.poll = pollState{}
	s := &Session{
		l:     l,
		owner: req.client,
		req:   req,
		in:    make(chan frame.Frame, sessionBuffer),
		done:  make(chan struct{}),
	}
	l.session = s
	l.holding.Store(true)
	req.finish(s, nil)
}

// endSession releases the link, if held. The owner's Send/Recv fail from
// now on. A failed B5 write may already have ended the session via lose.
func (l *Link) endSession() {
	s := l.session
	if s == nil {
		return
	}
	l.session = nil
	l.holding.Store(false)
	l.sessionEnded = time.Now()
	l.diagSessionEnded()
	l.failSessionWrites()
	if !s.isEnded {
		s.isEnded = true
		close(s.done)
	}
}

// routeSession handles machine output while a transfer holds the link.
func (l *Link) routeSession(f frame.Frame, wire []byte) {
	switch {
	case f.Type == frame.TypeText && proto.IsStaleMarker(f.Payload):
		return
	case f.Type == frame.TypeText && !proto.IsBroadcastText(f.Payload), isTransferFrame(f.Type):
		if f.Type == frame.TypeFileEnd || f.Type == frame.TypeFileCancel {
			l.session.isMachineDone = true
		}
		select {
		case l.session.in <- f:
		default:
			l.log.Warn("transfer session not reading; dropping machine frame", "type", f.Type)
		}
		return
	}
	l.sink.Broadcast(wire)
}

// Send writes one frame to the machine.
func (s *Session) Send(f frame.Frame) error {
	select {
	case <-s.done:
		return ErrCancelled
	default:
	}
	result := make(chan error, 1)
	send := func() {
		if s.l.session != s {
			result <- ErrCancelled
			return
		}
		s.l.sessionOut = append(s.l.sessionOut, &sessionWrite{s: s, f: f, result: result})
	}
	if !s.l.post(s.l.reqs, send) {
		return ErrCancelled
	}
	select {
	case err := <-result:
		return err
	case <-s.done:
		return ErrCancelled
	}
}

// Recv returns the next machine frame for the transfer.
func (s *Session) Recv(timeout time.Duration) (frame.Frame, error) {
	select {
	case <-s.done:
		return frame.Frame{}, ErrCancelled
	default:
	}
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case <-s.done:
		return frame.Frame{}, ErrCancelled
	case f := <-s.in:
		return f, nil
	case <-t.C:
		return frame.Frame{}, ErrTimeout
	}
}

// Done closes when the session ends, including when the link takes it back.
func (s *Session) Done() <-chan struct{} { return s.done }

// AllowQueue lets lines queue while the session runs, as they do once the
// machine has ended a transfer.
func (s *Session) AllowQueue() {
	s.l.do(func() { s.isQueueAllowed = true })
}

// Close releases the link. With cancelMachine the link first writes B5, and
// holds the next frame until the firmware has left the transfer. After the
// link has cancelled the session itself, Close only releases.
func (s *Session) Close(cancelMachine bool) {
	s.l.do(func() {
		if s.l.session != s {
			return
		}
		if cancelMachine {
			s.l.queueOOB(&oobFrame{f: frame.Frame{Type: frame.TypeFileCancel}, kind: kindB5, origin: &Origin{Client: s.owner}})
		}
		s.l.endSession()
	})
}
