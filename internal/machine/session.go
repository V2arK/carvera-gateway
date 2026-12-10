package machine

import (
	"context"
	"errors"
	"slices"
	"strings"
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

// BusyError is ErrBusy with the reason the refused client is told
// (BusyRefusal).
type BusyError struct{ Reason string }

func (e *BusyError) Error() string { return ErrBusy.Error() + ": " + e.Reason }

func (e *BusyError) Is(target error) bool { return target == ErrBusy }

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
	// isCompleted is set, on the Run goroutine, once the machine sent B4:
	// the transfer ended with the B4 exchange, which starts no input
	// blackout.
	isCompleted bool
	// isDecompressed is set, on the Run goroutine, once the session wrote
	// an upload B0 that makes the firmware decompress after its B4.
	isDecompressed bool
}

type openReq struct {
	client uint64
	reply  chan openResult
	timer  *time.Timer
	// isIdleOnly refuses the request while a job may be active (OpenIdle);
	// only tests of the grant rules leave it unset.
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

// requestOpen answers an Open at once or leaves it waiting for the gate.
// The refusals of openRefusal come before the job check: a transfer or a
// decompression pauses polls, so the status goes stale under it and would
// otherwise read as a job.
func (l *Link) requestOpen(req *openReq) {
	if reason := l.openRefusal(); reason != "" {
		req.finish(nil, &BusyError{Reason: reason})
		return
	}
	if l.refuseIdleOnly(req, true) {
		return
	}
	l.pendingOpen = req
	if l.isAwaitingStatus(time.Now()) {
		l.pollTick()
	}
	req.timer = time.AfterFunc(openWait, func() {
		l.post(l.reqs, func() {
			if l.pendingOpen != req {
				return
			}
			l.pendingOpen = nil
			if req.isIdleOnly && l.jobMayBeActive(time.Now()) {
				req.finish(nil, ErrJobActive)
				return
			}
			req.finish(nil, &BusyError{Reason: l.waitReason(time.Now(), true)})
		})
	})
}

// openRefusal returns why a transfer cannot even wait for the link, or "".
// A pending priority re-send would land inside the transfer, and a halt
// being confirmed or a blocking line outlasts the wait.
func (l *Link) openRefusal() string {
	switch {
	case l.isDecompressing():
		return decompressReason
	case l.session != nil || l.pendingOpen != nil:
		return transferRunningReason
	case l.halt != nil:
		return haltPendingReason
	case l.pendingPriority != nil:
		return priorityLineHoldName
	case l.cur != nil && l.cur.rule.IsBlocking():
		return blockingLineHoldName
	}
	return ""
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
	if l.refuseIdleOnly(req, false) {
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
	l.pollsResumed = l.sessionEnded
	if !s.isCompleted {
		l.startBlackout(l.sessionEnded)
	}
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
		if f.Type == frame.TypeFileEnd {
			l.session.isCompleted = true
			if l.session.isDecompressed {
				l.startDecompress(l.session.owner, true, "upload B4")
			}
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

// Input-blackout hold (docs/design.md "Community Firmware support", rule 5).
// After a transfer that ends without success Community Firmware drops every
// received byte for 1 s (22/modules/communication/SerialConsole.cpp:124-126;
// 22/modules/utils/player/Player.cpp:1654-1656,2024-2026,2152-2154,2441-2443),
// and on its error paths prints the closing text right after
// (Player.cpp:2024-2027,2441-2444). A2 lines, priority lines and B0 grants
// wait for that text or for InputBlackout; A1 bytes are never held.

const (
	// closingTextAfter is how long after the session end any text counts as
	// the closing text: text printed from the idle loop during the blackout
	// comes earlier.
	closingTextAfter = 900 * time.Millisecond
	// blackoutBusyText is printed by a download refused busy before its
	// blackout (Player.cpp:2140-2154), so the blackout counts from it.
	blackoutBusyText = "error: Machine is busy."
	// closingErrorPrefix starts the firmware's error closing texts; the
	// mid-transfer retry texts (Player.cpp:1901-1910) end in retrySuffix and
	// do not close the transfer.
	closingErrorPrefix = "Error:"
	retrySuffix        = "retry..."
	blackoutHoldReason = "the machine reads input again"
)

// closingTexts are what the firmware prints after its blackout
// (Player.cpp:1733,1823,1996,2024-2027,2441-2444); `Error: too many retry
// error!` (:1811) is one of the Error: texts.
var closingTexts = []string{
	"Info: Upload canceled by Controller!",
	"Info: Upload canceled by remote!",
	"Info: Download canceled by Controller!",
	"Info: Machine receive file too many retry error!",
}

// blackoutHold is the input-blackout hold, owned by the Run goroutine.
type blackoutHold struct {
	// from is when the session ended or the opening B5 was written.
	from time.Time
	// until is when the hold ends if no closing text comes first.
	until time.Time
	// isOpen is cleared by the closing text.
	isOpen bool
	// replay holds the `!`, `~` and 0x19 written while the hold ran, in
	// order, to be written again when it ends (gate.go replayRealtime).
	replay []replayByte
}

// replayByte is a realtime byte written during the hold and its sender.
type replayByte struct {
	b      byte
	origin Origin
}

// startBlackout starts the hold at the end of a session that did not end
// with the B4 exchange, or at the B5 written at a port open.
func (l *Link) startBlackout(at time.Time) {
	l.blackout.from = at
	l.blackout.until = at.Add(l.cfg.InputBlackout)
	l.blackout.isOpen = true
}

// isBlackoutHeld reports whether the hold applies now: on Community
// Firmware and while the kind is unknown; stock declares the blackout but
// never uses it.
func (l *Link) isBlackoutHeld(now time.Time) bool {
	return l.firmware != proto.FirmwareStock && l.blackout.isOpen && now.Before(l.blackout.until)
}

// noteBlackoutText ends the hold on the closing text, and restarts it from
// the busy text the firmware prints before a download's blackout: the owner
// may close the session on the machine's B5 before the text that follows
// that B5 is read, so the hold can start before the text. A decompress error
// text of an .lz upload starts it: the firmware sent B4 before it
// decompressed, then enters the upload error path's blackout
// (22/modules/utils/player/Player.cpp:1564-1569,1585-1595,2048-2055,
// 2024-2027). A bad block reprints the last progress text there instead
// (:1527-1539,1556-1559); the decompress state (decompress.go) covers that
// blackout.
func (l *Link) noteBlackoutText(payload []byte, now time.Time) {
	text := strings.TrimSpace(string(payload))
	if proto.IsDecompressError(payload) {
		l.startBlackout(now)
		return
	}
	if !l.blackout.isOpen || !now.Before(l.blackout.until) {
		return
	}
	switch {
	case strings.HasPrefix(text, blackoutBusyText):
		l.startBlackout(now)
	case isClosingText(text), now.Sub(l.blackout.from) >= closingTextAfter:
		l.blackout.isOpen = false
		l.log.Debug("input blackout over: closing text", "text", text)
	}
}

func isClosingText(text string) bool {
	return slices.ContainsFunc(closingTexts, func(c string) bool { return strings.HasPrefix(text, c) }) ||
		(strings.HasPrefix(text, closingErrorPrefix) && !strings.HasSuffix(text, retrySuffix))
}
