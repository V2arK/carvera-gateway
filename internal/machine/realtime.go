package machine

import (
	"slices"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

const (
	haltByte = 0x18
	// haltResend, haltLimit and haltB5Resend bound the halt confirmation
	// loop: a firmware in a transfer (one just cancelled, or one the link
	// does not know about) may ignore a B5 and stay deaf for up to 29 s.
	haltResend   = 200 * time.Millisecond
	haltLimit    = 30 * time.Second
	haltB5Resend = time.Second
	// priorityMaxWrites bounds writes of abort, suspend and resume, which
	// the FIFO can lose while the firmware is busy.
	priorityMaxWrites = 3
	// cancelGap lets the firmware leave its transfer after B5 before it can
	// act on the byte or line that caused the cancel.
	cancelGap  = 50 * time.Millisecond
	alarmState = "Alarm"
	feedHold   = '!'
	// gatewayOrigin is the logged origin of frames the link writes on its
	// own account.
	gatewayOrigin = "gateway"
	// keepalive is the jog keepalive byte, too frequent to log.
	keepalive = 0x1A
	// jogStop ends a continuous jog (22/libs/MakeraControl.cpp:11-17).
	jogStop = 0x19
	// jogStopAfterEnd is how long after a continuous jog ended a stop byte
	// is still forwarded, for a release that crossed the jog's end.
	jogStopAfterEnd = time.Second
	kindB5          = "B5"
)

// Origin identifies the client a realtime byte or priority line came from.
type Origin struct {
	Client uint64
	Remote string
}

// haltLoop re-sends 0x18 until the machine shows that it halted.
type haltLoop struct {
	// seq is the write sequence of the first 0x18 actually written; only a
	// status from a `?` written after it reflects the halt.
	seq    uint64
	isSent bool
	start  time.Time
	lastB5 time.Time
}

// priorityLine is the abort/suspend/resume awaiting its confirmation text.
type priorityLine struct {
	text   string
	origin Origin
	writes int
}

// Realtime writes a single A1 byte ahead of all queued work. Feed hold, cycle
// start and halt cancel a running transfer first; other bytes (the jog
// keepalive) are dropped while a transfer runs.
func (l *Link) Realtime(o Origin, b byte) {
	l.post(l.prio, func() { l.realtime(o, b) })
}

func (l *Link) realtime(o Origin, b byte) {
	if b == jogStop {
		l.noteJogStop(o.Client)
	}
	isCancelled := false
	if l.session != nil {
		if !proto.IsRealtime(b) {
			l.log.Debug("dropping realtime byte during a transfer", "byte", b)
			return
		}
		l.cancelSessionFor("realtime byte")
		isCancelled = true
	}
	if b == haltByte {
		l.startHalt(o, isCancelled)
		return
	}
	if l.conn == nil {
		l.log.Warn("dropping realtime byte while the machine link is down", "byte", b)
		return
	}
	switch {
	case b == jogStop && !l.isJogStopWanted(time.Now()):
		// With no jog running it would only set the firmware's stop flag,
		// and the next $J of any client within 500 ms would print ok and not
		// move (22/libs/MakeraControl.cpp:11-17,
		// 22/modules/utils/simpleshell/SimpleShell.cpp:2797-2806).
		l.log.Debug("dropping stop byte: no continuous jog", "client", o.Client)
		return
	case b == keepalive && (l.cur == nil || !l.cur.isJog || l.cur.client != o.Client):
		// Another device's keepalive must not keep alive a jog whose owner
		// has gone.
		l.log.Debug("dropping jog keepalive: not the jog's owner", "client", o.Client)
		return
	}
	// The stop byte ends a jog, so it is as urgent as a feed hold.
	f := &oobFrame{f: frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{b}}, isUrgent: b == feedHold || b == jogStop, origin: &o}
	if b != keepalive {
		f.kind = "realtime byte"
	} else {
		// Owner-only holds at write time too: a keepalive that waited past
		// its jog's end is not written.
		jog := l.cur
		f.isStale = func() bool { return l.cur != jog }
	}
	l.queueOOB(f)
}

// noteJogStop removes the client's continuous jogs not yet written, and,
// when the client has no jog queued or in flight, remembers the stop: a
// quick tap sends `$J -c` and 0x19 a few ms apart, and realtime bytes
// overtake queued requests, so the release can reach the link before its
// own press (CC/Controller.py:1820-1834); written late, the jog would start
// after the release.
func (l *Link) noteJogStop(client uint64) {
	isRemoved := false
	kept := l.queue[:0]
	for _, t := range l.queue {
		if t.client == client && t.isJog {
			l.refuseBusy(t, "stop byte removed the continuous jog")
			isRemoved = true
			continue
		}
		kept = append(kept, t)
	}
	clear(l.queue[len(kept):])
	l.queue = kept
	if isRemoved || (l.cur != nil && l.cur.isJog && l.cur.client == client) {
		return
	}
	l.stopAt[client] = time.Now()
}

// isStopRemembered reports a stop byte from client younger than
// JogStopMemory that found no jog of its own.
func (l *Link) isStopRemembered(client uint64, now time.Time) bool {
	at, ok := l.stopAt[client]
	if !ok {
		return false
	}
	if now.Sub(at) >= l.cfg.JogStopMemory {
		delete(l.stopAt, client)
		return false
	}
	return true
}

// isJogStopWanted reports whether a stop byte can still end a jog: one is
// in flight, or one ended less than jogStopAfterEnd ago.
func (l *Link) isJogStopWanted(now time.Time) bool {
	if l.cur != nil && l.cur.isJog {
		return true
	}
	return !l.lastJogEnd.IsZero() && now.Sub(l.lastJogEnd) < jogStopAfterEnd
}

// startHalt queues 0x18 for the gate and starts the confirmation loop. The
// loop starts even when the port is down or the write fails: the operator
// pressed stop, so the halt is written as soon as the link is back, within
// the budget counted from the press.
func (l *Link) startHalt(o Origin, isCancelled bool) {
	if l.halt != nil {
		// Concurrent halts share the running loop, which already re-sends.
		return
	}
	h := &haltLoop{start: time.Now()}
	if isCancelled {
		h.lastB5 = h.start
	}
	l.halt = h
	if l.conn == nil {
		l.log.Warn("machine link down; halt will be sent when it is back")
	} else {
		l.queueHalt(h, &o)
	}
	l.armHalt(h)
}

// queueHalt hands the loop's 0x18 to the gate. A halt the link gave up on
// or that was confirmed meanwhile is not written. origin is the client whose
// press started the loop; nil for the loop's own re-sends.
func (l *Link) queueHalt(h *haltLoop, origin *Origin) {
	l.queueOOB(&oobFrame{
		f:        frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{haltByte}},
		isUrgent: true,
		halt:     h,
		kind:     "realtime byte",
		origin:   origin,
		isStale:  func() bool { return l.halt != h },
		sent: func() {
			if !h.isSent {
				h.isSent = true
				h.seq = l.wseq
			}
		},
	})
}

// haltWaiting reports whether a frame of h still waits for the gate, so a
// tick does not stack another behind it.
func (l *Link) haltWaiting(h *haltLoop) bool {
	return slices.ContainsFunc(l.oob, func(o *oobFrame) bool { return o.halt == h })
}

func (l *Link) armHalt(h *haltLoop) {
	time.AfterFunc(haltResend, func() {
		l.post(l.prio, func() {
			if l.halt == h {
				l.haltTick(h)
			}
		})
	})
}

// haltTick re-sends the halt. It keeps ticking while the port is down: an
// unconfirmed halt is still owed after a reopen, within the original budget.
//
// Every haltB5Resend it writes B5 first, whether or not the link lent the
// port for a transfer: after a gateway restart or a port drop the firmware
// may still be in a transfer nobody tracks, deaf to the 0x18, and outside a
// transfer it ignores B5. The 0x18 of that tick is queued once the B5 is
// written, and the gate holds it for cancelGap, so the firmware has left the
// transfer when it arrives. Both wait for the gate like any out-of-band frame.
func (l *Link) haltTick(h *haltLoop) {
	now := time.Now()
	if now.Sub(h.start) >= haltLimit {
		l.log.Warn("halt not confirmed; giving up", "after", haltLimit)
		l.halt = nil
		return
	}
	switch {
	case l.conn == nil, l.haltWaiting(h):
	case now.Sub(h.lastB5) >= haltB5Resend:
		l.queueOOB(&oobFrame{
			f:       frame.Frame{Type: frame.TypeFileCancel},
			halt:    h,
			kind:    kindB5,
			isStale: func() bool { return l.halt != h },
			sent: func() {
				h.lastB5 = time.Now()
				l.queueHalt(h, nil)
			},
		})
	default:
		l.queueHalt(h, nil)
	}
	l.armHalt(h)
}

// confirmHalt ends the halt loop once the machine shows it halted. A
// transaction started before the 0x18 was cut short by the halt, so it ends
// too; its late reply, if any, is then a stray.
func (l *Link) confirmHalt(reason string) {
	if l.halt == nil {
		return
	}
	l.log.Info("halt confirmed", "by", reason)
	l.endHaltedTxn()
	l.halt = nil
	l.diagHaltConfirmed()
}

// endHaltedTxn ends the in-flight transaction if its line went out before
// the 0x18: the halt cut it short, so it would otherwise hold the queue
// until its limit (120 s for $H).
func (l *Link) endHaltedTxn() {
	if l.cur != nil && l.halt.isSent && l.cur.seq < l.halt.seq {
		l.endTxn(l.cur)
	}
}

// checkHaltStatus matches a status reply to the unanswered `?`, opening the
// gate, and ends the halt loop when that query was written after the 0x18.
// A reply with no `?` unanswered (a late one) proves nothing about the halt.
func (l *Link) checkHaltStatus(now time.Time) {
	l.expireStatus(now)
	p := l.unanswered
	if p == nil {
		return
	}
	l.unanswered = nil
	if l.halt != nil && l.halt.isSent && p.seq > l.halt.seq && l.cache.State() == alarmState {
		l.confirmHalt("alarm status")
	}
}

// Priority writes abort, suspend or resume from clientID ahead of the queue
// without waiting for the in-flight transaction, then re-sends it until
// confirmed.
func (l *Link) Priority(o Origin, text string) {
	l.post(l.prio, func() { l.priority(o, text) })
}

func (l *Link) priority(o Origin, text string) {
	if l.conn == nil {
		// Tell the sender, as for a queued line, so its Stop/Pause/Resume
		// button does not look accepted.
		l.log.Warn("dropping priority line while the machine link is down", "client", o.Client, "line", text)
		l.sink.Deliver(o.Client, frame.Encode(frame.Text(lineLostText)))
		return
	}
	if l.session != nil {
		l.cancelSessionFor("priority line")
	}
	// The newest priority line is the operator's current intent: re-sending
	// an earlier unconfirmed resume after a suspend (or anything after an
	// abort) would undo it. Only this line is re-sent from now on.
	p := &priorityLine{text: text, origin: o}
	l.pendingPriority = p
	// A diagnose the client sends next must not get a frame from before
	// its own abort, suspend or resume.
	l.diagTrigger("priority line queued")
	l.queuePriority(p)
}

// queuePriority hands one write of p to the gate. A re-send no longer
// wanted when the gate opens (confirmed, superseded, or dropped by play) is
// not written; the first write always is. Every write restarts the line
// hold, counted from the later of the write and the hold so far: the
// firmware runs back-to-back priority lines one after another, each busy
// with its handler and reply, so a line or B0 written 40 ms after only the
// last write still lands while the firmware is deaf.
func (l *Link) queuePriority(p *priorityLine) {
	l.queueOOB(&oobFrame{
		f:       frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte(p.text)},
		kind:    "priority line",
		origin:  &p.origin,
		isStale: func() bool { return p.writes > 0 && l.pendingPriority != p },
		sent: func() {
			p.writes++
			from := time.Now()
			if l.lineHold.After(from) {
				from = l.lineHold
			}
			l.lineHold = from.Add(l.cfg.PollAfterOutOfBand)
			l.armPriority(p)
		},
	})
}

func (l *Link) armPriority(p *priorityLine) {
	time.AfterFunc(l.cfg.PriorityResend, func() {
		l.post(l.prio, func() { l.resendPriority(p) })
	})
}

func (l *Link) resendPriority(p *priorityLine) {
	if l.pendingPriority != p {
		return
	}
	if p.writes >= priorityMaxWrites {
		l.log.Warn("priority line not confirmed", "line", p.text, "writes", p.writes)
		l.pendingPriority = nil
		return
	}
	if l.conn == nil {
		return
	}
	l.queuePriority(p)
}

// confirmPriority stops re-sending the priority line that payload confirms.
// Routing needs nothing extra: every confirmation is broadcast-class text.
func (l *Link) confirmPriority(payload []byte) {
	if p := l.pendingPriority; p != nil && proto.PriorityConfirmed(p.text, payload) {
		l.pendingPriority = nil
		l.diagTrigger("priority line confirmed")
	}
}

// cancelSessionFor makes the link take back a transfer session: the owner's
// Send/Recv fail at once, and B5 goes to the machine ahead of the caller's
// frame, which the gate then holds for cancelGap so the firmware has left
// the transfer first. Polls are paused in a session, so the B5 meets no
// unanswered `?`.
func (l *Link) cancelSessionFor(reason string) {
	l.log.Info("cancelling transfer session", "reason", reason, "client", l.session.owner)
	l.queueOOB(&oobFrame{f: frame.Frame{Type: frame.TypeFileCancel}, kind: kindB5})
	l.endSession()
}
