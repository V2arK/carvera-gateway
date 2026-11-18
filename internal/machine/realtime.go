package machine

import (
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
	// priorityResend and priorityMaxWrites bound re-sends of abort, suspend
	// and resume, which the FIFO can lose while the firmware is busy.
	priorityResend    = 500 * time.Millisecond
	priorityMaxWrites = 5
	// cancelGap lets the firmware leave its transfer after B5 before it can
	// act on the byte or line that caused the cancel.
	cancelGap  = 50 * time.Millisecond
	alarmState = "Alarm"
)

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
	writes int
}

// Realtime writes a single A1 byte ahead of all queued work. Feed hold, cycle
// start and halt cancel a running transfer first; other bytes (the jog
// keepalive) are dropped while a transfer runs.
func (l *Link) Realtime(b byte) {
	l.post(l.prio, func() { l.realtime(b) })
}

func (l *Link) realtime(b byte) {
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
		l.startHalt(isCancelled)
		return
	}
	if l.conn == nil {
		l.log.Warn("dropping realtime byte while the machine link is down", "byte", b)
		return
	}
	l.write(frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{b}})
}

// startHalt writes 0x18 and starts the confirmation loop. The loop starts
// even when the port is down or the write fails: the operator pressed stop,
// so the halt is written as soon as the link is back, within the budget
// counted from the press.
func (l *Link) startHalt(isCancelled bool) {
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
		l.writeHalt(h)
	}
	l.armHalt(h)
}

func (l *Link) writeHalt(h *haltLoop) {
	if l.write(frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{haltByte}}) && !h.isSent {
		h.isSent = true
		h.seq = l.wseq
	}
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
// transfer it ignores B5. The 0x18 of that tick follows cancelGap later, so
// the firmware has left the transfer when it arrives.
func (l *Link) haltTick(h *haltLoop) {
	now := time.Now()
	if now.Sub(h.start) >= haltLimit {
		l.log.Warn("halt not confirmed; giving up", "after", haltLimit)
		l.halt = nil
		return
	}
	if l.conn != nil && now.Sub(h.lastB5) >= haltB5Resend && l.write(frame.Frame{Type: frame.TypeFileCancel}) {
		h.lastB5 = now
		time.AfterFunc(cancelGap, func() {
			l.post(l.prio, func() {
				if l.halt == h {
					l.resendHalt(h)
				}
			})
		})
		return
	}
	l.resendHalt(h)
}

func (l *Link) resendHalt(h *haltLoop) {
	if l.conn != nil {
		l.writeHalt(h)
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
}

// endHaltedTxn ends the in-flight transaction if its line went out before
// the 0x18: the halt cut it short, so it would otherwise hold the queue
// until its limit (120 s for $H).
func (l *Link) endHaltedTxn() {
	if l.cur != nil && l.halt.isSent && l.cur.seq < l.halt.seq {
		l.endTxn(l.cur)
	}
}

// checkHaltStatus matches a status reply to the oldest outstanding `?` and
// ends the halt loop when that query was written after the 0x18.
func (l *Link) checkHaltStatus(now time.Time) {
	l.expirePolls(now)
	if len(l.polls) == 0 {
		return
	}
	p := l.polls[0]
	l.polls = l.polls[1:]
	if l.halt != nil && l.halt.isSent && p.seq > l.halt.seq && l.cache.State() == alarmState {
		l.confirmHalt("alarm status")
	}
}

// Priority writes abort, suspend or resume from clientID ahead of the queue
// without waiting for the in-flight transaction, then re-sends it until
// confirmed.
func (l *Link) Priority(clientID uint64, text string) {
	l.post(l.prio, func() { l.priority(clientID, text) })
}

func (l *Link) priority(clientID uint64, text string) {
	if l.conn == nil {
		// Tell the sender, as for a queued line, so its Stop/Pause/Resume
		// button does not look accepted.
		l.log.Warn("dropping priority line while the machine link is down", "client", clientID, "line", text)
		l.sink.Deliver(clientID, frame.Encode(frame.Text(lineLostText)))
		return
	}
	if l.session != nil {
		l.cancelSessionFor("priority line")
	}
	if !l.writeLine(text) {
		return
	}
	// The newest priority line is the operator's current intent: re-sending
	// an earlier unconfirmed resume after a suspend (or anything after an
	// abort) would undo it. Only this line is re-sent from now on.
	p := &priorityLine{text: text, writes: 1}
	l.pendingPriority = p
	l.armPriority(p)
}

func (l *Link) armPriority(p *priorityLine) {
	time.AfterFunc(priorityResend, func() {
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
	if !l.writeLine(p.text) {
		return
	}
	p.writes++
	l.armPriority(p)
}

// confirmPriority stops re-sending the priority line that payload confirms.
// Routing needs nothing extra: every confirmation is broadcast-class text.
func (l *Link) confirmPriority(payload []byte) {
	if p := l.pendingPriority; p != nil && proto.PriorityConfirmed(p.text, payload) {
		l.pendingPriority = nil
	}
}

// cancelSessionFor makes the link take back a transfer session: B5 to the
// machine, the owner's Send/Recv fail at once, then a gap so the firmware
// has left the transfer before the caller's write.
func (l *Link) cancelSessionFor(reason string) {
	l.log.Info("cancelling transfer session", "reason", reason, "client", l.session.owner)
	if !l.write(frame.Frame{Type: frame.TypeFileCancel}) {
		// The failed write already lost the link and ended the session.
		return
	}
	l.endSession()
	time.Sleep(cancelGap)
}
