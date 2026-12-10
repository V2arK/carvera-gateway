package machine

import (
	"slices"
	"strings"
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
	cycleStart = '~'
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
	// paused is how long the decompress state was on since start, and
	// pausedAt when it last came on while the loop runs (zero while off):
	// that time does not count towards haltLimit.
	paused   time.Duration
	pausedAt time.Time
}

// priorityLine is an abort, suspend or resume awaiting its confirmation.
type priorityLine struct {
	text   string
	origin Origin
	writes int
	// word is the line's command word, lower case.
	word string
	// firstSeq and lastSeq are the write sequences of its first and last
	// write, and lastAt the time of the last: a status proves something
	// about the line only if its `?` was written after it.
	firstSeq, lastSeq uint64
	lastAt            time.Time
	// stateBefore is the cached state at the first write; a Wait that was
	// already there says nothing about an abort. isPlayingBefore is whether
	// the last status then showed a job playing: only then does is_playing
	// 0 afterwards show the abort was taken.
	stateBefore     string
	isPlayingBefore bool
	// replacedSuspend marks an abort that replaced a pending suspend or came
	// within PriorityResend of a suspend write: a Wait may be that
	// suspend's drain.
	replacedSuspend bool
	// isDraining marks an abort the firmware took up, not yet finished:
	// it waits for its queued moves (Wait) or runs its spindle-off dwell.
	// drainFrom is the later of when it was taken and the last status
	// showing Wait, from which AbortDrainMax counts.
	isDraining bool
	drainFrom  time.Time
	// isQueued is set while a write waits for the gate, so a second proof
	// does not queue another.
	isQueued bool
	// isCleared is set when a confirmed halt dropped the line: even its
	// first write is then no longer wanted.
	isCleared bool
	// heldFor says what a held line waits for, in its sender's reply, and
	// heldAt when it started waiting.
	heldFor string
	heldAt  time.Time
	// isSenderGone marks a held line whose client has disconnected: the
	// line still acts, but nothing is delivered to that client.
	isSenderGone bool
}

// Realtime writes a single A1 byte ahead of all queued work. Feed hold, cycle
// start and halt cancel a running transfer first; other bytes (the jog
// keepalive) are dropped while a transfer runs.
func (l *Link) Realtime(o Origin, b byte) {
	l.post(l.prio, func() { l.realtime(o, b) })
}

func (l *Link) realtime(o Origin, b byte) {
	isOwnJogRemoved := false
	if b == jogStop {
		isOwnJogRemoved = l.noteJogStop(o.Client)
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
	case b == jogStop && isOwnJogRemoved && !l.mayRunJogOf(o.Client, time.Now()):
		// It was the release of the press it removed; written, it would set
		// the firmware's stop flag as above and swallow the next press.
		l.log.Debug("dropping stop byte: it removed its own continuous jog", "client", o.Client)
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

// noteJogStop removes the client's continuous jogs not yet written, and
// reports whether it removed one. When the client has no jog queued or in
// flight, it remembers the stop: a
// quick tap sends `$J -c` and 0x19 a few ms apart, and realtime bytes
// overtake queued requests, so the release can reach the link before its
// own press (CC/Controller.py:1820-1834); written late, the jog would start
// after the release.
func (l *Link) noteJogStop(client uint64) bool {
	isRemoved := false
	kept := l.queue[:0]
	for _, t := range l.queue {
		if t.client == client && t.isJog {
			l.refuseBusy(t, QueueWaitReason, "stop byte removed the continuous jog")
			isRemoved = true
			continue
		}
		kept = append(kept, t)
	}
	clear(l.queue[len(kept):])
	l.queue = kept
	if isRemoved || (l.cur != nil && l.cur.isJog && l.cur.client == client) {
		return isRemoved
	}
	l.stopAt[client] = time.Now()
	return false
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

// mayRunJogOf reports whether a continuous jog may still be running that a
// stop byte from client must reach: one is in flight, or client's own jog
// ended less than jogStopAfterEnd ago without the firmware's ^Y (its 120 s
// limit, or an `ok` or error), so the firmware may not have ended it.
func (l *Link) mayRunJogOf(client uint64, now time.Time) bool {
	if l.cur != nil && l.cur.isJog {
		return true
	}
	return l.isLastJogOpen && l.lastJogClient == client && now.Sub(l.lastJogEnd) < jogStopAfterEnd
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
	if l.isDecompressing() {
		h.pausedAt = h.start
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
// The budget does not run while the machine decompresses: Community Firmware
// reads the first 0x18 only after the decompression.
//
// Every haltB5Resend it writes B5 first, whether or not the link lent the
// port for a transfer: after a gateway restart or a port drop the firmware
// may still be in a transfer nobody tracks, deaf to the 0x18, and outside a
// transfer it ignores B5. The 0x18 of that tick is queued once the B5 is
// written, and the gate holds it for cancelGap, so the firmware has left the
// transfer when it arrives. Both wait for the gate like any out-of-band frame.
func (l *Link) haltTick(h *haltLoop) {
	now := time.Now()
	if !l.isDecompressing() && now.Sub(h.start)-h.paused >= haltLimit {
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
// too; its late reply, if any, is then a stray, as is any reply a late
// record still waits for.
func (l *Link) confirmHalt(reason string) {
	if l.halt == nil {
		return
	}
	l.log.Info("halt confirmed", "by", reason)
	l.endHaltedTxn()
	l.late = lateReplies{}
	l.halt = nil
	l.clearPriorityLines()
	l.diagHaltConfirmed()
	l.extOffHaltConfirmed(reason)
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

const (
	abortWord   = "abort"
	suspendWord = "suspend"
	resumeWord  = "resume"
	waitState   = "Wait"
	pauseState  = "Pause"
	// abortAcceptedMessage logs an abort the firmware took up. It prints
	// nothing until it finished: stock and 2.2.0c first wait in Wait for
	// every queued move (FW/modules/utils/player/Player.cpp:504-556,
	// FW/modules/robot/Conveyor.cpp:130-149, 22/modules/utils/player/Player.cpp:734-806;
	// on hardware about 12 s, measured from the serial trace), 2.3.0c
	// flushes them without Wait (cfw23/Player.cpp:962-966,1116-1130); on
	// Community Firmware the M5 dwell follows (cfw23/Player.cpp:968-993).
	abortAcceptedMessage = "abort accepted; holding lines until it finishes"
	// abortDrainEndedMessage logs a drain AbortDrainMax ended: the text
	// never came, so the hold no longer covers anything known.
	abortDrainEndedMessage      = "abort drain ended without its text"
	priorityNotConfirmedMessage = "priority line not confirmed"
	heldPriorityDroppedMessage  = "held priority line dropped: its hold did not end"
	priorityHaltStopsText       = "; halt stops at once\n"
)

// Priority sends abort, suspend or resume from a client ahead of the queue
// without waiting for the in-flight transaction; priority decides whether it
// is written, held (priorityHold) or refused, and how it is re-sent
// (docs/design.md "Realtime and priority").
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
	np := &priorityLine{text: text, word: priorityWord(text), origin: o}
	if l.isDecompressing() {
		// Before the session cancel below: a refused line cancels nothing.
		l.refusePriority(np, BusyRefusal(decompressReason), "machine decompressing an upload")
		return
	}
	if l.isHaltedStatus(time.Now()) {
		// A halted firmware ignores player commands until $X
		// (FW/modules/utils/player/Player.cpp:278, 22/modules/utils/player/Player.cpp:521).
		l.refusePriority(np, notSentHaltedText(np.word), "machine halted")
		return
	}
	if p := l.pendingPriority; p != nil && isDuplicatePriority(p, np) {
		l.refusePriority(np, inProgressText(p.word), "already in progress")
		return
	}
	if h := l.heldPriority; h != nil && h.word == abortWord {
		// A held abort is the operator's Stop: no later line replaces it.
		l.refusePriority(np, inProgressText(abortWord), "abort held")
		return
	}
	if l.session != nil {
		// The cancel may start the input-blackout hold, which then holds
		// the line.
		l.cancelSessionFor("priority line")
	}
	if _, until := l.priorityHold(); until != "" || l.heldPriority != nil {
		l.holdPriority(np, until)
		return
	}
	l.writePriority(np)
}

// isDuplicatePriority reports a line that a pending one makes pointless: any line
// while an abort is pending (unconfirmed or draining), and a suspend while
// a suspend is. On stock a repeat only prints `Not currently playing` or
// `Already suspended!` after the drain; on Community Firmware a second line
// decoded during the drain would freeze halt for the rest of it.
func isDuplicatePriority(pending, p *priorityLine) bool {
	return pending.word == abortWord || (pending.word == suspendWord && p.word == suspendWord)
}

// priorityHold returns the hold a new priority line must wait for and what
// ends it, or "" for both when it may be written. On Community Firmware,
// and while the kind is unknown, only one priority line is at the firmware
// at a time: a second one decoded while the first drains freezes halt. A
// blocking line in flight, a drain and the input blackout hold it too: the
// firmware takes it up only after that step, frozen meanwhile, or drops it
// in the blackout.
func (l *Link) priorityHold() (name, until string) {
	if l.firmware == proto.FirmwareStock {
		return "", ""
	}
	now := time.Now()
	switch {
	case l.pendingPriority != nil:
		return priorityLineHoldName, "the previous " + l.pendingPriority.word + " is taken up"
	case l.isBlockingLineInFlight():
		return blockingLineHoldName, firstWord(l.cur.text) + " ends"
	case l.isBlackoutHeld(now):
		return blackoutHoldName, blackoutHoldReason
	case l.isDrainHeld(now):
		return drainHoldName, "the machine leaves Wait"
	}
	return "", ""
}

// isBlockingLineInFlight reports a client's 120 s line (homing, a dwell,
// probing) in flight on Community Firmware or an unknown kind, during which
// the main loop runs nothing else.
func (l *Link) isBlockingLineInFlight() bool {
	return l.firmware != proto.FirmwareStock && l.cur != nil && !l.cur.isGateway && l.cur.rule.IsBlocking()
}

// holdPriority keeps p until its hold ends; a newer line replaces a held
// one (never a held abort), and the replaced line's sender is told. The
// sender learns at once, so the button does not look dead.
func (l *Link) holdPriority(p *priorityLine, reason string) {
	if old := l.heldPriority; old != nil {
		if reason == "" {
			reason = old.heldFor
		}
		l.refusePriority(old, old.word+" not sent: replaced by a later "+p.word+priorityHaltStopsText, "replaced by a later line")
	}
	p.heldFor = reason
	p.heldAt = time.Now()
	l.heldPriority = p
	l.log.Info("holding priority line", "line", p.text, "client", p.origin.Client, "until", reason)
	l.sink.Deliver(p.origin.Client, frame.Encode(frame.Text(p.word+" queued until "+reason+priorityHaltStopsText)))
}

// releaseHeldPriority writes the held line once nothing holds it. pump
// runs it before any queued client line, and out-of-band frames go first,
// so it reaches the firmware ahead of them. A halt being confirmed keeps it
// held: the halt then drops it. A halted firmware ignores it, as it does a
// new line. A held line never duplicates the pending one: priority refuses
// such a line before holding it, and writes no new pending line while one
// is held.
func (l *Link) releaseHeldPriority() {
	h := l.heldPriority
	if name, _ := l.priorityHold(); h == nil || l.conn == nil || l.halt != nil || name != "" {
		return
	}
	l.heldPriority = nil
	if l.isHaltedStatus(time.Now()) {
		l.refusePriority(h, notSentHaltedText(h.word), "machine halted")
		return
	}
	l.log.Info("releasing held priority line", "line", h.text, "client", h.origin.Client)
	l.writePriority(h)
}

// heldPriorityLimit is how long a held line may wait: a resume that came
// late would start motion the operator no longer expects, so it gets the
// queue limit; an abort or suspend still stops the job, so it waits as long
// as the blocking line that may hold it (docs/design.md "Holds").
func heldPriorityLimit(p *priorityLine, cfg Config) time.Duration {
	if p.word == resumeWord {
		return cfg.QueueMaxWait
	}
	return proto.LongLimit
}

// expireHeldPriority refuses a held resume busy after its limit and drops a
// held abort or suspend after its own with a warning; either sender is told.
func (l *Link) expireHeldPriority(now time.Time) {
	h := l.heldPriority
	if h == nil || now.Sub(h.heldAt) < heldPriorityLimit(h, l.cfg) {
		return
	}
	l.heldPriority = nil
	if h.word == resumeWord {
		reason, _ := l.priorityHold()
		if reason == "" {
			// With no hold named, only a halt being confirmed keeps it
			// (releaseHeldPriority).
			reason = haltPendingReason
		}
		l.refusePriority(h, BusyRefusal(reason), "held too long")
		return
	}
	l.log.Warn(heldPriorityDroppedMessage, "line", h.text, "client", h.origin.Client, "waited", now.Sub(h.heldAt), "for", h.heldFor)
	l.tellPrioritySender(h, h.word+" not sent: the machine did not become ready"+priorityHaltStopsText)
}

func (l *Link) refusePriority(p *priorityLine, text, reason string) {
	l.log.Info("priority line not written", "reason", reason, "client", p.origin.Client, "line", p.text)
	l.tellPrioritySender(p, text)
}

func (l *Link) tellPrioritySender(p *priorityLine, text string) {
	if !p.isSenderGone {
		l.sink.Deliver(p.origin.Client, frame.Encode(frame.Text(text)))
	}
}

// inProgressText says nothing of how the firmware finishes the line: 2.2.0c
// waits for its queued moves, 2.3.0c flushes them.
func inProgressText(word string) string {
	return word + " already in progress" + priorityHaltStopsText
}

func notSentHaltedText(word string) string {
	return word + " not sent: the machine is halted; unlock with $X first\n"
}

func priorityWord(text string) string { return strings.ToLower(firstWord(text)) }

func firstWord(text string) string {
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

// isHaltedStatus reports a fresh status showing Alarm.
func (l *Link) isHaltedStatus(now time.Time) bool {
	return l.freshState(now) == alarmState
}

// freshState returns the cached state, or "" if the status is not fresh.
func (l *Link) freshState(now time.Time) string {
	if _, isFresh := l.cache.Get(now, l.cfg.StatusMaxAge); !isFresh {
		return ""
	}
	return l.cache.State()
}

// writePriority makes p the pending line and hands its first write to the
// gate. On stock a new line replaces the pending one (never an abort,
// isDuplicatePriority): it is the operator's current intent, and re-sending an
// earlier unconfirmed resume after a suspend would undo it.
func (l *Link) writePriority(p *priorityLine) {
	if old := l.pendingPriority; old != nil && old.word == suspendWord && p.word == abortWord {
		p.replacedSuspend = true
	}
	l.pendingPriority = p
	// A diagnose the client sends next must not get a frame from before
	// its own abort, suspend or resume.
	l.diagTrigger("priority line queued")
	l.queuePriority(p)
}

// queuePriority hands one write of p to the gate. A re-send no longer
// wanted when the gate opens (confirmed, superseded, or dropped by play) is
// not written; the first write always is, unless a halt cleared the line.
// Every write restarts the line hold, counted from the later of the write
// and the hold so far: the firmware runs back-to-back priority lines one
// after another, each busy with its handler and reply, so a line or B0
// written 40 ms after only the last write still lands while the firmware is
// deaf.
func (l *Link) queuePriority(p *priorityLine) {
	p.isQueued = true
	l.queueOOB(&oobFrame{
		f:      frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte(p.text)},
		kind:   "priority line",
		origin: &p.origin,
		// A re-send queued before a status accepted the abort would land in
		// its drain.
		isStale: func() bool { return p.isCleared || (p.writes > 0 && (l.pendingPriority != p || p.isDraining)) },
		sent: func() {
			now := time.Now()
			p.isQueued = false
			p.writes++
			p.lastSeq, p.lastAt = l.wseq, now
			if p.writes == 1 {
				p.firstSeq = l.wseq
				p.stateBefore = l.cache.State()
				last, _ := l.cache.Last()
				p.isPlayingBefore = proto.StatusPlaying(last)
				if p.word == abortWord && !l.lastSuspendWrite.IsZero() && now.Sub(l.lastSuspendWrite) < l.cfg.PriorityResend {
					p.replacedSuspend = true
				}
			}
			if p.word == suspendWord {
				l.lastSuspendWrite = now
			}
			if p.word == abortWord || p.word == suspendWord {
				l.drainSeq = l.wseq
			}
			from := now
			if l.lineHold.After(from) {
				from = l.lineHold
			}
			l.lineHold = from.Add(l.cfg.PollAfterOutOfBand)
			l.armPriority(p)
		},
	})
}

// armPriority starts the stock re-send timer for p's latest write. On stock
// a status proves nothing about a line (the firmware answers `?` while the
// line waits behind a move), so re-sends follow the timer there.
func (l *Link) armPriority(p *priorityLine) {
	writes := p.writes
	time.AfterFunc(l.cfg.PriorityResend, func() {
		l.post(l.prio, func() { l.priorityTimerDue(p, writes) })
	})
}

func (l *Link) priorityTimerDue(p *priorityLine, writes int) {
	if l.pendingPriority != p || p.writes != writes || p.isDraining || p.isQueued {
		return
	}
	if l.firmware != proto.FirmwareStock {
		// Re-sends follow status proof here (notePriorityStatus); a timer
		// re-send could land in a drain and freeze halt. Look again later,
		// in case the kind turns out to be stock.
		l.armPriority(p)
		return
	}
	l.resendPriority(p)
}

func (l *Link) resendPriority(p *priorityLine) {
	if p.writes >= priorityMaxWrites {
		l.log.Warn(priorityNotConfirmedMessage, "line", p.text, "writes", p.writes)
		l.pendingPriority = nil
		return
	}
	if l.conn == nil {
		return
	}
	l.queuePriority(p)
}

// notePriorityStatus applies a status reply to the pending priority line.
// answered is the `?` it answers (nil for a late reply, which proves
// nothing). Only a reply to a `?` written after the line's last write is
// proof, and after a status loss only one to a `?` at or after proofFloor:
// the firmware may still be answering the expired `?`.
//
// An abort is taken (abortTakenBy) once a status shows it; it then drains
// (noteDrainStatus) and is never re-sent.
//
// On Community Firmware, and while the kind is unknown, an unconfirmed line
// is re-sent only on proof showing a state other than Wait: that `?` was
// decoded only after the line was taken up or lost, and every priority
// handler prints, sets Wait or clears is_playing before it waits
// (22/modules/utils/player/Player.cpp:734-775,1311-1323,1369-1376,
// cfw23/Player.cpp:1116-1130). While the kind is unknown a status proves
// nothing on stock, so the stock wait applies too.
func (l *Link) notePriorityStatus(answered *pollRecord, now time.Time) {
	p := l.pendingPriority
	if p == nil || answered == nil || p.writes == 0 || answered.seq < l.proofFloor {
		return
	}
	state := l.cache.State()
	isProof := answered.seq > p.lastSeq
	if p.isDraining {
		l.noteDrainStatus(p, state, isProof, now)
		return
	}
	if by := l.abortTakenBy(p, answered, state); by != "" {
		l.takeAbort(p, by, now)
		return
	}
	if !isProof || state == waitState || p.isQueued || l.firmware == proto.FirmwareStock || l.isBlockingLineInFlight() {
		return
	}
	if l.firmware == proto.FirmwareUnknown && now.Sub(p.lastAt) < l.cfg.PriorityResend {
		return
	}
	l.resendPriority(p)
}

// abortTakenBy names the status that shows p, an abort, taken up by the
// firmware, or returns "". The status must answer a `?` written after the
// abort. Wait counts unless it was there before the abort or may be a
// suspend's drain (22/modules/utils/player/Player.cpp:1311-1335). On
// Community Firmware is_playing going from 1 to 0 counts too: both 2.2.0c
// and 2.3.0c clear it inside the abort handler
// (22/modules/utils/player/Player.cpp:744-756, cfw23/Player.cpp:1116-1124),
// and 2.3.0c never sets Wait for it. Stock drops P: instead, only after
// the drain.
func (l *Link) abortTakenBy(p *priorityLine, answered *pollRecord, state string) string {
	if p.word != abortWord || answered.seq <= p.firstSeq {
		return ""
	}
	if state == waitState && p.stateBefore != waitState && p.stateBefore != pauseState && !p.replacedSuspend {
		return waitState
	}
	if l.firmware == proto.FirmwareStock || !p.isPlayingBefore {
		return ""
	}
	if last, _ := l.cache.Last(); proto.StatusPlaying(last) {
		return ""
	}
	return "job stopped playing"
}

// takeAbort starts p's drain: no client line, priority line or grant is
// written until it ends (isDrainHeld), and p is not re-sent.
func (l *Link) takeAbort(p *priorityLine, by string, now time.Time) {
	p.isDraining = true
	p.drainFrom = now
	l.log.Info(abortAcceptedMessage, "client", p.origin.Client, "by", by)
	l.diagTrigger("abort accepted")
}

// noteDrainStatus applies a status to a draining abort. On stock the drain
// ends once proof shows the machine left Wait: stock holds no lines for it.
// On Community Firmware, and while the kind is unknown, leaving Wait is not
// the end: the abort's M5 then dwells with the main loop blocked
// (22/modules/utils/player/Player.cpp:785-803, cfw23/Player.cpp:968-993),
// so the drain ends on the abort's text, a confirmed halt or
// expireAbortDrain, and a status showing Wait restarts that bound.
func (l *Link) noteDrainStatus(p *priorityLine, state string, isProof bool, now time.Time) {
	switch {
	case l.firmware == proto.FirmwareStock:
		if isProof && state != waitState {
			l.log.Info("abort finished: the machine left Wait", "state", state)
			l.pendingPriority = nil
			l.diagTrigger("abort finished")
		}
	case state == waitState:
		p.drainFrom = now
	}
}

// expireAbortDrain ends a draining abort on Community Firmware, or while
// the kind is unknown, AbortDrainMax after its drainFrom.
func (l *Link) expireAbortDrain(now time.Time) {
	p := l.pendingPriority
	if p == nil || !p.isDraining || l.firmware == proto.FirmwareStock || now.Before(p.drainFrom.Add(l.cfg.AbortDrainMax)) {
		return
	}
	l.log.Warn(abortDrainEndedMessage, "after", l.cfg.AbortDrainMax, "client", p.origin.Client)
	l.pendingPriority = nil
	l.diagTrigger("abort drain ended")
}

// confirmPriority ends the pending priority line that payload confirms;
// `Aborted …` also ends a draining abort. `Abort already pending` confirms
// only a repeated write: the firmware took one of p's writes and still
// finishes it, so p drains. Routing needs nothing extra: every
// confirmation is broadcast-class text.
func (l *Link) confirmPriority(payload []byte) {
	p := l.pendingPriority
	if p == nil || !proto.PriorityConfirmed(p.text, payload) {
		return
	}
	if proto.IsAbortPending(payload) {
		if !p.isDraining {
			l.takeAbort(p, "Abort already pending", time.Now())
		}
		return
	}
	l.pendingPriority = nil
	l.diagTrigger("priority line confirmed")
}

// clearPriorityLines drops the pending and held priority lines without a
// warning after a confirmed halt: the firmware then ignores player commands
// (FW/modules/utils/player/Player.cpp:278, 22/modules/utils/player/Player.cpp:521).
func (l *Link) clearPriorityLines() {
	for _, p := range []*priorityLine{l.pendingPriority, l.heldPriority} {
		if p != nil {
			p.isCleared = true
		}
	}
	l.pendingPriority, l.heldPriority = nil, nil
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
