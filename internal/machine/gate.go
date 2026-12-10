package machine

import (
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
	"github.com/V2arK/carvera-gateway/internal/trace"
)

// The write gate keeps at most one unconsumed frame at the machine
// (docs/design.md "Serial writes"): the firmware reads its 16-byte UART FIFO
// one frame per idle pass and is deaf while it transmits, so a frame written
// during a status reply is lost. Writes are gated, not slept: pump runs after
// every Run loop event (a status reply received in full, a transaction end,
// a request, a timer) and writes whatever the gate allows.

// oobFrame is an out-of-band frame (an A1 byte, a priority line or a B5)
// waiting for the gate.
type oobFrame struct {
	f      frame.Frame
	queued time.Time
	// isUrgent marks halt, feed hold and the jog stop byte, which go even
	// ahead of a poll whose deferral has ended.
	isUrgent bool
	// halt is the halt loop that queued the frame, if any.
	halt *haltLoop
	// isStale reports, just before the write, that the frame is no longer
	// wanted; nil means always wanted.
	isStale func() bool
	// sent runs after a successful write.
	sent func()
	// kind names the frame in the origin log written after a successful
	// write; empty means unlogged (the 0x1A jog keepalive arrives every
	// 30 ms).
	kind string
	// origin is the client that caused the frame; nil means the gateway
	// itself (halt loop, session cancel).
	origin *Origin
}

// pollState is a poll tick waiting for the gate.
type pollState struct {
	isPending bool
	// isDeferred is set when an out-of-band frame was written less than
	// PollAfterOutOfBand before the tick; the poll then waits until
	// deadline, and at deadline goes ahead of later out-of-band frames.
	isDeferred bool
	deadline   time.Time
}

// sessionWrite is a frame a transfer session asked to have written.
type sessionWrite struct {
	s      *Session
	f      frame.Frame
	result chan error
}

func (l *Link) queueOOB(o *oobFrame) {
	o.queued = time.Now()
	l.oob = append(l.oob, o)
}

// pollTick takes one tick of the status ticker. A tick never stacks a second
// `?`: while one is unanswered it is dropped, and the next tick retries.
func (l *Link) pollTick() {
	if l.conn == nil || l.session != nil || l.poll.isPending || l.isDecompressing() {
		return
	}
	now := time.Now()
	l.expireStatus(now)
	if l.unanswered != nil {
		return
	}
	// Deferred, not dropped, after an out-of-band frame, so a stream of them
	// (the 200 ms halt re-send, the 30 ms jog keepalive) cannot starve
	// polling: the deadline counts from the first frame that deferred it.
	l.poll = pollState{isPending: true, deadline: now}
	if until := l.lastOOB.Add(l.cfg.PollAfterOutOfBand); now.Before(until) {
		l.poll.isDeferred = true
		l.poll.deadline = until
	}
}

// statusResyncGap is how long lines wait after the first status reply that
// follows a lost one: the firmware's parser waits up to 100 ms for the tail
// of a truncated frame and swallows whatever arrives meanwhile.
const statusResyncGap = 100 * time.Millisecond

// expireStatus forgets a `?` unanswered for StatusAnswerExpiry: the query or
// its reply was lost, and waiting longer would hold polls and out-of-band
// frames. Lines stay held until a reply shows the firmware reads again, and
// the firmware kind is told again, since a reboot or reflash looks the same.
func (l *Link) expireStatus(now time.Time) {
	if l.unanswered != nil && now.Sub(l.unanswered.at) >= l.cfg.StatusAnswerExpiry {
		l.unanswered = nil
		l.isStatusLost = true
		l.forgetFirmware()
		// The next replies may answer the expired `?`, matched to a later
		// one: none proves anything about a priority line until a `?`
		// written after the first of them is answered.
		l.proofFloor, l.isProofFloorPending = math.MaxUint64, false
	}
}

// noteStatusAfterLoss lets lines go again statusResyncGap after the first
// reply that follows an expired `?`. A firmware deaf for longer than the
// expiry (a long handler) may hold the expired `?` and the next one in its
// FIFO, the second truncated, and its parser then swallows the next frame.
func (l *Link) noteStatusAfterLoss(now time.Time) {
	if l.isStatusLost {
		l.isStatusLost = false
		l.statusResync = now.Add(statusResyncGap)
		l.isProofFloorPending = true
	}
}

// pump writes every frame the gate allows now, then arms the gate timer for
// the next moment the answer can change on its own.
func (l *Link) pump() {
	l.serveDiag(time.Now())
	for l.writeNext(time.Now()) {
	}
	l.armGate(time.Now())
}

// writeNext writes (or grants) the most urgent thing the gate allows and
// reports whether it did, so pump can look again.
func (l *Link) writeNext(now time.Time) bool {
	l.expireStatus(now)
	l.expireQueue(now)
	l.expireDiagRead(now)
	l.dropStaleOOB()
	l.expireHeldPriority(now)
	l.expireAbortDrain(now)
	l.releaseHeldPriority()
	l.replayRealtime(now)
	// A `*` read is out of band: it waits for no line, line hold or
	// input blackout, only for the gate like any A1 byte.
	if l.isStarRead() {
		if isDue, _ := l.diagReadDue(now); isDue {
			l.startDiagRead()
		}
	}
	if l.conn == nil || now.Before(l.quietUntil) {
		return false
	}
	isPollDue := l.poll.isPending && l.session == nil && !l.isDecompressing() && l.unanswered == nil && !now.Before(l.poll.deadline)
	if isPollDue && l.poll.isDeferred {
		if i := slices.IndexFunc(l.oob, func(o *oobFrame) bool { return o.isUrgent }); i >= 0 {
			return l.writeOOB(i)
		}
		return l.writePoll()
	}
	// Pending out-of-band frames go before any `?` once the unanswered one
	// is answered or expired; while it is pending, each waits at most
	// OutOfBandWaitMax, so a `?` that is never answered cannot hold a halt.
	if len(l.oob) != 0 && (l.unanswered == nil || !now.Before(l.oob[0].queued.Add(l.cfg.OutOfBandWaitMax))) {
		return l.writeOOB(0)
	}
	if isPollDue {
		return l.writePoll()
	}
	if l.session != nil {
		return l.writeSession()
	}
	// A line or a B0 makes the firmware print, so it waits for the pending
	// status reply, the transaction before it, and the text the firmware
	// prints after a transfer.
	// A grant also waits out a pending priority re-send, which must not land
	// inside the transfer, a draining abort (a B0 then is useless on stock
	// and freezes halt on Community Firmware) and a held priority line.
	// The extractor-off line owed after a stock halt goes ahead of every
	// client line and grant (extoff.go).
	isExtOffDue := l.isExtOffDue()
	// An OpenIdle grant also waits for a fresh status, which shows whether
	// a job runs (isAwaitingStatus).
	isOpenWaiting := !isExtOffDue && l.pendingOpen != nil && l.halt == nil && l.pendingPriority == nil && l.heldPriority == nil &&
		!l.isAwaitingStatus(now)
	// The gateway's own A2 diagnose read goes only when no client line waits.
	isReadDue := false
	if !isExtOffDue && !isOpenWaiting && len(l.queue) == 0 && !l.isStarRead() {
		isReadDue, _ = l.diagReadDue(now)
	}
	if !isExtOffDue && !isOpenWaiting && len(l.queue) == 0 && !isReadDue {
		// A priority line's hold outlives an empty queue: the line queued
		// next still meets its handler.
		if !l.lineHold.After(now) {
			l.lineHold = time.Time{}
		}
		return false
	}
	if !isExtOffDue && !isOpenWaiting && !isReadDue && !l.isHeadReady(l.queue[0], now) {
		return false
	}
	if l.cur != nil || l.unanswered != nil || now.Before(l.sessionEnded.Add(l.cfg.AfterSessionGap)) ||
		l.isStatusLost || now.Before(l.statusResync) || l.isLineHeld(now) {
		return false
	}
	// It also waits for an out-of-band frame's handler, which may still be
	// busy or printing (abort's reply). The hold counts from the first such
	// frame, like a poll's deferral, so a keepalive stream cannot starve it;
	// a priority line restarts it when written (queuePriority).
	if l.lineHold.IsZero() {
		l.lineHold = l.lastOOB.Add(l.cfg.PollAfterOutOfBand)
	}
	if now.Before(l.lineHold) {
		return false
	}
	l.lineHold = time.Time{}
	if isExtOffDue {
		l.startExtOff()
		return true
	}
	if isOpenWaiting {
		l.grantOpen()
		return true
	}
	if isReadDue {
		l.startDiagRead()
		return true
	}
	t := l.queue[0]
	l.queue[0] = nil
	l.queue = l.queue[1:]
	l.start(t)
	return true
}

// isHeadReady reports whether the line at the head of the queue may be
// started once the gate opens. A line that needs an end marker or the status
// end waits until the firmware kind is known (the next 81 runs pump): stock
// and Community Firmware end it differently, and the wrong way corrupts it
// (start). A continuous jog waits for a fresh Idle status that answers a `?`
// written after the last line: a jog line the firmware held behind a step
// (a move that ended its transaction on ok at once) would start when that
// step ends, after the release byte had already been read.
func (l *Link) isHeadReady(t *txn, now time.Time) bool {
	if t.rule.NeedsMarker() && l.firmware == proto.FirmwareUnknown {
		return false
	}
	if !t.isJog {
		return true
	}
	return l.lastStatusSeq > l.lastLineSeq && l.freshState(now) == idleState
}

// Hold names, given as the reason when a line or grant a hold kept waiting
// is refused busy (docs/design.md "Community Firmware support", "Holds").
const (
	blackoutHoldName     = "input-blackout hold"
	drainHoldName        = "drain hold"
	priorityLineHoldName = "priority-line hold"
	blockingLineHoldName = "blocking-line hold"
)

// isLineHeld reports a hold of A2 lines and B0 grants on Community Firmware
// or an unknown kind: the input blackout, or a drain (docs/design.md
// "Community Firmware support", "Holds").
func (l *Link) isLineHeld(now time.Time) bool {
	return l.lineHoldName(now) != ""
}

// lineHoldName names the hold isLineHeld reports, or returns "".
func (l *Link) lineHoldName(now time.Time) string {
	switch {
	case l.isBlackoutHeld(now):
		return blackoutHoldName
	case l.isDrainHeld(now):
		return drainHoldName
	}
	return ""
}

// waitReason names what kept a queued line or, with isGrant, a transfer
// grant waiting past its limit. A pending or held priority line holds back
// only the grant (writeNext). Another client's continuous jog is not a slow
// reply: it lasts as long as its button is held.
// Precedence: transfer, halt, line hold, priority line (grant), slow reply, else queue wait.
func (l *Link) waitReason(now time.Time, isGrant bool) string {
	switch {
	case l.session != nil:
		return transferRunningReason
	case l.halt != nil:
		return haltPendingReason
	}
	if name := l.lineHoldName(now); name != "" {
		return name
	}
	switch {
	case isGrant && (l.pendingPriority != nil || l.heldPriority != nil):
		return priorityLineHoldName
	case l.cur != nil && !l.cur.isJog:
		return slowReplyReason
	}
	return QueueWaitReason
}

// isDrainHeld reports an abort or suspend draining the motion queue in
// Wait, the only state that blocks the main loop for a known step (only
// abort and suspend set it, 22/modules/utils/player/Player.cpp:771,1323,
// and both drains end on their own or on a halt). Home is not held: it also
// shows a latched hard limit after $X, which only a jog or $H can clear
// (22/libs/Kernel.cpp:254-269, 22/modules/tools/endstops/Endstops.cpp:543-560,600-628,1756-1759).
// Tool is not held either: the Air's manual tool change waits there
// without blocking the main loop, and M490.2 ends it
// (22/libs/Kernel.cpp:265,298, 22/modules/tools/atc/ATCHandler.cpp:2652-2656).
//
// A suspend prints its reply before it sets Wait (Player.cpp:1321-1323), so
// until a status answers a `?` written after the last abort or suspend, the
// drain it may have started is held too; on Community Firmware that `?` is
// decoded only after the line was taken up. A taken abort is held until it
// ends (noteDrainStatus), Wait or not: 2.3.0c never shows Wait for it, and
// its M5 dwell blocks the main loop after Wait on both releases.
func (l *Link) isDrainHeld(now time.Time) bool {
	if l.firmware == proto.FirmwareStock {
		return false
	}
	if p := l.pendingPriority; p != nil && p.isDraining {
		return true
	}
	if l.lastStatusSeq < l.drainSeq {
		return true
	}
	return l.freshState(now) == waitState
}

// replayRealtime writes again, once the input-blackout hold has ended, the
// `!`, `~` and 0x19 written while it ran, which the firmware may have
// dropped. Only the last `!` or `~` counts, and a 0x19 is written only if
// it can still end a jog (realtime).
func (l *Link) replayRealtime(now time.Time) {
	r := l.blackout.replay
	if len(r) == 0 || l.isBlackoutHeld(now) {
		return
	}
	l.blackout.replay = nil
	last := -1
	for i, rb := range r {
		if rb.b != jogStop {
			last = i
		}
	}
	for i, rb := range r {
		if (rb.b == jogStop && !l.isJogStopWanted(now)) || (rb.b != jogStop && i != last) {
			continue
		}
		origin := rb.origin
		l.queueOOB(&oobFrame{
			f:        frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{rb.b}},
			isUrgent: rb.b != cycleStart,
			kind:     "realtime byte after the input blackout",
			origin:   &origin,
		})
	}
}

// noteReplay records a realtime byte written while the input-blackout hold
// runs; the halt loop re-sends 0x18 on its own.
func (l *Link) noteReplay(o *oobFrame, now time.Time) {
	if o.f.Type != frame.TypeCtrlSingle || o.origin == nil || !l.isBlackoutHeld(now) {
		return
	}
	switch b := o.f.Payload[0]; b {
	case feedHold, cycleStart, jogStop:
		l.blackout.replay = append(l.blackout.replay, replayByte{b: b, origin: *o.origin})
	}
}

func (l *Link) dropStaleOOB() {
	l.oob = slices.DeleteFunc(l.oob, func(o *oobFrame) bool { return o.isStale != nil && o.isStale() })
}

func (l *Link) writeOOB(i int) bool {
	o := l.oob[i]
	l.oob = slices.Delete(l.oob, i, i+1)
	if l.unanswered != nil {
		// Only the wait limit lets a frame past an unanswered `?`; how long
		// it waited is what a slow halt on hardware comes down to.
		l.log.Debug("out-of-band frame written before the pending status reply",
			"type", o.f.Type, "waited", time.Since(o.queued))
	}
	if l.write(o.f, oobOrigin(o.origin)) {
		l.lastOOB = time.Now()
		l.noteReplay(o, l.lastOOB)
		if o.sent != nil {
			o.sent()
		}
		l.logOrigin(o)
	}
	return true
}

const originLogMessage = "wrote out-of-band frame"

// logOrigin records who caused a logged out-of-band frame, so an unexplained
// feed hold can be traced to a device.
func (l *Link) logOrigin(o *oobFrame) {
	if o.kind == "" {
		return
	}
	attrs := []any{"kind", o.kind}
	switch o.f.Type {
	case frame.TypeCtrlSingle:
		attrs = append(attrs, "byte", fmt.Sprintf("%#02x", o.f.Payload[0]))
	case frame.TypeCtrlMulti:
		attrs = append(attrs, "line", string(o.f.Payload))
	}
	if o.origin == nil {
		attrs = append(attrs, "origin", gatewayOrigin)
	} else {
		attrs = append(attrs, "client", o.origin.Client, "remote", o.origin.Remote)
	}
	l.log.Info(originLogMessage, attrs...)
}

func (l *Link) writePoll() bool {
	l.poll = pollState{}
	if l.write(frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{'?'}}, trace.OriginGateway) {
		l.unanswered = &pollRecord{seq: l.wseq, at: time.Now()}
		if l.isProofFloorPending {
			l.isProofFloorPending = false
			l.proofFloor = l.wseq
		}
	}
	return true
}

// writeSession writes the session's next frame; the transfer protocol is
// lock-step and polls are paused, so nothing else is outstanding.
func (l *Link) writeSession() bool {
	if len(l.sessionOut) == 0 {
		return false
	}
	w := l.sessionOut[0]
	l.sessionOut[0] = nil
	l.sessionOut = l.sessionOut[1:]
	if w.s != l.session || !l.write(w.f, clientOrigin(w.s.owner)) {
		w.result <- ErrCancelled
		return true
	}
	l.noteSessionB0(w.s, w.f)
	w.result <- nil
	return true
}

// failSessionWrites answers session writes that will not happen.
func (l *Link) failSessionWrites() {
	for _, w := range l.sessionOut {
		w.result <- ErrCancelled
	}
	l.sessionOut = nil
}

// armGate wakes Run when a deferred write may become allowed without any
// other event: a status expiry, an out-of-band wait ending, a poll
// deferral, the post-cancel gap, the after-session gap, the line hold or
// the resync after a lost status reply.
func (l *Link) armGate(now time.Time) {
	var next time.Time
	consider := func(t time.Time) {
		if t.After(now) && (next.IsZero() || t.Before(next)) {
			next = t
		}
	}
	if l.conn != nil {
		if l.unanswered != nil {
			consider(l.unanswered.at.Add(l.cfg.StatusAnswerExpiry))
			if len(l.oob) != 0 {
				consider(l.oob[0].queued.Add(l.cfg.OutOfBandWaitMax))
			}
		}
		if l.poll.isPending {
			consider(l.poll.deadline)
		}
		consider(l.quietUntil)
		isReadDue, readAt := l.diagReadDue(now)
		consider(readAt)
		isReadDue = isReadDue && !l.isStarRead()
		for _, t := range l.queue {
			if t.isJog {
				consider(t.queued.Add(l.cfg.JogQueueMax))
			}
		}
		if len(l.queue) != 0 || l.pendingOpen != nil || isReadDue || l.isExtOffDue() {
			consider(l.sessionEnded.Add(l.cfg.AfterSessionGap))
			consider(l.lineHold)
			consider(l.statusResync)
		}
		if len(l.queue) != 0 || l.pendingOpen != nil || l.heldPriority != nil || len(l.blackout.replay) != 0 {
			consider(l.blackout.until)
		}
		if h := l.heldPriority; h != nil {
			consider(h.heldAt.Add(heldPriorityLimit(h, l.cfg)))
		}
		if p := l.pendingPriority; p != nil && p.isDraining && l.firmware != proto.FirmwareStock {
			consider(p.drainFrom.Add(l.cfg.AbortDrainMax))
		}
	}
	if next.IsZero() {
		l.gate.Stop()
		return
	}
	l.gate.Reset(next.Sub(now))
}
