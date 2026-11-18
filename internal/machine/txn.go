package machine

import (
	"slices"
	"strings"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
	"github.com/V2arK/carvera-gateway/internal/trace"
)

const (
	// markerModulus keeps the marker short enough for proto's payload budget.
	markerModulus = 1000
	// maxQueuedPerClient bounds one client's waiting lines, so a client that
	// keeps sending while the machine is slow cannot build a backlog that
	// runs long after the operator stopped asking for it.
	maxQueuedPerClient = 32
)

// txn is one queued A2 line and the machine output up to its end rule.
type txn struct {
	client uint64
	text   string
	rule   proto.EndRule
	acc    proto.Accum
	done   chan struct{}

	isMarked bool
	marker   uint64
	// seq is the write sequence of the line, to tell whether a halt came after it.
	seq uint64
	// isDiscarded is set when the client went away; its output is dropped
	// but the transaction still runs to its end so the output is not
	// mistaken for the next one's.
	isDiscarded bool
	deadline    *time.Timer
	quietGen    uint64
	// queued is when the line entered the queue, for QueueMaxWait.
	queued time.Time
	// isGateway marks the link's own diagnose read: its output is routed as
	// if no transaction were in flight.
	isGateway bool
}

// followUp routes non-broadcast text outside transactions to the client of
// a finished transfer, whose result the firmware prints afterwards.
type followUp struct {
	isSet  bool
	client uint64
	quiet  time.Duration
	until  time.Time
}

func (f followUp) active(now time.Time) bool { return f.isSet && now.Before(f.until) }

// Submit queues one normalised A2 line for clientID. The returned channel
// closes when its transaction ends (or is dropped).
func (l *Link) Submit(clientID uint64, text string) <-chan struct{} {
	t := &txn{client: clientID, text: text, rule: proto.EndRuleFor(text), done: make(chan struct{})}
	if !l.post(l.reqs, func() { l.enqueue(t) }) {
		close(t.done)
	}
	return t.done
}

func (l *Link) enqueue(t *txn) {
	if proto.IsDiagnose(t.text) {
		// Only the gateway writes diagnose: a client's 82 would otherwise
		// be taken by the shared cache and its line wait out its limit.
		l.requestDiag(t.client)
		close(t.done)
		return
	}
	if l.session != nil && !l.session.isMachineDone && !l.session.isQueueAllowed {
		// A transfer can hold the link for minutes; a jog or play that ran
		// when it ends would move the machine long after the operator asked.
		// The stock firmware drops lines during a transfer the same way.
		// Once the machine has ended the transfer, the session only relays
		// its closing text, and the transfer's own client may already send
		// its next line, so lines queue again; likewise behind a short
		// session the gateway runs on its own (AllowQueue).
		l.refuseBusy(t, "transfer running")
		return
	}
	fields := strings.Fields(t.text)
	waiting := 0
	for _, q := range l.queue {
		if q.client != t.client {
			continue
		}
		// Only queries are deduplicated (repeated polls while the machine is
		// slow): a macro arrives as one frame per line, and its repeated
		// motion lines must all run.
		if q.text == t.text && isIdempotentQuery(fields) {
			l.log.Debug("dropping query already queued by the client", "client", t.client, "line", t.text)
			close(t.done)
			return
		}
		waiting++
	}
	if waiting >= maxQueuedPerClient && !isUnlock(fields) {
		l.refuseClient(t.client, "client queue full")
		l.refuseBusy(t, "client queue full")
		return
	}
	if len(fields) != 0 {
		switch strings.ToUpper(fields[0]) {
		case "$X", "M999":
			// The operator has seen the halt and is unlocking; the unlock
			// must not wait behind a command the halt cut short.
			if l.halt != nil {
				l.log.Info("halt loop ended by unlock", "client", t.client)
				l.endHaltedTxn()
				l.halt = nil
			}
		case "PLAY":
			// A new job makes any pending abort/suspend/resume re-send wrong.
			l.pendingPriority = nil
		}
	}
	if l.conn == nil {
		l.log.Warn("dropping line while the machine link is down", "client", t.client, "line", t.text)
		l.sink.Deliver(t.client, frame.Encode(frame.Text(lineLostText)))
		close(t.done)
		return
	}
	t.queued = time.Now()
	l.queue = append(l.queue, t)
}

// refuseBusy answers a line that will not be sent with the firmware's own
// busy error, which the controllers already show to the operator.
func (l *Link) refuseBusy(t *txn, reason string) {
	l.log.Info("refusing line: machine busy", "reason", reason, "client", t.client, "line", t.text)
	l.sink.Deliver(t.client, frame.Encode(frame.Text(BusyText)))
	close(t.done)
}

// refuseClient refuses every queued (not yet written) line of clientID. A
// refusal of one line takes the rest of that client's lines with it, so a
// macro sent as a burst never runs half-way.
func (l *Link) refuseClient(clientID uint64, reason string) {
	kept := l.queue[:0]
	for _, t := range l.queue {
		if t.client == clientID {
			l.refuseBusy(t, reason)
			continue
		}
		kept = append(kept, t)
	}
	clear(l.queue[len(kept):])
	l.queue = kept
}

// expireQueue refuses lines that waited longer than QueueMaxWait, with all
// other queued lines of the same client: a jog or spindle command that runs
// long after it was sent is worse than none. Time behind a blocking command
// does not count, because lines queued after $H or M6 are meant to run when
// it finishes.
func (l *Link) expireQueue(now time.Time) {
	if len(l.queue) == 0 || (l.cur != nil && l.cur.rule.Limit == proto.LongLimit) {
		return
	}
	var stale []uint64
	for _, t := range l.queue {
		since := t.queued
		if l.longEnded.After(since) {
			since = l.longEnded
		}
		if now.Sub(since) > l.cfg.QueueMaxWait && !slices.Contains(stale, t.client) {
			stale = append(stale, t.client)
		}
	}
	for _, c := range stale {
		l.refuseClient(c, "line waited too long")
	}
}

// isIdempotentQuery reports whether a line only reads machine state, so a
// second copy queued behind the first adds nothing.
func isIdempotentQuery(fields []string) bool {
	if len(fields) != 1 {
		return false
	}
	switch strings.ToLower(fields[0]) {
	case "version", "model", "ftype", "time", "diagnose":
		return true
	default:
		return false
	}
}

// isUnlock reports $X or M999: the operator clearing a halt must not be
// refused because the client's queue is full.
func isUnlock(fields []string) bool {
	if len(fields) == 0 {
		return false
	}
	switch strings.ToUpper(fields[0]) {
	case "$X", "M999":
		return true
	default:
		return false
	}
}

// Forget drops a disconnected client's queued lines, silences its in-flight
// transaction, cancels its transfer and ends its follow-up route. Nothing is
// delivered to clientID after Forget returns.
func (l *Link) Forget(clientID uint64) {
	l.do(func() {
		kept := l.queue[:0]
		for _, t := range l.queue {
			if t.client == clientID {
				close(t.done)
				continue
			}
			kept = append(kept, t)
		}
		clear(l.queue[len(kept):])
		l.queue = kept
		if l.cur != nil && l.cur.client == clientID {
			l.cur.isDiscarded = true
		}
		if p := l.pendingOpen; p != nil && p.client == clientID {
			l.pendingOpen = nil
			p.finish(nil, ErrBusy)
		}
		if s := l.session; s != nil && s.owner == clientID {
			l.log.Info("cancelling transfer of departed client", "client", clientID)
			l.queueOOB(&oobFrame{f: frame.Frame{Type: frame.TypeFileCancel}, kind: kindB5, origin: &Origin{Client: clientID}})
			l.endSession()
		}
		if l.follow.client == clientID {
			l.follow = followUp{}
		}
		l.forgetDiag(clientID)
	})
}

// FollowUp routes non-broadcast text outside transactions to clientID until
// quiet passes without any.
func (l *Link) FollowUp(clientID uint64, quiet time.Duration) {
	l.do(func() {
		l.follow = followUp{isSet: true, client: clientID, quiet: quiet, until: time.Now().Add(quiet)}
	})
}

func (l *Link) start(t *txn) {
	payload := t.text
	if t.rule.NeedsMarker() {
		t.isMarked = true
		t.marker = l.markerN % markerModulus
		l.markerN++
		payload += "\n" + proto.MarkerLine(t.marker)
	}
	l.cur = t
	origin := clientOrigin(t.client)
	if t.isGateway {
		origin = trace.OriginGateway
	}
	if !l.writeLine(payload, origin) {
		return
	}
	t.seq = l.wseq
	l.noteJobLine(t)
	t.deadline = time.AfterFunc(t.rule.Limit, func() {
		l.post(l.reqs, func() {
			if l.cur != t {
				return
			}
			if t.isGateway {
				// Expected during a dwell; the read stays outstanding.
				l.log.Debug("diagnose read not answered yet; queue moves on", "after", t.rule.Limit)
			} else {
				l.log.Warn("transaction timed out", "client", t.client, "line", t.text, "limit", t.rule.Limit)
			}
			l.endTxn(t)
		})
	})
}

func (l *Link) endTxn(t *txn) {
	if t.deadline != nil {
		t.deadline.Stop()
	}
	if t.rule.Limit == proto.LongLimit {
		l.longEnded = time.Now()
	}
	l.cur = nil
	close(t.done)
	if !t.isGateway && proto.IsDiagTrigger(t.text) {
		l.diagTrigger("line ended")
	}
}

// abortTxns ends the in-flight and queued transactions after link loss.
func (l *Link) abortTxns() {
	if l.cur != nil {
		l.endTxn(l.cur)
	}
	for _, t := range l.queue {
		close(t.done)
	}
	l.queue = nil
}

// routeTxn handles machine output while a transaction is in flight.
func (l *Link) routeTxn(f frame.Frame, wire []byte) {
	t := l.cur
	if f.Type == frame.TypeText {
		if n, ok := proto.IsMarkerReply(f.Payload); ok && t.isMarked && n == t.marker {
			l.endTxn(t)
			return
		}
		if proto.IsStaleMarker(f.Payload) {
			return
		}
	}
	if isTransferFrame(f.Type) {
		l.log.Debug("dropping machine transfer frame outside a session", "type", f.Type)
		return
	}
	ended := t.rule.Done(&t.acc, f)
	if f.Type == frame.TypeText && proto.IsBroadcastText(f.Payload) {
		l.sink.Broadcast(wire)
	} else {
		l.deliverCur(wire)
	}
	if ended {
		l.endTxn(t)
		return
	}
	l.noteOutput(t)
}

func (l *Link) deliverCur(wire []byte) {
	if !l.cur.isDiscarded {
		l.sink.Deliver(l.cur.client, wire)
	}
}

// noteOutput restarts the error-tail quiet timer: after an error line the
// firmware may or may not print the halt text, so silence ends the command.
func (l *Link) noteOutput(t *txn) {
	if !t.acc.ErrorPending() {
		return
	}
	t.quietGen++
	gen := t.quietGen
	time.AfterFunc(l.cfg.Quiet, func() {
		l.post(l.reqs, func() {
			if l.cur == t && t.quietGen == gen {
				l.endTxn(t)
			}
		})
	})
}
