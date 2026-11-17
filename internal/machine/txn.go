package machine

import (
	"strings"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

// markerModulus keeps the marker short enough for proto's payload budget.
const markerModulus = 1000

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
	if fields := strings.Fields(t.text); len(fields) != 0 {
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
			l.priorities = nil
		}
	}
	if l.conn == nil {
		l.log.Warn("dropping line while the machine link is down", "client", t.client, "line", t.text)
		l.sink.Deliver(t.client, frame.Encode(frame.Text(lineLostText)))
		close(t.done)
		return
	}
	l.queue = append(l.queue, t)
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
			l.write(frame.Frame{Type: frame.TypeFileCancel})
			l.endSession()
		}
		if l.follow.client == clientID {
			l.follow = followUp{}
		}
	})
}

// FollowUp routes non-broadcast text outside transactions to clientID until
// quiet passes without any.
func (l *Link) FollowUp(clientID uint64, quiet time.Duration) {
	l.do(func() {
		l.follow = followUp{isSet: true, client: clientID, quiet: quiet, until: time.Now().Add(quiet)}
	})
}

// advance gives a free link to a waiting session first (a transfer client
// is blocked on it), otherwise starts the next queued transaction.
func (l *Link) advance() {
	if l.conn == nil || l.cur != nil || l.session != nil {
		return
	}
	if l.pendingOpen != nil && l.halt == nil {
		l.grantOpen()
		return
	}
	if len(l.queue) == 0 {
		return
	}
	t := l.queue[0]
	l.queue[0] = nil
	l.queue = l.queue[1:]
	l.start(t)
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
	if !l.writeLine(payload) {
		return
	}
	t.seq = l.wseq
	t.deadline = time.AfterFunc(t.rule.Limit, func() {
		l.post(l.reqs, func() {
			if l.cur == t {
				l.log.Warn("transaction timed out", "client", t.client, "line", t.text, "limit", t.rule.Limit)
				l.endTxn(t)
			}
		})
	})
}

func (l *Link) endTxn(t *txn) {
	if t.deadline != nil {
		t.deadline.Stop()
	}
	l.cur = nil
	close(t.done)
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
