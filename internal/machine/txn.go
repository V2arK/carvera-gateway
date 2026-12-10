package machine

import (
	"fmt"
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
	// jogEndText ends a continuous jog for its requester. Community
	// Controller re-enables continuous jog only on this line
	// (CC/Controller.py:1802-1810,2083-2095), and the firmware ends its own
	// refused jogs with it after the error text
	// (22/modules/utils/simpleshell/SimpleShell.cpp:2838-2839,2882-2898).
	jogEndText = "^Y\n"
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
	// isStatusEnded marks a line written alone on Community Firmware, ended
	// by the first status that answers a `?` written after it; isCatEnded a
	// `cat` there, ended by quiet (start).
	isStatusEnded bool
	isCatEnded    bool
	catGen        uint64
	// catNotBefore is when a `cat -d <s>` ends its delay; output during the
	// delay (the idle loop runs) does not end it earlier.
	catNotBefore time.Time
	// isJog marks a continuous jog (`$J -c`).
	isJog bool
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
	// isGateway marks the link's own lines. The diagnose read's output is
	// routed as if no transaction were in flight; a marked line's output up
	// to its marker reaches no client (routeGatewayLine).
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

// lateReplies remembers text-prefix transactions that timed out while their
// reply may still come, so that reply reaches its requester instead of the
// next transaction or every client. Both maps are keyed by end-rule prefix.
type lateReplies struct {
	records map[string]lateRecord
	drops   map[string]lateDrop
}

// lateRecord is one timed-out query's owed reply. isGone marks a requester
// that has left, isGateway a gateway line: the reply is dropped, not
// broadcast.
type lateRecord struct {
	client    uint64
	isGone    bool
	isGateway bool
	until     time.Time
}

// lateDrop counts owed replies that a later same-prefix transaction made
// redundant: it took whichever reply came first, so one more is a duplicate.
type lateDrop struct {
	n     int
	until time.Time
}

// Submit queues one normalised A2 line for clientID. The returned channel
// closes when its transaction ends (or is dropped).
func (l *Link) Submit(clientID uint64, text string) <-chan struct{} {
	t := &txn{client: clientID, text: text, rule: proto.EndRuleFor(text), done: make(chan struct{}), isJog: proto.IsContinuousJog(text)}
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
	if l.isDecompressing() {
		// Before the unlock handling below: a refused $X must not end the
		// halt loop.
		l.refuseBusy(t, decompressReason, "machine decompressing an upload")
		return
	}
	if t.isJog && l.isStopRemembered(t.client, time.Now()) {
		// The release came before its own press; written now, the jog would
		// start after the operator let go.
		l.refuseBusy(t, QueueWaitReason, "stop byte came before the continuous jog")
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
		l.refuseBusy(t, transferRunningReason, "transfer running")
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
		l.refuseClient(t.client, QueueWaitReason, "client queue full")
		l.refuseBusy(t, QueueWaitReason, "client queue full")
		return
	}
	if isUnlock(fields) && l.halt != nil {
		// The operator has seen the halt and is unlocking; the unlock must
		// not wait behind a command the halt cut short.
		l.log.Info("halt loop ended by unlock", "client", t.client)
		l.endHaltedTxn()
		l.halt = nil
		// The firmware ignores player commands until this unlock runs, and
		// the operator decides again after it.
		l.clearPriorityLines()
	}
	if proto.IsPlayLine(t.text) {
		// A new job makes any pending abort/suspend/resume re-send, or a
		// held one, wrong.
		if h := l.heldPriority; h != nil {
			l.refusePriority(h, h.word+" not sent: a new job was started"+priorityHaltStopsText, "new job started")
		}
		l.pendingPriority, l.heldPriority = nil, nil
	}
	if l.conn == nil {
		l.log.Warn("dropping line while the machine link is down", "client", t.client, "line", t.text)
		l.sink.Deliver(t.client, frame.Encode(frame.Text(lineLostText)))
		l.endJogFor(t)
		close(t.done)
		return
	}
	t.queued = time.Now()
	l.queue = append(l.queue, t)
}

// refuseBusy answers a line that will not be sent with the gateway's busy
// refusal giving reason; why, more detailed, is only logged. A refused
// continuous jog then gets its end line too.
func (l *Link) refuseBusy(t *txn, reason, why string) {
	l.log.Info("refusing line: machine busy", "reason", reason, "why", why, "client", t.client, "line", t.text)
	l.sink.Deliver(t.client, frame.Encode(frame.Text(BusyRefusal(reason))))
	l.endJogFor(t)
	close(t.done)
}

// endJogFor gives a continuous jog that the firmware did not end with "^Y"
// that line, after its error text, so the requester's controller lets the
// operator jog again.
func (l *Link) endJogFor(t *txn) {
	if t.isJog && !t.isDiscarded {
		l.sink.Deliver(t.client, frame.Encode(frame.Text(jogEndText)))
	}
}

// refuseClient refuses every queued (not yet written) line of clientID. A
// refusal of one line takes the rest of that client's lines with it, so a
// macro sent as a burst never runs half-way.
func (l *Link) refuseClient(clientID uint64, reason, why string) {
	kept := l.queue[:0]
	for _, t := range l.queue {
		if t.client == clientID {
			l.refuseBusy(t, reason, why)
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
// it finishes. A continuous jog has its own, shorter limit.
func (l *Link) expireQueue(now time.Time) {
	l.expireJogs(now)
	if len(l.queue) == 0 || (l.cur != nil && l.cur.rule.IsBlocking()) {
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
	reason := l.waitReason(now, false)
	for _, c := range stale {
		l.refuseClient(c, reason, "line waited too long")
	}
}

// expireJogs refuses each continuous jog that waited JogQueueMax, also
// behind a blocking line or while waiting for a fresh Idle status: the
// firmware starts a jog line even after the stop byte once 500 ms have
// passed (22/modules/utils/simpleshell/SimpleShell.cpp:2797-2806), so a late
// one would move the machine after the operator let go.
func (l *Link) expireJogs(now time.Time) {
	kept := l.queue[:0]
	for _, t := range l.queue {
		if t.isJog && !now.Before(t.queued.Add(l.cfg.JogQueueMax)) {
			l.refuseBusy(t, QueueWaitReason, "continuous jog not written in time")
			continue
		}
		kept = append(kept, t)
	}
	clear(l.queue[len(kept):])
	l.queue = kept
}

// isIdempotentQuery reports whether a line only reads machine state, so a
// second copy queued behind the first adds nothing.
func isIdempotentQuery(fields []string) bool {
	if len(fields) != 1 {
		return false
	}
	switch strings.ToLower(fields[0]) {
	case "version", "model", "ftype", "time":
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

// Forget drops a disconnected client's queued lines and held resume,
// silences its in-flight transaction and late replies, cancels its transfer,
// ends its follow-up route and drops its diagnose view and pending diagnose
// request.
// A held abort or suspend still acts. Nothing is delivered to clientID
// after Forget returns.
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
		l.forgetDecompressOwner(clientID)
		for prefix, r := range l.late.records {
			if r.client == clientID {
				r.isGone = true
				l.late.records[prefix] = r
			}
		}
		if h := l.heldPriority; h != nil && h.origin.Client == clientID {
			if h.word == resumeWord {
				// It would start motion for an operator who has left.
				l.log.Info("dropping held resume of departed client", "client", clientID)
				l.heldPriority = nil
			} else {
				h.isSenderGone = true
			}
		}
		delete(l.stopAt, clientID)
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

// start writes t and arms its end. A line without a recognisable end is
// ended per firmware (pump only starts one once the kind is known):
//   - stock 1.0.8 gets the combined frame "<cmd>\necho gw<N>": the firmware
//     splits it into two console lines and echoes the marker after the
//     command's output. Two frames would not do: only 16 bytes survive in its
//     receive FIFO while a handler such as config-set is deaf.
//   - Community Firmware takes an A2 as one console line, so the marker would
//     become the command's arguments. The line goes alone and a `?` right
//     after it; the firmware decodes that `?` only once it has taken up the
//     line (22/modules/communication/SerialConsole.cpp:196-204,259-270,386-392),
//     so its 81 follows the output of a handler that does not wait. A separate
//     marker A2 would be decoded inside a blocking step (a buffered M495 at
//     play, a full motion queue) and freeze status and halt until it ends.
//   - `cat` on Community Firmware pumps the idle loop while it prints, and
//     waits first with `-d <s>` (22/modules/utils/simpleshell/SimpleShell.cpp:778-781,796-814),
//     so it ends CatQuiet after its last output instead.
//
// A continuous jog gets neither: it answers status while it runs and ends on
// its own "^Y" (proto.EndRuleFor).
func (l *Link) start(t *txn) {
	payload := t.text
	limit := l.replyLimit(t.rule, time.Now())
	catDelay := proto.CatDelay(t.text)
	switch {
	case !t.rule.NeedsMarker():
	case l.firmware == proto.FirmwareStock:
		t.isMarked = true
		t.marker = l.markerN % markerModulus
		l.markerN++
		payload += "\n" + proto.MarkerLine(t.marker)
	case proto.IsCat(t.text):
		t.isCatEnded = true
		limit += catDelay
	default:
		t.isStatusEnded = true
	}
	l.cur = t
	l.supersedeLate(t, time.Now())
	origin := clientOrigin(t.client)
	if t.isGateway {
		origin = trace.OriginGateway
	}
	if !l.writeLine(payload, origin) {
		return
	}
	t.seq = l.wseq
	l.noteJobLine(t)
	l.endHaltEpisode(t)
	if t.isStatusEnded {
		// Not the ticker, nor the deferral after out-of-band frames: the
		// `?` must follow the line so its reply marks the end.
		l.poll = pollState{isPending: true, deadline: time.Now()}
	}
	if t.isCatEnded {
		t.catNotBefore = time.Now().Add(catDelay)
		l.armCatQuiet(t, catDelay+l.cfg.CatQuiet)
	}
	t.deadline = time.AfterFunc(limit, func() {
		l.post(l.reqs, func() {
			if l.cur != t {
				return
			}
			switch {
			case t.isGateway && t.text == extOffLine:
				l.extOffTimedOut(time.Now())
			case t.isGateway:
				// Expected during a dwell; the read stays outstanding.
				l.log.Debug("diagnose read not answered yet; queue moves on", "after", t.rule.Limit)
			default:
				l.log.Warn("transaction timed out", "client", t.client, "line", t.text, "limit", limit)
				// Before endTxn, which gives a continuous jog its "^Y".
				l.noteTimeout(t, limit)
				l.noteLate(t, time.Now())
			}
			l.endTxn(t)
		})
	})
}

// replyLimit is the time limit a transaction is armed with. A short rule
// gets JobLimit while a job is playing: stock runs a console line only
// between file lines and M5 waits for the motion queue to drain, so a reply
// then comes after the move in progress (5.2-17 s seen). rule.Limit itself
// is left alone, so the blocking and queue rules are the same either way.
func (l *Link) replyLimit(rule proto.EndRule, now time.Time) time.Duration {
	if rule.Limit != proto.ShortLimit {
		return rule.Limit
	}
	if l.isJobPlaying(now) {
		return l.cfg.JobLimit
	}
	return l.cfg.ShortLimit
}

// noteTimeout tells the requester that its line got no reply within limit;
// the line may still run, and its reply may still come.
func (l *Link) noteTimeout(t *txn, limit time.Duration) {
	if t.isDiscarded {
		return
	}
	text := fmt.Sprintf(TimeoutNoticeFormat, int(limit.Round(time.Second)/time.Second))
	l.sink.Deliver(t.client, frame.Encode(frame.Text(text)))
}

// noteLate leaves a late record for a timed-out client line ended by a text
// prefix, also when its client has left (the reply is then dropped). Only
// such a reply can be told from the next line's output: a marked, ok or 84/85
// line leaves none, so a lost line cannot take the following lines' replies.
func (l *Link) noteLate(t *txn, now time.Time) {
	prefix := t.rule.TextPrefix()
	if prefix == "" || t.isGateway {
		return
	}
	if l.late.records == nil {
		l.late.records = make(map[string]lateRecord)
	}
	l.late.records[prefix] = lateRecord{client: t.client, isGone: t.isDiscarded, until: now.Add(proto.LongLimit)}
}

// supersedeLate turns the late record of t's prefix into a drop: t takes
// whichever same-prefix reply comes first, so when the late line was not
// lost the second reply is a duplicate.
func (l *Link) supersedeLate(t *txn, now time.Time) {
	prefix := t.rule.TextPrefix()
	if _, ok := l.late.records[prefix]; !ok {
		return
	}
	delete(l.late.records, prefix)
	if l.late.drops == nil {
		l.late.drops = make(map[string]lateDrop)
	}
	d := l.late.drops[prefix]
	d.n++
	d.until = now.Add(proto.LongLimit)
	l.late.drops[prefix] = d
}

// lateRecordFor finds the late record whose prefix starts a line of payload,
// forgetting records older than LongLimit.
func (l *Link) lateRecordFor(payload []byte, now time.Time) (string, lateRecord, bool) {
	for prefix, r := range l.late.records {
		if !now.Before(r.until) {
			delete(l.late.records, prefix)
			continue
		}
		if proto.HasLineWithPrefix(payload, prefix) {
			return prefix, r, true
		}
	}
	return "", lateRecord{}, false
}

// routeLate takes a late reply: one matching a late record goes to its
// requester even while a line of another prefix is in flight, whose own
// reply cannot match; one matching a drop outside any transaction is
// dropped. It reports whether it took f.
func (l *Link) routeLate(f frame.Frame, wire []byte, now time.Time) bool {
	if f.Type != frame.TypeText || proto.IsBroadcastText(f.Payload) {
		return false
	}
	if prefix, r, ok := l.lateRecordFor(f.Payload, now); ok {
		delete(l.late.records, prefix)
		if r.isGateway {
			l.log.Debug("dropping late reply to a gateway line", "prefix", prefix)
			return true
		}
		if r.isGone {
			l.log.Debug("dropping late reply of departed client", "client", r.client, "prefix", prefix)
			return true
		}
		l.sink.Deliver(r.client, wire)
		return true
	}
	if l.cur != nil && !l.cur.isGateway {
		return false
	}
	for prefix, d := range l.late.drops {
		if !now.Before(d.until) {
			delete(l.late.drops, prefix)
			continue
		}
		if !proto.HasLineWithPrefix(f.Payload, prefix) {
			continue
		}
		if d.n--; d.n == 0 {
			delete(l.late.drops, prefix)
		} else {
			l.late.drops[prefix] = d
		}
		l.log.Debug("dropping second reply to a timed-out query", "prefix", prefix)
		return true
	}
	return false
}

func (l *Link) endTxn(t *txn) {
	if t.deadline != nil {
		t.deadline.Stop()
	}
	if t.rule.IsBlocking() {
		l.longEnded = time.Now()
	}
	if t.isJog {
		l.lastJogEnd = time.Now()
		l.lastJogClient = t.client
		l.isLastJogOpen = !t.acc.JogEndSeen()
		if l.isLastJogOpen {
			l.endJogFor(t)
		}
	}
	l.cur = nil
	close(t.done)
	l.extOffTxnEnded(t)
	switch {
	case t.isGateway && t.text == extOffLine:
		l.diagTrigger("extractor turned off")
	case !t.isGateway && proto.IsDiagTrigger(t.text):
		l.diagTrigger("line ended")
	}
}

// abortTxns ends the in-flight and queued transactions after link loss.
func (l *Link) abortTxns() {
	if l.cur != nil {
		l.endTxn(l.cur)
	}
	for _, t := range l.queue {
		// The broadcast link-loss text is the error; a queued jog still
		// needs its end line.
		l.endJogFor(t)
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

// endOnStatus ends a status-ended transaction on the reply to a `?` written
// after its line (start). answered is the `?` this reply answered, if any.
func (l *Link) endOnStatus(answered *pollRecord) {
	if t := l.cur; answered != nil && t != nil && t.isStatusEnded && answered.seq > t.seq {
		l.endTxn(t)
	}
}

// armCatQuiet ends t once d passes without machine output.
func (l *Link) armCatQuiet(t *txn, d time.Duration) {
	t.catGen++
	gen := t.catGen
	time.AfterFunc(d, func() {
		l.post(l.reqs, func() {
			if l.cur == t && t.catGen == gen {
				l.endTxn(t)
			}
		})
	})
}

// noteOutput restarts the quiet timers: after an error line the firmware
// may or may not print the halt text, so silence ends the command; a `cat`
// on Community Firmware ends on silence too. Raw bytes count, because cat
// writes the file unframed (22/modules/communication/SerialConsole.cpp:295-302).
func (l *Link) noteOutput(t *txn) {
	if t.isCatEnded {
		l.armCatQuiet(t, max(0, time.Until(t.catNotBefore))+l.cfg.CatQuiet)
	}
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
