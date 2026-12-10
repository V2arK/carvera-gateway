package machine

import (
	"bytes"
	"slices"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

// Switch and sensor state exists only in the firmware's diagnose reply (an
// 82 frame), and each app reads it only for itself, so a switch changed
// from one device stays stale on the others. The link keeps one copy, shares
// reads among clients and, with Config.SyncClients, pushes changes
// (docs/design.md "Switch state (diagnose)").
//
// On Community Firmware a read is the A1 byte `*`, which the firmware
// answers from its idle loop with the same 82 frame as the console diagnose
// (22/libs/MakeraControl.h:13-14, 22/modules/communication/SerialConsole.cpp:234-240,376-383):
// an out-of-band frame through the gate, not a transaction, so neither a
// running step nor a line hold delays it. Stock reads with the A2 line;
// while the kind is unknown nothing is read.

const (
	diagnoseLine = "diagnose"
	// gatewayClient is the client id of the link's own lines: the diagnose
	// reads and the extractor-off line.
	gatewayClient = 0
	// diagFresh is how long a clean cached reply answers a client request
	// without a read: below the apps' 0.5 s popup poll, so inputs that change
	// without any trigger (endstops, probe, e-stop) are read on every poll.
	diagFresh = 400 * time.Millisecond
	// diagReadWait ends a read's transaction when its reply is late, so the
	// queue moves on; the read itself stays outstanding.
	diagReadWait = 500 * time.Millisecond
	// starRead is the A1 byte that asks Community Firmware for diagnose.
	starRead = '*'
	// diagRequestWait bounds how long a client request waits, counted from
	// the request; then it gets the last cached frame.
	diagRequestWait = 2 * time.Second
	// diagTriggerDelay lets a burst of triggers settle into one read.
	diagTriggerDelay = 150 * time.Millisecond

	diagExpiredMessage = "diagnose read unanswered; reading again allowed"
	// diagExpiredPlayingMessage logs a stock read that expired while a job
	// plays: the firmware is busy cutting, not failing.
	diagExpiredPlayingMessage = "diagnose read unanswered while a job plays; the next request or the end of the job reads again"
)

// diagState is the shared diagnose cache, owned by the Run goroutine.
type diagState struct {
	// wire is the last 82 frame as received, payload its payload, at its
	// arrival.
	wire    []byte
	payload []byte
	at      time.Time
	// isDirty is set by every trigger; gen counts triggers, so a read clears
	// the flag only if no trigger came after it was written.
	isDirty bool
	dirtyAt time.Time
	gen     uint64
	// read is the outstanding gateway read; lastRead is when the last one
	// was written, for the slow refresh.
	read     *diagRead
	lastRead time.Time
	// statusKey is the switch-related part of the last 81 frame; isPlaying
	// is whether it showed a job playing.
	statusKey    string
	hasStatusKey bool
	isPlaying    bool
	// isPushPending holds back a push while a transfer session runs.
	isPushPending bool
	clients       map[uint64]*diagClient
}

type diagRead struct {
	gen uint64
	at  time.Time
	// expiry is how long the read blocks the next one unanswered, by the
	// kind it was written for.
	expiry time.Duration
}

// diagClient is one connected client's view: the last 82 it received and
// its pending request.
type diagClient struct {
	last []byte
	req  *diagRequest
}

type diagRequest struct {
	// after is the client's last line sent before the request; the reply
	// waits for it to end, so it includes the client's own switch changes.
	after *txn
	timer *time.Timer
}

func (r *diagRequest) isReady() bool {
	if r.after == nil {
		return true
	}
	select {
	case <-r.after.done:
		return true
	default:
		return false
	}
}

// Join registers a client that may receive diagnose frames; with
// SyncClients, reads run only while at least one client is joined.
func (l *Link) Join(clientID uint64) {
	l.post(l.reqs, func() {
		l.pushCachedDiag(clientID)
		l.replayJob(clientID)
	})
}

// pushCachedDiag gives a joining client the cached frame with SyncClients,
// without a read: the patched app sends its first diagnose only once idle,
// and during a stock job no refresh reads for it.
func (l *Link) pushCachedDiag(clientID uint64) {
	c := l.diagClient(clientID)
	d := &l.diag
	if !l.cfg.SyncClients || d.wire == nil || c.req != nil || proto.DiagEqual(c.last, d.payload) {
		return
	}
	c.last = d.payload
	l.sink.Deliver(clientID, d.wire)
}

func (l *Link) diagClient(clientID uint64) *diagClient {
	if l.diag.clients == nil {
		l.diag.clients = make(map[uint64]*diagClient)
	}
	c := l.diag.clients[clientID]
	if c == nil {
		c = &diagClient{}
		l.diag.clients[clientID] = c
	}
	return c
}

// forgetDiag drops a departed client's diagnose view and pending request.
func (l *Link) forgetDiag(clientID uint64) {
	if c := l.diag.clients[clientID]; c != nil && c.req != nil {
		c.req.timer.Stop()
	}
	delete(l.diag.clients, clientID)
}

// Diagnose asks for clientID's diagnose reply. A request while the client
// already has one pending is dropped: the apps parse exactly one 82 per
// request.
func (l *Link) Diagnose(clientID uint64) {
	l.post(l.reqs, func() { l.requestDiag(clientID) })
}

func (l *Link) requestDiag(clientID uint64) {
	c := l.diagClient(clientID)
	if c.req != nil {
		l.log.Debug("dropping diagnose request already pending", "client", clientID)
		return
	}
	r := &diagRequest{after: l.lastLineOf(clientID)}
	r.timer = time.AfterFunc(diagRequestWait, func() {
		l.post(l.reqs, func() { l.expireDiagRequest(clientID, r) })
	})
	c.req = r
}

// lastLineOf returns clientID's newest line not yet ended, if any.
func (l *Link) lastLineOf(clientID uint64) *txn {
	for i := len(l.queue) - 1; i >= 0; i-- {
		if l.queue[i].client == clientID {
			return l.queue[i]
		}
	}
	if l.cur != nil && !l.cur.isGateway && l.cur.client == clientID {
		return l.cur
	}
	return nil
}

// expireDiagRequest answers a request that got no fresh reply in time with
// the last cached frame, or with nothing if there is none.
func (l *Link) expireDiagRequest(clientID uint64, r *diagRequest) {
	c := l.diag.clients[clientID]
	if c == nil || c.req != r {
		return
	}
	if l.diag.wire == nil {
		l.log.Debug("diagnose request unanswered: nothing cached", "client", clientID)
		c.req = nil
		return
	}
	l.answerDiag(clientID, c)
}

func (l *Link) answerDiag(clientID uint64, c *diagClient) {
	c.req.timer.Stop()
	c.req = nil
	c.last = l.diag.payload
	l.sink.Deliver(clientID, l.diag.wire)
}

// serveDiag answers every ready request the cache can answer now: during a
// transfer session with the last frame, otherwise only if the cache is clean
// and fresh. The rest wait for the next read.
func (l *Link) serveDiag(now time.Time) {
	d := &l.diag
	if d.wire == nil {
		return
	}
	isServable := l.session != nil || (!d.isDirty && now.Sub(d.at) < diagFresh)
	if !isServable {
		return
	}
	for id, c := range d.clients {
		if c.req != nil && c.req.isReady() {
			l.answerDiag(id, c)
		}
	}
}

// isDiagWanted reports whether a ready client request waits for a read.
func (l *Link) isDiagWanted() bool {
	for _, c := range l.diag.clients {
		if c.req != nil && c.req.isReady() {
			return true
		}
	}
	return false
}

// diagTrigger marks the cache dirty: something may have changed a switch.
// Client requests then read instead of using the cache; with SyncClients a
// read follows on its own.
func (l *Link) diagTrigger(reason string) {
	l.diag.isDirty = true
	l.diag.dirtyAt = time.Now()
	l.diag.gen++
	l.log.Debug("diagnose cache dirty", "reason", reason)
}

// diagReadDue reports whether the gateway should write a diagnose read now
// (the write gate still decides when), and otherwise when that may change
// on its own (zero: only on another event).
func (l *Link) diagReadDue(now time.Time) (bool, time.Time) {
	d := &l.diag
	// A pending priority line (a draining abort too) or a held one waits
	// for the firmware's console: a read now would land behind it.
	if l.conn == nil || l.session != nil || l.isDecompressing() || l.halt != nil || l.pendingPriority != nil || l.heldPriority != nil ||
		len(d.clients) == 0 || l.firmware == proto.FirmwareUnknown || l.isStarQueued() {
		return false, time.Time{}
	}
	if d.read != nil {
		return false, d.read.at.Add(d.read.expiry)
	}
	if l.isDiagWanted() {
		return true, time.Time{}
	}
	if !l.cfg.SyncClients {
		return false, time.Time{}
	}
	var next time.Time
	if l.cfg.DiagRefresh > 0 && !l.isStockJobPlaying() {
		next = d.lastRead.Add(l.cfg.DiagRefresh)
	}
	// While a job plays only client requests read, and on Community Firmware
	// the slow refresh.
	if at := d.dirtyAt.Add(diagTriggerDelay); d.isDirty && !d.isPlaying && (next.IsZero() || at.Before(next)) {
		next = at
	}
	if next.IsZero() {
		return false, next
	}
	if !now.Before(next) {
		return true, time.Time{}
	}
	return false, next
}

// expireDiagRead gives up on a read unanswered for its expiry.
func (l *Link) expireDiagRead(now time.Time) {
	r := l.diag.read
	if r == nil || now.Sub(r.at) < r.expiry {
		return
	}
	l.diag.read = nil
	if l.isStockJobPlaying() {
		payload, _ := l.cache.Last()
		l.log.Info(diagExpiredPlayingMessage, "after", r.expiry, "status", proto.StatusProgress(payload))
		return
	}
	l.log.Warn(diagExpiredMessage, "after", r.expiry)
}

// isStockJobPlaying reports whether stock firmware plays a job, by the last
// status. Its A2 diagnose then lands in a console busy cutting: every status
// loss on hardware came 40-100 ms after an A2 write during a cut, so the
// gateway reads only when a client asks (docs/design.md "Switch state
// (diagnose)").
func (l *Link) isStockJobPlaying() bool {
	return l.firmware == proto.FirmwareStock && l.diag.isPlaying
}

// isStarRead reports whether reads are the A1 byte `*`, written through the
// out-of-band queue instead of the line path.
func (l *Link) isStarRead() bool {
	return l.firmware == proto.FirmwareCommunity
}

func isStarFrame(o *oobFrame) bool {
	return o.f.Type == frame.TypeCtrlSingle && len(o.f.Payload) == 1 && o.f.Payload[0] == starRead
}

// isStarQueued reports a `*` read waiting for the gate; it becomes the
// outstanding read once written.
func (l *Link) isStarQueued() bool {
	return slices.ContainsFunc(l.oob, isStarFrame)
}

// startDiagRead starts the gateway's own diagnose read for the kind.
func (l *Link) startDiagRead() {
	switch l.firmware {
	case proto.FirmwareCommunity:
		l.queueStarRead()
	case proto.FirmwareStock:
		l.startLineRead()
	default:
		// diagReadDue rules out a read while the kind is unknown.
	}
}

// queueStarRead queues `*` for the gate. A session cannot start while it
// waits: the gate grants B0 only once the out-of-band queue is empty.
func (l *Link) queueStarRead() {
	l.log.Debug("queueing diagnose read", "origin", gatewayOrigin, "byte", string(rune(starRead)), "dirty", l.diag.isDirty)
	l.queueOOB(&oobFrame{
		f: frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{starRead}},
		sent: func() {
			l.diag.read = &diagRead{gen: l.diag.gen, at: l.lastOOB, expiry: l.cfg.StarReadExpiry}
			l.diag.lastRead = l.lastOOB
		},
	})
}

// startLineRead writes the gateway's own diagnose as an internal
// transaction: not a client's line, so never refused and outside every
// client's queue limits.
func (l *Link) startLineRead() {
	rule := proto.EndRuleFor(diagnoseLine)
	rule.Limit = diagReadWait
	t := &txn{client: gatewayClient, text: diagnoseLine, rule: rule, done: make(chan struct{}), isGateway: true}
	gen := l.diag.gen
	l.log.Debug("writing diagnose read", "origin", gatewayOrigin, "dirty", l.diag.isDirty)
	l.start(t)
	if l.cur != t {
		// The write failed and the link is down; nothing is outstanding.
		return
	}
	now := time.Now()
	l.diag.read = &diagRead{gen: gen, at: now, expiry: l.cfg.DiagReadExpiry}
	l.diag.lastRead = now
}

// noteDiag stores an 82 frame, wherever it arrives: as the read's reply, late
// or during a session. It never goes to a client directly.
func (l *Link) noteDiag(f frame.Frame, wire []byte, now time.Time) {
	d := &l.diag
	d.wire = bytes.Clone(wire)
	d.payload = bytes.Clone(f.Payload)
	d.at = now
	if r := d.read; r != nil {
		d.read = nil
		if r.gen == d.gen {
			d.isDirty = false
		}
	}
	// Only the gateway's read ends on an 82; a client transaction or another
	// gateway line in flight is left alone, so a late reply never ends it.
	if l.cur != nil && l.cur.isGateway && l.cur.text == diagnoseLine {
		l.endTxn(l.cur)
	}
	if !l.cfg.SyncClients {
		return
	}
	if l.session != nil {
		// A push would land in the transfer owner's stream mid-transfer.
		d.isPushPending = true
		return
	}
	l.pushDiag()
}

// diagSessionEnded pushes a frame that arrived during the session.
func (l *Link) diagSessionEnded() {
	if l.diag.isPushPending {
		l.diag.isPushPending = false
		l.pushDiag()
	}
	l.diagTrigger("session ended")
}

// pushDiag sends the new frame to every client whose last 82 differs in any
// field but RSSI. A client with a pending request gets it as its reply.
func (l *Link) pushDiag() {
	d := &l.diag
	for id, c := range d.clients {
		if c.req != nil || proto.DiagEqual(c.last, d.payload) {
			continue
		}
		c.last = d.payload
		l.sink.Deliver(id, d.wire)
	}
}

// noteStatusDiag compares a status reply with the previous one: a change in
// what hints at a switch is a trigger, and the reply says whether a job plays.
func (l *Link) noteStatusDiag(payload []byte) {
	d := &l.diag
	d.isPlaying = proto.StatusPlaying(payload)
	key := proto.StatusDiagKey(payload)
	if d.hasStatusKey && key != d.statusKey {
		l.diagTrigger("status changed")
	}
	d.statusKey = key
	d.hasStatusKey = true
}

// diagHaltConfirmed stops an unanswered read from blocking the next one: the
// halt cut short whatever kept it from running.
func (l *Link) diagHaltConfirmed() {
	l.diag.read = nil
	l.diagTrigger("halt confirmed")
}

// diagKindForgotten drops the outstanding read when the firmware kind is
// forgotten: a reflash makes it a read for the wrong kind, and a stock read's
// 60 s expiry would block `*` reads on Community Firmware.
func (l *Link) diagKindForgotten() {
	l.diag.read = nil
}

// diagLinkOpened forgets the outstanding read, which the new port will never
// answer, and treats the reopen as a trigger.
func (l *Link) diagLinkOpened() {
	l.diag.read = nil
	l.diag.hasStatusKey = false
	l.diagTrigger("link reopened")
}
