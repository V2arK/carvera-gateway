// Package machine owns the gateway's only serial link to the Carvera: it is
// the single writer, polls status, serialises command transactions, writes
// realtime bytes and priority lines ahead of the queue, and lends the link to
// one file-transfer session at a time.
package machine

import (
	"context"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
	"github.com/V2arK/carvera-gateway/internal/status"
	"github.com/V2arK/carvera-gateway/internal/trace"
)

const (
	// lostLinkText tells every client that the machine is unreachable, in
	// the ALARM form the controllers already surface to the operator.
	lostLinkText = "ALARM: gateway lost machine link\n"
	// lineLostText answers a line that cannot be sent, so the requester
	// does not wait for a reply that will never come.
	lineLostText = "error: gateway lost machine link\n"
	// MachineBusyText is the firmware's own refusal while it is busy, matched
	// exactly to tell it from other machine text.
	MachineBusyText = "error: Machine is busy.\r\n"
	// TimeoutNoticeFormat tells a requester, with the limit in whole
	// seconds, that its line got no reply in time. Not `error:`: unpatched
	// Community Controllers raise an alarm on any line starting `ERROR:`
	// in any case (CC/Controller.py:2082-2085).
	TimeoutNoticeFormat = "gateway: no reply within %d s; the line may still run\r\n"
)

// Reasons the gateway gives in its busy refusal (BusyRefusal), besides the
// hold names (gate.go).
const (
	transferRunningReason = "transfer running"
	slowReplyReason       = "waiting for a slow reply"
	haltPendingReason     = "halt pending"
	// JobRunningReason refuses a transfer while a job may be active.
	JobRunningReason = "job running"
	// QueueWaitReason covers a wait no other reason names.
	QueueWaitReason = "queue wait"
)

// BusyRefusal is the gateway's own busy refusal: the firmware's text, which
// the controllers already show, with the reason in parentheses before the
// line end, so the operator sees why.
func BusyRefusal(reason string) string {
	return strings.TrimSuffix(MachineBusyText, "\r\n") + " (" + reason + ")\r\n"
}

// requestBuffer lets callers hand work to the link without waiting for the
// writer to finish a pacing gap.
const requestBuffer = 256

// Opener opens the serial port; it is called again after every link loss.
type Opener func() (io.ReadWriteCloser, error)

// Config holds the link timings that are tunable per deployment.
type Config struct {
	// Poll is the status `?` interval.
	Poll time.Duration
	// Pace is the gap after every written frame; the firmware has no receive
	// buffer beyond a 16-byte FIFO, so back-to-back frames can be lost.
	Pace time.Duration
	// Quiet ends a transaction this long after an error line when the halt
	// text never follows.
	Quiet time.Duration
	// Reopen is the retry interval for a lost or unopenable port.
	Reopen time.Duration
	// StatusMaxAge is how long a status reply stays current for clients.
	StatusMaxAge time.Duration
	// StatusAnswerExpiry is how long a `?` may stay unanswered before it is
	// treated as lost; until then no other `?`, line or B0 is written.
	StatusAnswerExpiry time.Duration
	// PollAfterOutOfBand defers a poll, and holds lines and B0, this long
	// after an out-of-band frame (A1 byte, priority line, B5), whose handler
	// may still be busy or its reply still on the wire.
	PollAfterOutOfBand time.Duration
	// OutOfBandWaitMax bounds how long an out-of-band frame waits for the
	// reply to an unanswered `?`; a halt must not wait on a lost reply.
	OutOfBandWaitMax time.Duration
	// AfterSessionGap holds lines and B0 after a transfer ends, while the
	// firmware prints its download/upload text.
	AfterSessionGap time.Duration
	// PriorityResend is how long an abort, suspend or resume waits for its
	// reply text before it is written again; on hardware the reply comes
	// about 2 s after the line while the machine moves.
	PriorityResend time.Duration
	// AbortDrainMax ends a taken abort's drain on Community Firmware, and
	// while the kind is unknown, when neither its text nor a halt came this
	// long after the later of the abort being taken and the last status
	// showing Wait: the 3 s spindle-off dwell after it, plus margin.
	AbortDrainMax time.Duration
	// ShortLimit bounds a transaction whose command returns promptly
	// (proto.ShortLimit rules) while no job is playing.
	ShortLimit time.Duration
	// JobLimit replaces ShortLimit while a job is playing: stock runs a
	// console line only between file lines, so replies take as long as the
	// move in progress.
	JobLimit time.Duration
	// QueueMaxWait is how long a line may wait in the queue before it is
	// refused; time behind a blocking (120 s) command does not count.
	QueueMaxWait time.Duration
	// Tracer records every frame written to or read from the port; nil
	// turns the serial trace off.
	Tracer *trace.Tracer
	// SyncClients makes the link read diagnose on its own (after a trigger
	// and on the slow refresh) and push changed 82 frames to every client.
	SyncClients bool
	// DiagRefresh is the slow diagnose refresh with SyncClients, which
	// catches changes no trigger reveals (a fan switched by the firmware);
	// zero or less turns the refresh off.
	DiagRefresh time.Duration
	// DiagReadExpiry is how long an unanswered diagnose read blocks the
	// next one. The firmware runs no console lines during a dwell, $H, a
	// tool change or probing, and stacked reads would fill its 255-byte
	// console ring and push out abort or suspend.
	DiagReadExpiry time.Duration
	// StarReadExpiry is how long an unanswered `*` read (Community
	// Firmware) blocks the next one: `*` only sets a flag and takes no ring
	// space (22/modules/communication/SerialConsole.cpp:379), so a lost one
	// must not hide endstop and e-stop changes for DiagReadExpiry.
	StarReadExpiry time.Duration
	// CatQuiet ends a `cat` on Community Firmware this long after its last
	// output: cat pumps the idle loop while it prints, so the status end
	// would cut it short (22/modules/utils/simpleshell/SimpleShell.cpp:796-814).
	CatQuiet time.Duration
	// JogQueueMax is how long a continuous jog may wait in the queue, the
	// firmware's keepalive window: a press that could not be written
	// promptly must not start motion after the operator let go.
	JogQueueMax time.Duration
	// JogStopMemory is how long a client's stop byte that found no jog
	// refuses that client's next continuous jog: a quick tap's release can
	// reach the link before its own press.
	JogStopMemory time.Duration
	// InputBlackout is how long A2 lines, priority lines and B0 grants wait
	// after a transfer that ended without success, and after the B5 at each
	// port open, unless the firmware's closing text comes first: Community
	// Firmware then drops every received byte for 1 s
	// (22/modules/communication/SerialConsole.cpp:124-126).
	InputBlackout time.Duration
	// DecompressQuiet ends the decompress state this long after it started
	// or after the last decompress text, when no terminal text came
	// (decompress.go).
	DecompressQuiet time.Duration
	// StockHaltExtOff writes `switch extendout off` after a confirmed halt
	// on stock firmware, whose halt leaves the external output's PWM duty
	// running (extoff.go). Off by default: unverified on hardware.
	StockHaltExtOff bool
	// FirstMD5Wait is how long a download waits for the machine's first
	// frame, its MD5: Community Firmware 2.3.0c hashes a file that has no
	// usable .md5 sidecar before sending it, and reads no input meanwhile
	// (cfw23/Player.cpp:2581,2609-2629,2651).
	FirstMD5Wait time.Duration
}

// DefaultConfig returns the timings from the design.
func DefaultConfig() Config {
	return Config{
		Poll:         200 * time.Millisecond,
		Pace:         5 * time.Millisecond,
		Quiet:        150 * time.Millisecond,
		Reopen:       2 * time.Second,
		StatusMaxAge: 1500 * time.Millisecond,
		QueueMaxWait: 10 * time.Second,
		ShortLimit:   5 * time.Second,
		JobLimit:     30 * time.Second,

		StatusAnswerExpiry: time.Second,
		PollAfterOutOfBand: 40 * time.Millisecond,
		OutOfBandWaitMax:   100 * time.Millisecond,
		AfterSessionGap:    50 * time.Millisecond,
		PriorityResend:     2500 * time.Millisecond,
		AbortDrainMax:      8 * time.Second,
		DiagRefresh:        10 * time.Second,
		DiagReadExpiry:     time.Minute,
		StarReadExpiry:     time.Second,
		CatQuiet:           300 * time.Millisecond,
		JogQueueMax:        400 * time.Millisecond,
		JogStopMemory:      time.Second,
		InputBlackout:      1200 * time.Millisecond,
		DecompressQuiet:    15 * time.Second,
		FirstMD5Wait:       2 * time.Minute,
	}
}

// Sink receives machine output for clients. Wire bytes are relayed unchanged.
//
// Deliver and Broadcast run on the Run goroutine and must not block: hand
// the bytes to a client queue and return. They must not call Forget,
// FollowUp, OpenIdle or any Session method (each waits for the Run
// goroutine, so it would deadlock), nor Submit, Join, Diagnose, Realtime or
// Priority, which block once the request buffer is full.
type Sink interface {
	Deliver(clientID uint64, wire []byte)
	Broadcast(wire []byte)
}

// Link is the single owner of the serial port. All mutable state below the
// marker is touched only by the Run goroutine; public methods hand closures
// to it, so no locks are needed. Closures run in the order they are taken;
// the frames they queue are written when the gate (gate.go) allows.
type Link struct {
	open  Opener
	cfg   Config
	cache *status.Cache
	sink  Sink
	log   *slog.Logger

	// prio carries realtime bytes and priority lines; Run drains it before
	// any normal request so they overtake queued work.
	prio    chan func()
	reqs    chan func()
	stopped chan struct{}
	// postMu lets Run wait out posts racing with its exit, so every closure
	// that was accepted is drained and run.
	postMu sync.RWMutex

	up      atomic.Bool
	holding atomic.Bool
	// decompressing mirrors decompress.isOn for other goroutines.
	decompressing atomic.Bool

	// Owned by the Run goroutine.
	conn      *conn
	nextWrite time.Time
	wseq      uint64
	// The write gate (gate.go): the unanswered `?`, the last out-of-band
	// write, frames waiting for the gate, and the timer that re-evaluates
	// them.
	unanswered *pollRecord
	lastOOB    time.Time
	oob        []*oobFrame
	poll       pollState
	sessionOut []*sessionWrite
	gate       *time.Timer
	// lineHold is when the line or B0 that an out-of-band frame held may go;
	// zero until a line is otherwise ready to be written.
	lineHold time.Time
	// isStatusLost is set when an unanswered `?` expired, and statusResync
	// is when lines may go again after the next status reply.
	isStatusLost bool
	statusResync time.Time
	// proofFloor is the lowest `?` sequence whose reply may prove anything
	// about a priority line; after a status loss it is set to the first
	// `?` written after the first reply that follows the loss
	// (isProofFloorPending until then).
	proofFloor          uint64
	isProofFloorPending bool
	// quietUntil holds every write after a B5 while the firmware leaves its
	// transfer; sessionEnded starts the after-session gap.
	quietUntil   time.Time
	sessionEnded time.Time
	// pollsResumed is when polls last resumed after a pause for a transfer
	// session or a decompression (isStatusStaleOnly).
	pollsResumed time.Time
	queue        []*txn
	cur          *txn
	markerN      uint64
	session      *Session
	pendingOpen  *openReq
	follow       followUp
	// late routes replies that come after their query timed out (txn.go).
	late lateReplies
	// longEnded is when the last blocking (120 s) transaction ended.
	longEnded time.Time
	halt      *haltLoop
	// pendingPriority is the priority line written and not yet confirmed
	// or dropped (a draining abort included); heldPriority waits for a
	// hold to end (realtime.go). lastSuspendWrite is when a suspend was
	// last written: a Wait soon after may be its drain.
	pendingPriority  *priorityLine
	heldPriority     *priorityLine
	lastSuspendWrite time.Time
	// diag is the shared diagnose cache (diag.go).
	diag diagState
	// job tracks whether a job may be running and what it plays (job.go).
	job    jobState
	onText TextObserver
	// firmware is the kind told from status (docs/design.md "Telling the
	// firmware apart"); unknown at every port open and after every status
	// loss. kindCandidate is what the last kindVotes consecutive CRC-checked
	// 81 frames agreed on while it is unknown.
	firmware      proto.Firmware
	kindCandidate proto.Firmware
	kindVotes     int
	// loggedFirmware is the kind last logged; it outlives the resets to
	// unknown, so the kind is logged only when it changes.
	loggedFirmware proto.Firmware
	// stopAt is when each client last sent a stop byte 0x19 that found no
	// continuous jog of its own, and lastJogEnd when the last continuous jog
	// transaction ended, lastJogClient whose it was and isLastJogOpen whether
	// it ended without the firmware's ^Y, so the jog may still run
	// (realtime.go).
	stopAt        map[uint64]time.Time
	lastJogEnd    time.Time
	lastJogClient uint64
	isLastJogOpen bool
	// lastLineSeq is the write sequence of the last A2 line written, and
	// lastStatusSeq that of the last `?` at or above proofFloor a status
	// answered: a status says nothing about a line written after its `?`.
	lastLineSeq   uint64
	lastStatusSeq uint64
	// drainSeq is the write sequence of the last abort or suspend: until a
	// status answers a `?` written after it, a drain it started may not show
	// yet (gate.go isDrainHeld).
	drainSeq uint64
	// blackout is the input-blackout hold (session.go).
	blackout blackoutHold
	// decompress is the decompress state (decompress.go).
	decompress decompressState
	// extOff is the halt episode for StockHaltExtOff (extoff.go).
	extOff extOffState
}

// conn is one opened port and its reader goroutine.
type conn struct {
	port   io.ReadWriteCloser
	events chan readEvent
	quit   chan struct{}
}

// readEvent carries scanned items or the read error that ends the conn; one
// channel keeps the final items ordered before the error.
type readEvent struct {
	// at is when the read returned, for the serial trace.
	at    time.Time
	items []frame.Item
	err   error
}

// pollRecord remembers when the unanswered `?` was written, so its status
// reply can be told apart from one to a `?` before a halt.
type pollRecord struct {
	seq uint64
	at  time.Time
}

// New builds a Link. The sink may be nil here but must be set with SetSink
// before Run, because the server that implements it needs the Link first.
func New(open Opener, cfg Config, cache *status.Cache, sink Sink, log *slog.Logger) *Link {
	gate := time.NewTimer(time.Hour)
	gate.Stop()
	return &Link{
		gate:    gate,
		open:    open,
		cfg:     cfg,
		cache:   cache,
		sink:    sink,
		log:     log,
		prio:    make(chan func(), requestBuffer),
		reqs:    make(chan func(), requestBuffer),
		stopped: make(chan struct{}),
		stopAt:  make(map[uint64]time.Time),
	}
}

// SetSink sets where machine output goes; call it before Run.
func (l *Link) SetSink(s Sink) { l.sink = s }

// Up reports whether the serial port is open.
func (l *Link) Up() bool { return l.up.Load() }

// SessionActive reports whether a transfer session holds the link.
func (l *Link) SessionActive() bool { return l.holding.Load() }

// Decompressing reports whether the machine is decompressing an upload
// (decompress.go): it answers no status then.
func (l *Link) Decompressing() bool { return l.decompressing.Load() }

// Run owns the port until ctx ends, reopening it after every error.
func (l *Link) Run(ctx context.Context) error {
	defer l.shutdown()
	defer l.gate.Stop()
	poll := time.NewTicker(l.cfg.Poll)
	defer poll.Stop()
	reopen := time.NewTimer(0)
	defer reopen.Stop()
	reopenArmed := true

	for {
		var events <-chan readEvent
		if l.conn != nil {
			events = l.conn.events
		}
		select {
		case fn := <-l.prio:
			fn()
		default:
			select {
			case <-ctx.Done():
				return nil
			case fn := <-l.prio:
				fn()
			case fn := <-l.reqs:
				// Priority closures posted after the outer check but before
				// this select are as ready as fn, and select picks among
				// ready cases at random; they must still run first.
				l.drainPriority()
				fn()
			case ev := <-events:
				l.handleRead(ev)
			case <-poll.C:
				l.pollTick()
			case <-l.gate.C:
			case <-reopen.C:
				reopenArmed = false
				l.tryOpen()
			}
		}
		if l.conn == nil && !reopenArmed {
			reopen.Reset(l.cfg.Reopen)
			reopenArmed = true
		}
		l.pump()
	}
}

// drainPriority runs every priority closure already posted.
func (l *Link) drainPriority() {
	for {
		select {
		case fn := <-l.prio:
			fn()
		default:
			return
		}
	}
}

// post hands fn to the Run goroutine; it fails once Run is exiting.
func (l *Link) post(ch chan func(), fn func()) bool {
	l.postMu.RLock()
	defer l.postMu.RUnlock()
	select {
	case <-l.stopped:
		return false
	default:
	}
	select {
	case ch <- fn:
		return true
	case <-l.stopped:
		return false
	}
}

// do runs fn on the Run goroutine and waits for it, so the caller's next
// action is ordered after fn's effect.
func (l *Link) do(fn func()) {
	done := make(chan struct{})
	if !l.post(l.reqs, func() { fn(); close(done) }) {
		return
	}
	select {
	case <-done:
	case <-l.stopped:
	}
}

func (l *Link) tryOpen() {
	port, err := l.open()
	if err != nil {
		l.log.Warn("cannot open machine port", "err", err, "retry", l.cfg.Reopen)
		return
	}
	c := &conn{port: port, events: make(chan readEvent, requestBuffer), quit: make(chan struct{})}
	go c.read()
	l.conn = c
	l.nextWrite = time.Time{}
	// The firmware may still be in a transfer begun before this port was
	// opened (the gateway restarted, or the port dropped mid-transfer), and
	// then it answers neither status nor halt. B5 ends such a transfer and is
	// ignored otherwise; write holds the next frame for the gap the firmware
	// needs to leave it. Nothing is unanswered on a fresh port, so the gate
	// lets the B5 out at once. A failed write has already lost the port again.
	if !l.write(frame.Frame{Type: frame.TypeFileCancel}, trace.OriginGateway) {
		return
	}
	l.lastOOB = time.Now()
	// The kind is unknown now, and a firmware that was in a transfer drops
	// input for 1 s after this B5 on Community Firmware.
	l.startBlackout(l.lastOOB)
	l.up.Store(true)
	l.diagLinkOpened()
	l.log.Info("machine link up")
}

func (c *conn) read() {
	sc := frame.NewScanner(frame.MaxClientLen, false)
	buf := make([]byte, 4096)
	for {
		n, err := c.port.Read(buf)
		var ev readEvent
		if n > 0 {
			ev.items = sc.Feed(buf[:n])
		}
		ev.err = err
		ev.at = time.Now()
		if len(ev.items) != 0 || err != nil {
			select {
			case c.events <- ev:
			case <-c.quit:
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (l *Link) handleRead(ev readEvent) {
	for _, it := range ev.items {
		l.traceRead(ev.at, it)
		l.route(it)
	}
	if ev.err != nil {
		l.lose(ev.err)
	}
}

// lose drops the port after a read or write error and ends everything that
// depended on it; Run reopens the port later.
func (l *Link) lose(err error) {
	if l.conn == nil {
		return
	}
	if l.session != nil {
		l.abandonTransfer()
	}
	l.closeConn()
	l.log.Warn("machine link lost", "err", err)
	l.sink.Broadcast(frame.Encode(frame.Text(lostLinkText)))
	l.dropAll()
}

// abandonTransfer writes one B5 to a port that is about to close while a
// transfer holds it. If the bytes still get through, the firmware leaves the
// transfer now instead of staying deaf to halt for up to 29 s. It bypasses
// write, which would call lose again; a failure is expected and only logged.
// Polls are paused during a transfer, so no `?` is unanswered to wait for.
func (l *Link) abandonTransfer() {
	if d := time.Until(l.nextWrite); d > 0 {
		time.Sleep(d)
	}
	cancel := frame.Frame{Type: frame.TypeFileCancel}
	at := time.Now()
	if _, err := l.conn.port.Write(frame.Encode(cancel)); err != nil {
		l.cfg.Tracer.FailedWrite(at, trace.OriginGateway, cancel)
		l.log.Debug("cannot cancel the transfer on a closing port", "err", err)
		return
	}
	l.cfg.Tracer.Frame(at, trace.DirWrite, trace.OriginGateway, cancel)
}

func (l *Link) closeConn() {
	close(l.conn.quit)
	if err := l.conn.port.Close(); err != nil {
		l.log.Debug("closing machine port", "err", err)
	}
	l.conn = nil
	l.up.Store(false)
	// Nothing written to the old port is still owed an answer, and nothing
	// waiting for the gate can go out on it.
	l.unanswered = nil
	l.isStatusLost = false
	l.proofFloor, l.isProofFloorPending = 0, false
	l.poll = pollState{}
	l.oob = nil
	l.blackout.replay = nil
	l.failSessionWrites()
	l.forgetFirmware()
	// A reply owed on the old port will not come.
	l.late = lateReplies{}
	// The first decompress text on the next port starts the state again.
	l.endDecompress("link lost")
	l.extOffLinkLost()
	// No status will say when the job ends, and after a reopen it may have
	// ended long ago; the job mark stays, so downloads stay refused until a
	// status shows the machine idle.
	l.job.announce = nil
}

// dropAll ends work that cannot outlive the port. Pending and held priority
// lines are dropped: after a reconnect the operator sees the link-loss ALARM
// and decides again. The halt loop is kept and resumes after a reopen, because
// stopping the machine is still owed.
func (l *Link) dropAll() {
	l.endSession()
	l.abortTxns()
	l.pendingPriority, l.heldPriority = nil, nil
}

// shutdown stops accepting work, runs what was already accepted (with the
// port closed, so lines end at once and writes are refused), then ends
// everything still waiting on the link.
func (l *Link) shutdown() {
	close(l.stopped)
	// Once the write lock is held, no post is between its check and its send.
	l.postMu.Lock()
	l.postMu.Unlock()
	if l.conn != nil {
		if l.session != nil {
			l.abandonTransfer()
		}
		l.closeConn()
	}
	for {
		select {
		case fn := <-l.prio:
			fn()
		case fn := <-l.reqs:
			fn()
		default:
			l.dropAll()
			l.halt = nil
			if p := l.pendingOpen; p != nil {
				l.pendingOpen = nil
				p.finish(nil, ErrBusy)
			}
			return
		}
	}
}

// write sends one frame, keeping the pacing gap after the previous one. It
// reports false when the port is down or the write failed. origin names who
// caused the frame in the serial trace. Only pump and tryOpen call it:
// everything else waits for the gate.
func (l *Link) write(f frame.Frame, origin string) bool {
	if l.conn == nil {
		return false
	}
	if d := time.Until(l.nextWrite); d > 0 {
		time.Sleep(d)
	}
	// Stamped just before the write, so the trace orders wire events, not the
	// Run loop's handling of them.
	at := time.Now()
	_, err := l.conn.port.Write(frame.Encode(f))
	now := time.Now()
	if err != nil {
		l.cfg.Tracer.FailedWrite(at, origin, f)
	} else {
		l.cfg.Tracer.Frame(at, trace.DirWrite, origin, f)
	}
	l.nextWrite = now.Add(l.cfg.Pace)
	if f.Type == frame.TypeFileCancel {
		// The firmware needs this long to leave a transfer before it can act
		// on the next frame.
		l.quietUntil = now.Add(cancelGap)
	}
	if err != nil {
		l.lose(err)
		return false
	}
	l.wseq++
	if f.Type == frame.TypeCtrlMulti {
		l.lastLineSeq = l.wseq
	}
	return true
}

func (l *Link) writeLine(text, origin string) bool {
	return l.write(frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte(text)}, origin)
}

func (l *Link) traceRead(at time.Time, it frame.Item) {
	if it.Frame == nil {
		l.cfg.Tracer.Raw(at, trace.DirRead, trace.OriginMachine, it.Raw)
		return
	}
	l.cfg.Tracer.Frame(at, trace.DirRead, trace.OriginMachine, *it.Frame)
}

// clientOrigin names a client in the serial trace.
func clientOrigin(id uint64) string { return strconv.FormatUint(id, 10) }

// oobOrigin names who caused an out-of-band frame in the serial trace.
func oobOrigin(o *Origin) string {
	if o == nil {
		return trace.OriginGateway
	}
	return clientOrigin(o.Client)
}

// route sends one machine item to wherever it belongs.
func (l *Link) route(it frame.Item) {
	now := time.Now()
	if it.Frame == nil {
		if l.cur != nil && !l.cur.isGateway && l.session == nil {
			l.noteOutput(l.cur)
			l.deliverCur(it.Raw)
		}
		return
	}
	f := *it.Frame
	isDecompressText := false
	if f.Type == frame.TypeStatus {
		l.cache.Set(f.Payload, now)
		// A reply that comes after its `?` expired follows a status loss: the
		// loss resets the kind first, so this reply counts towards the next.
		l.expireStatus(now)
		answered := l.unanswered
		if answered != nil && answered.seq >= l.proofFloor {
			// After a status loss a reply below the floor may answer the
			// expired `?`: it must not release the drain hold or a jog.
			l.lastStatusSeq = answered.seq
		}
		l.noteFirmware(f.Payload, it.Wire)
		l.noteStatusAfterLoss(now)
		l.noteJobStatus(f.Payload, now)
		l.refuseOpenOnStatus(now)
		l.notePriorityStatus(answered, now)
		l.checkHaltStatus(now)
		l.noteExtOffStatus()
		l.noteStatusDiag(f.Payload)
		l.endOnStatus(answered)
		return
	}
	if f.Type == frame.TypeDiag {
		l.noteDiag(f, it.Wire, now)
		return
	}
	if f.Type == frame.TypeText {
		if l.onText != nil {
			l.onText(f.Payload)
		}
		l.noteJobText(f.Payload, it.Wire, now)
		l.noteBlackoutText(f.Payload, now)
		l.checkVersion(f.Payload)
		l.confirmPriority(f.Payload)
		// Halt text before this halt's 0x18 went out (another client's
		// earlier halt, or a late one) says nothing about it.
		if proto.IsHaltConfirmation(f.Payload) && l.halt != nil && l.halt.isSent {
			l.confirmHalt("halt text")
		}
		isDecompressText = l.noteDecompressText(f.Payload)
	}
	switch {
	case l.session != nil:
		l.routeSession(f, it.Wire)
	case isDecompressText:
		l.routeDecompress(it.Wire)
	case l.routeLate(f, it.Wire, now):
	case l.cur != nil && !l.cur.isGateway:
		l.routeTxn(f, it.Wire)
	case l.cur != nil && l.cur.isMarked:
		l.routeGatewayLine(f, it.Wire, now)
	default:
		l.routeIdle(f, it.Wire, now)
	}
	if isDecompressText && proto.IsDecompressEnd(f.Payload) {
		l.endDecompress("terminal text")
	}
}

// routeIdle handles output that arrives outside any transaction or session.
func (l *Link) routeIdle(f frame.Frame, wire []byte, now time.Time) {
	switch {
	case isTransferFrame(f.Type):
		l.log.Debug("dropping machine transfer frame outside a session", "type", f.Type)
		return
	case f.Type != frame.TypeText:
	case proto.IsStaleMarker(f.Payload):
		return
	case proto.IsStrayOK(f.Payload):
		return
	case !proto.IsBroadcastText(f.Payload) && l.follow.active(now):
		l.follow.until = now.Add(l.follow.quiet)
		l.sink.Deliver(l.follow.client, wire)
		return
	}
	l.sink.Broadcast(wire)
}

func isTransferFrame(t byte) bool {
	return t >= frame.TypeFileStart && t <= frame.TypeFileRetry
}

// kindVotesNeeded is how many consecutive CRC-checked 81 frames must agree
// before the kind is set: CFW read as stock would get combined marker
// frames, which can corrupt config.txt (docs/design.md "Telling the
// firmware apart").
const kindVotesNeeded = 2

const firmwareLogMessage = "machine firmware"

// noteFirmware counts a status reply towards the firmware kind while it is
// unknown. The link's scanner does not verify CRC, so a frame whose CRC does
// not check resets the count; stock computes the same CRC on output
// (FW/modules/communication/SerialConsole.cpp:255-275), so a good frame
// from either firmware checks.
func (l *Link) noteFirmware(payload, wire []byte) {
	if !isWireCRCGood(wire) {
		l.kindCandidate, l.kindVotes = proto.FirmwareUnknown, 0
		l.log.Debug("status frame with a bad CRC not used for the firmware kind")
		return
	}
	k := proto.StatusFirmware(payload)
	if l.firmware != proto.FirmwareUnknown {
		if k != l.firmware {
			l.log.Debug("status disagrees with the firmware kind", "kind", l.firmware, "status", string(payload))
		}
		return
	}
	if k != l.kindCandidate {
		l.kindCandidate, l.kindVotes = k, 0
	}
	l.kindVotes++
	if l.kindVotes < kindVotesNeeded {
		return
	}
	l.firmware = k
	if k != l.loggedFirmware {
		l.loggedFirmware = k
		l.log.Info(firmwareLogMessage, "kind", k, "status", string(payload))
	}
}

// forgetFirmware makes the kind unknown: a new port or a status loss (which a
// reboot or reflash always causes) may hide another firmware.
func (l *Link) forgetFirmware() {
	l.firmware = proto.FirmwareUnknown
	l.kindCandidate, l.kindVotes = proto.FirmwareUnknown, 0
	l.diagKindForgotten()
}

// isWireCRCGood checks a frame's CRC16 over LEN, TYPE and PAYLOAD.
func isWireCRCGood(wire []byte) bool {
	n := len(wire)
	got := uint16(wire[n-4])<<8 | uint16(wire[n-3])
	return frame.CRC16(wire[2:n-4]) == got
}

const (
	versionPrefix = "version = "
	// cfwVersionSuffix ends every CFW version ("2.2.0c"); Community
	// Controller tells the firmware apart the same way.
	cfwVersionSuffix          = "c"
	versionMismatchLogMessage = "machine version disagrees with the firmware kind from status"
)

// checkVersion cross-checks a relayed version reply with a known kind; the
// kind itself comes only from status.
func (l *Link) checkVersion(payload []byte) {
	text, ok := strings.CutPrefix(string(payload), versionPrefix)
	if !ok || l.firmware == proto.FirmwareUnknown {
		return
	}
	version := strings.TrimSpace(text)
	k := proto.FirmwareStock
	if strings.HasSuffix(version, cfwVersionSuffix) {
		k = proto.FirmwareCommunity
	}
	if k != l.firmware {
		l.log.Warn(versionMismatchLogMessage, "version", version, "kind", l.firmware)
	}
}
