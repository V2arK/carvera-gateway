// Package fakemachine is a test-only model of the serial side of a Carvera
// Air running stock firmware 1.0.8, as described in docs/protocol.md, or
// Community Firmware 2.2.0c or 2.3.0c (cfw.go, design.md "Community Firmware
// support").
package fakemachine

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

const (
	defaultVersion   = "1.0.8"
	defaultRetryIdle = 5 * time.Second
	// maxTransferLen is XBUFF_LENGTH: the transfer-time parser accepts
	// frames this long (protocol.md §1 size limits).
	maxTransferLen = 8208
	inputQueueLen  = 1024
	// consoleRingCapacity is the console ring buffer's capacity()
	// (SerialConsole.h:60, RingBuffer.h:40-42).
	consoleRingCapacity = 255
)

const statusFormat = "<%s|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1|W:0.00|C:2,0,0,1>\n"

// Reply is a scripted answer to one A2 line.
type Reply struct {
	Delay  time.Duration
	Frames []frame.Frame
}

// Options configures a Machine. Zero values give stock behaviour.
type Options struct {
	// Firmware is the firmware modelled; zero is stock 1.0.8.
	Firmware Firmware
	// Version is the `version` reply; empty means the firmware's own.
	Version string
	Files   map[string][]byte
	// Script replaces the built-in reply (and its state change) for an
	// exact A2 line.
	Script map[string]Reply
	// PacketDelay is spent before the fake sends each B3 packet.
	PacketDelay time.Duration
	// SDOpenDelay discards all input for this long after an upload B0,
	// modelling the firmware creating files instead of reading the port.
	SDOpenDelay time.Duration
	// RetryIdle is the transfer silence after which the fake sends B6.
	RetryIdle time.Duration

	// RealisticRx replaces the ideal pipe with the firmware's receive path
	// (rx.go): a 16-byte FIFO read one frame per idle pass, deaf while a
	// handler runs or output is transmitted. Off, every frame is received.
	RealisticRx bool
	// Busy is how long a console line keeps the firmware deaf, keyed by its
	// first word (e.g. config-set rewriting config.txt). RealisticRx only.
	Busy map[string]time.Duration
	// TimeScale multiplies the serial timings of the receive model (byte
	// time, parser wait, RxTick); zero means 1.
	TimeScale float64
	// RxTick is how often output reaches the host under RealisticRx; zero
	// means 16 ms × TimeScale, negative delivers each frame once sent.
	RxTick time.Duration

	// AbortDrain is how long an abort of a playing job waits in state Wait
	// for the motion queue to empty before it prints its text; zero ends it
	// at once. Community230 has no Wait: it is how long the flushed motion
	// queue takes to go idle, while the main loop runs and a repeated abort
	// prints `Abort already pending`.
	AbortDrain time.Duration
	// AbortDwell (CFW) is the spindle-off dwell of the M5 an abort runs after
	// its drain and before its text: it blocks the main loop, and a halt
	// ends it.
	AbortDwell time.Duration
	// StatusDelay: no `?` is answered until this long after New or Replug.
	StatusDelay time.Duration
	// JogKeepAlive (CFW) ends a continuous jog this long after its last
	// 0x1A; zero means 400 ms.
	JogKeepAlive time.Duration
	// FeedBlock (CFW): while a job plays, the player blocks the main loop
	// this long feeding each file line into the full motion queue.
	FeedBlock time.Duration
	// Blackout (CFW) is how long the firmware drops all input after a
	// transfer that ends without success; zero means 1 s × TimeScale.
	Blackout time.Duration
	// CancelSDDelay (CFW) is the time a cancelled upload spends closing and
	// deleting its files before the blackout.
	CancelSDDelay time.Duration
	// DecompressFail makes every .lz upload fail to decompress after the
	// B4 exchange: CFW then starts the blackout, stock waits out its error
	// path's delay with lines held.
	DecompressFail bool
	// DecompressTime is how long an .lz upload decompresses after its B4;
	// zero prints one progress text and the success text at once.
	DecompressTime time.Duration
	// DecompressPoll is the gap between progress texts while it
	// decompresses; zero means 100 ms.
	DecompressPoll time.Duration
	// MD5HashTime (CFW 2.3.0c) is how long a download hashes its file
	// before the B1, reading no input meanwhile; the fake keeps no .md5
	// sidecars, so every download is hashed. Zero sends B1 at once.
	MD5HashTime time.Duration
	// MotionQueueBusy refuses every transfer busy whatever the reported
	// state: the firmware checks its motion queue, not the state it last
	// reported (Player.cpp:1515).
	MotionQueueBusy bool
}

// Machine is the fake. All methods are safe for concurrent use.
type Machine struct {
	opts Options
	in   chan input
	done chan struct{}
	wg   sync.WaitGroup

	mu       sync.Mutex
	link     *link
	state    string
	received []frame.Frame
	files    map[string][]byte
	drops    []dropRule
	console  []consoleEntry
	draining bool
	// diag is the switch and sensor state the diagnose reply renders.
	diag        map[string]string
	diagnoses   int
	ringDropped int
	isPlaying   bool
	// holdUntil keeps console lines from running, like a dwell.
	holdUntil time.Time
	fw        Firmware
	version   string
	// isHalted is the firmware's halted flag, set by 0x18 or a limit hit
	// and cleared by $X, $H or M999.
	isHalted bool
	// limitAxis is the axis whose hard limit is latched, 0 for none.
	limitAxis byte
	// extOutDuty is the PWM duty the external output drives (switches.go).
	extOutDuty int
	// hasLastProgress keeps CFW's P: after a job ends (cfw.go).
	hasLastProgress bool
	statusFrom      time.Time
	freezes         []Freeze
	droppedA1       []byte
	requests        []string
	jogs            int
	lastJogEnd      string

	// txEnd is when the transmitter is free again and outAt the model time
	// output starts at while the run goroutine handles an event; both are
	// used only under RealisticRx.
	txEnd time.Time
	outAt time.Time

	// Owned by the run goroutine.
	rx           *rxModel
	rxIn         chan rxChunk
	xfer         *transfer
	discardUntil time.Time
	notice       string
	deferred     []string
	retry        *time.Timer
	noticeTimer  *time.Timer
	dec          *decompression
	decTimer     *time.Timer
	ctl          chan func()
	cfwRun
}

type input struct {
	f     frame.Frame
	at    time.Time
	crcOK bool
	// wire is the frame as received, for CFW's FIFO during a decompression.
	wire []byte
}

type dropRule struct {
	match func(frame.Frame) bool
	n     int
}

type consoleEntry struct {
	delay  time.Duration
	frames []frame.Frame
}

// New starts a fake machine in state Idle with a plugged-in port.
func New(opts Options) *Machine {
	if opts.RealisticRx && opts.Firmware.isCommunity() {
		panic("fakemachine: RealisticRx models the stock receive path only")
	}
	if opts.RetryIdle == 0 {
		opts.RetryIdle = defaultRetryIdle
	}
	if opts.JogKeepAlive == 0 {
		opts.JogKeepAlive = defaultJogKeepAlive
	}
	if opts.Blackout == 0 {
		opts.Blackout = scaleDuration(cfwBlackout, max(opts.TimeScale, 1))
	}
	if opts.DecompressPoll == 0 {
		opts.DecompressPoll = defaultDecompressPoll
	}
	m := &Machine{
		opts:        opts,
		in:          make(chan input, inputQueueLen),
		done:        make(chan struct{}),
		state:       "Idle",
		fw:          opts.Firmware,
		version:     versionOf(opts, opts.Firmware),
		diag:        defaultDiag(),
		files:       make(map[string][]byte, len(opts.Files)),
		retry:       time.NewTimer(time.Hour),
		noticeTimer: time.NewTimer(time.Hour),
		decTimer:    time.NewTimer(time.Hour),
		ctl:         make(chan func()),
	}
	m.retry.Stop()
	m.noticeTimer.Stop()
	m.decTimer.Stop()
	m.stepTimer = time.NewTimer(time.Hour)
	m.stepTimer.Stop()
	if opts.RealisticRx {
		if m.opts.TimeScale == 0 {
			m.opts.TimeScale = 1
		}
		m.rx = newRxModel(m.opts.TimeScale)
		m.rxIn = make(chan rxChunk, inputQueueLen)
	}
	for p, b := range opts.Files {
		m.files[p] = append([]byte(nil), b...)
	}
	m.Replug()
	m.wg.Add(1)
	go m.run()
	return m
}

// Port returns the host end of the current in-memory serial link.
func (m *Machine) Port() io.ReadWriteCloser {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.link.host
}

// Unplug closes the link; host reads and writes then fail. Machine state
// survives, like a USB cable pulled from a running machine. A transfer in
// progress is not abandoned: the fake does not model the firmware's 29 s
// give-up (protocol.md §3), so it stays in the transfer until a host B5.
func (m *Machine) Unplug() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.link.close()
}

// Replug replaces the link with a fresh one that Port then returns.
func (m *Machine) Replug() {
	m.mu.Lock()
	defer m.mu.Unlock()
	select {
	case <-m.done:
		// Closed: starting link goroutines now would outlive Close.
		return
	default:
	}
	if m.link != nil {
		m.link.close()
	}
	m.link = newLink(m.rxTick())
	m.statusFrom = time.Now().Add(m.opts.StatusDelay)
	m.wg.Add(2)
	go func(l *link) { defer m.wg.Done(); l.writeLoop() }(m.link)
	go func(l *link) { defer m.wg.Done(); m.readLoop(l) }(m.link)
}

// Close stops the fake and releases its goroutines.
func (m *Machine) Close() {
	m.mu.Lock()
	select {
	case <-m.done:
		m.mu.Unlock()
		return
	default:
	}
	close(m.done)
	m.link.close()
	m.mu.Unlock()
	m.wg.Wait()
}

// SetState sets the state reported in 81 status frames.
func (m *Machine) SetState(s string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = s
}

// State returns the state reported in 81 status frames.
func (m *Machine) State() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state
}

// Received returns, in order, every frame the fake accepted.
func (m *Machine) Received() []frame.Frame {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]frame.Frame(nil), m.received...)
}

// File returns a copy of a stored file.
func (m *Machine) File(path string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.files[path]
	return append([]byte(nil), b...), ok
}

// SetFile stores data at path, replacing any file there, as an edit on the
// machine would.
func (m *Machine) SetFile(path string, data []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.files[path] = bytes.Clone(data)
}

// rxTick is the host delivery interval; zero delivers at once.
func (m *Machine) rxTick() time.Duration {
	if !m.opts.RealisticRx || m.opts.RxTick < 0 {
		return 0
	}
	if m.opts.RxTick > 0 {
		return m.opts.RxTick
	}
	return scaleDuration(defaultRxTick, m.opts.TimeScale)
}

// Emit sends unsolicited output, such as an ALARM line.
func (m *Machine) Emit(f frame.Frame) { m.send(f) }

// DropNext discards the next n received frames that match, before any
// processing. It models the 16-byte UART FIFO overrunning while the
// firmware is busy (protocol.md §1 command receiver behaviour).
func (m *Machine) DropNext(match func(frame.Frame) bool, n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.drops = append(m.drops, dropRule{match: match, n: n})
}

func (m *Machine) send(f frame.Frame) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.emitLocked(frame.Encode(f))
}

func (m *Machine) readLoop(l *link) {
	// CRC is only checked during transfers (protocol.md §1), so the scanner
	// keeps bad-CRC frames and the run loop decides.
	sc := frame.NewScanner(maxTransferLen, false)
	buf := make([]byte, 4096)
	for {
		n, err := l.dev.Read(buf)
		now := time.Now()
		if m.rxIn != nil && n > 0 {
			// The receive model decides what the firmware reads, and when.
			select {
			case m.rxIn <- rxChunk{b: bytes.Clone(buf[:n]), at: now}:
			case <-m.done:
				return
			}
		}
		if m.rxIn != nil {
			if err != nil {
				return
			}
			continue
		}
		for _, it := range sc.Feed(buf[:n]) {
			if it.Frame == nil {
				continue
			}
			in := toInput(it, now)
			select {
			case m.in <- in:
			case <-m.done:
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// toInput keeps a scanned frame with whether its CRC matched: CRC is only
// checked during transfers (protocol.md §1), so the run loop decides.
func toInput(it frame.Item, at time.Time) input {
	w := it.Wire
	crc := uint16(w[len(w)-4])<<8 | uint16(w[len(w)-3])
	return input{f: *it.Frame, at: at, crcOK: frame.CRC16(w[2:len(w)-4]) == crc, wire: bytes.Clone(w)}
}

func (m *Machine) run() {
	defer m.wg.Done()
	defer m.retry.Stop()
	defer m.noticeTimer.Stop()
	defer m.stepTimer.Stop()
	defer m.decTimer.Stop()
	var pass <-chan time.Time
	if m.rx != nil {
		defer m.rx.timer.Stop()
		pass = m.rx.timer.C
	}
	for {
		select {
		case <-m.done:
			return
		case in := <-m.in:
			m.accept(in)
		case c := <-m.rxIn:
			m.rxArrive(c)
		case <-pass:
			m.rxAdvance(time.Now())
		case <-m.retry.C:
			m.retryIdle()
		case <-m.noticeTimer.C:
			m.finishCancel()
		case <-m.decTimer.C:
			m.decompressTick()
		case <-m.stepTimer.C:
			m.stepDue()
		case fn := <-m.ctl:
			fn()
		}
		if m.rx != nil {
			m.rxSchedule()
		}
	}
}

func (m *Machine) accept(in input) {
	if m.keepInFIFO(in) {
		return
	}
	if m.unheard(in) {
		return
	}
	// The SD-open window comes first: a frame the firmware never read
	// cannot also be the one a FIFO overrun loses.
	if in.at.Before(m.discardUntil) || m.consumeDrop(in.f) {
		return
	}
	// Outside transfers the command receiver drops LEN > 513 (§1).
	if m.xfer == nil && len(in.f.Payload)+3 > frame.MaxCommandLen {
		return
	}
	// Received records what the receiver accepted, including console
	// lines the ring buffer then rejects below.
	m.mu.Lock()
	m.received = append(m.received, in.f)
	m.mu.Unlock()
	if m.holdBehind(in) {
		return
	}
	m.decode(in)
}

// decode handles a received frame once the firmware gets to it.
func (m *Machine) decode(in input) {
	if m.xfer != nil {
		m.transferFrame(in)
		return
	}
	if m.dec != nil && in.f.Type == frame.TypeCtrlSingle {
		m.dec.a1 = append(m.dec.a1, in.f.Payload...)
		return
	}
	switch in.f.Type {
	case frame.TypeCtrlSingle:
		if len(in.f.Payload) == 1 {
			m.realtime(in.f.Payload[0])
		}
	case frame.TypeCtrlMulti, frame.TypeFileStart:
		// The payload plus the appended `\n` must fit the 255-byte console
		// ring buffer or it is silently dropped (protocol.md §1 size
		// limits; SerialConsole.cpp:196-210, RingBuffer.h:40-42).
		if len(in.f.Payload)+1 > consoleRingCapacity {
			return
		}
		if m.rx != nil && m.ringUsed()+len(in.f.Payload)+1 > consoleRingCapacity {
			m.mu.Lock()
			m.ringDropped += strings.Count(string(in.f.Payload), "\n") + 1
			m.mu.Unlock()
			return
		}
		m.countDiagnoses(in.f.Payload)
		if m.isCFW() {
			// One frame is one console line, `\n` included
			// (22/modules/communication/SerialConsole.cpp:259-270).
			if len(in.f.Payload) != 0 {
				m.handleLine(string(in.f.Payload), in.at)
			}
			return
		}
		// B0 is queued exactly like an A2 console line (§2).
		m.processLines(strings.Split(string(in.f.Payload), "\n"), in.at)
	default:
		// Unknown types, and B1-B6 outside a transfer, are ignored (§1).
	}
}

func (m *Machine) consumeDrop(f frame.Frame) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, r := range m.drops {
		if r.match(f) {
			if r.n--; r.n <= 0 {
				m.drops = append(m.drops[:i], m.drops[i+1:]...)
			} else {
				m.drops[i] = r
			}
			return true
		}
	}
	return false
}

// realtime handles A1 bytes (SerialConsole.cpp:159-175).
func (m *Machine) realtime(b byte) {
	if m.isCFW() && m.cfwRealtime(b) {
		return
	}
	m.mu.Lock()
	state := m.state
	switch b {
	case '?':
		if time.Now().Before(m.statusFrom) {
			m.mu.Unlock()
			return
		}
		status := m.statusLocked()
		m.mu.Unlock()
		m.send(frame.Frame{Type: frame.TypeStatus, Payload: []byte(status)})
		return
	case 0x18:
		m.mu.Unlock()
		m.halt(m.haltText(), false)
		return
	case '!':
		if state == "Idle" || state == "Run" {
			m.state = "Hold"
		}
	case '~':
		if state == "Hold" {
			m.state = "Idle"
		}
	}
	m.mu.Unlock()
}

// statusLocked renders the 81 reply.
func (m *Machine) statusLocked() string {
	if m.fw.isCommunity() {
		return m.cfwStatusLocked()
	}
	status := fmt.Sprintf(statusFormat, m.state)
	if m.isPlaying {
		status = strings.Replace(status, "|C:", playingField+"|C:", 1)
	}
	return status
}

// halt models a halt (0x18, or a limit hit when isLimit) that prints text.
// Stock's idle loop runs ON_HALT before it prints the 0x18 text
// (FW/modules/communication/SerialConsole.cpp:349-357); CFW prints first
// (22/.../SerialConsole.cpp:243-254), and a limit hit prints before ON_HALT
// on both (FW/.../Endstops.cpp:594-605, 22/.../Endstops.cpp:600-608).
func (m *Machine) halt(text string, isLimit bool) {
	m.mu.Lock()
	isTextFirst := isLimit || m.fw.isCommunity()
	before := m.state
	m.isHalted = true
	m.extOutOnHaltLocked()
	// Halt prints in every state, but Tool/Pause/Sleep/Wait outrank
	// Alarm in the reported state (Kernel.cpp:229-253).
	switch m.state {
	case "Tool", "Pause", "Sleep", "Wait":
	default:
		m.state = "Alarm"
	}
	m.mu.Unlock()
	if isTextFirst {
		m.send(frame.Text(text))
	}
	m.playerOnHalt(isLimit, before)
	if !isTextFirst {
		m.send(frame.Text(text))
	}
	m.haltSteps()
}

// processLines runs console lines in order, like the firmware's console
// queue (SerialConsole.cpp:212-228). Lines that arrive while a transfer, its
// cancel notice, a decompression or a blocking step (an abort drain) is
// pending wait until it ends.
func (m *Machine) processLines(lines []string, at time.Time) {
	for _, line := range lines {
		if line == "" {
			continue
		}
		if m.xfer != nil || m.notice != "" || m.dec != nil || m.step != nil {
			m.deferred = append(m.deferred, line)
			continue
		}
		if m.rx != nil {
			// The firmware runs a queued line in a later idle pass.
			m.rx.lines = append(m.rx.lines, line)
			continue
		}
		m.handleLine(line, at)
	}
}

func (m *Machine) handleLine(line string, at time.Time) {
	if r, ok := m.opts.Script[line]; ok {
		if m.isCFW() {
			m.runScripted(r)
			return
		}
		m.reply(r.Delay, r.Frames...)
		return
	}
	cmd, arg, _ := strings.Cut(line, " ")
	m.recordRequest(line, cmd)
	m.mu.Lock()
	state := m.state
	isHalted := m.isHalted
	m.mu.Unlock()
	if isHalted && playerCommands[cmd] {
		// FW/modules/utils/player/Player.cpp:278, 22/modules/utils/player/Player.cpp:521.
		return
	}
	if m.isCFW() && m.cfwLine(line, cmd, arg, state) {
		return
	}
	switch {
	case cmd == "upload":
		m.startUpload(unescapePath(arg), at)
	case cmd == "download":
		m.startDownload(unescapePath(arg))
	case line == "version":
		m.reply(0, frame.Text("version = "+m.versionReply()+"\n"))
	case line == "model":
		m.reply(0, frame.Text("model = CA1, C1, 0, 0\n"))
	case line == "ftype":
		m.reply(0, frame.Text("ftype = lz\n"))
	case line == "time":
		m.reply(0, frame.Text(fmt.Sprintf("time = %d\n", time.Now().Unix())))
	case cmd == "time":
		// Setting the clock is silent (SimpleShell.cpp:762-770).
	case line == "diagnose":
		m.reply(0, frame.Frame{Type: frame.TypeDiag, Payload: m.renderDiag()})
	case line == "get wcs":
		m.reply(0, frame.Text("[current WCS: G54]\n"), frame.Text("[G54:0.0000,0.0000,0.0000,0.0000,0.0000]\n"))
	case cmd == "ls":
		m.reply(0, m.listing(arg)...)
	case strings.HasPrefix(line, "$J"):
		m.jog(line)
	case strings.HasPrefix(line, "$F"), strings.HasPrefix(line, "$O"):
		// Stock has no override commands (FW/.../SimpleShell.cpp:359-361).
		m.reply(0, frame.Text("error:Invalid statement\n"))
	case line == "$X":
		if state == "Alarm" || isHalted {
			m.unlock()
			m.reply(0, frame.Text("[Caution: Unlocked]\nok\n"))
		}
	case cmd == "switch":
		m.switchCommand(arg)
	case isHalted && strings.ContainsRune("GMTS", rune(line[0])) && isRefusedWhileHalted(line):
		m.reply(0, frame.Text(errorAlarmLock))
	case line == "$H" || strings.ContainsRune("GMTS", rune(line[0])):
		switch line {
		case "$H":
			m.home()
		case "M999":
			if isHalted {
				m.unlock()
			}
		}
		m.applySwitches(line)
		m.reply(0, frame.Text("ok\r\n"))
	case cmd == "config-set":
		m.configSet(arg)
	case cmd == "echo":
		m.reply(0, frame.Text("echo: "+arg+"\r\n"))
	case line == "abort":
		m.abort(state)
	case line == "suspend":
		if state == "Pause" {
			// FW/.../Player.cpp:870-873.
			m.reply(0, frame.Text("Already suspended!\n"))
			return
		}
		if !m.jobActive(state) {
			// FW/.../Player.cpp:875-877, 22/.../Player.cpp:1316-1319.
			m.reply(0, frame.Text("Can not suspend when not playing file!\n"))
			return
		}
		m.setState("Pause")
		m.reply(0, frame.Text("Suspending , waiting for queue to empty...\n"))
	case line == "resume":
		m.setState("Run")
		m.reply(0, frame.Text("Playing file resumed\n"))
	case cmd == "play":
		m.setState("Run")
		m.SetPlaying(true)
		m.reply(0, frame.Text("Playing "+unescapePath(arg)+"\r\n"))
	case strings.HasPrefix(line, "ok"):
		// SimpleShell ignores lines starting with "ok" (:396-402).
	default:
		m.reply(0, frame.Text("error:Unsupported command - "+cmd+"\n"))
	}
}

func (m *Machine) setState(s string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = s
}

// abort models Player.cpp:504-556 (22/.../Player.cpp:734-806). With an
// AbortDrain it waits in Wait for the queue to empty before its text; CFW
// clears is_playing before that wait, stock only after it, and CFW then
// runs the M5 dwell (abortDwell).
func (m *Machine) abort(state string) {
	m.mu.Lock()
	fw := m.fw
	m.mu.Unlock()
	if fw == Community230 {
		m.cfw23Abort(state)
		return
	}
	if !m.jobActive(state) {
		m.reply(0, frame.Text("Not currently playing\r\n"))
		return
	}
	m.buffered = nil
	m.mu.Lock()
	if m.fw.isCommunity() {
		m.isPlaying = false
		m.hasLastProgress = true
	}
	m.mu.Unlock()
	finish := func() {
		m.setState("Idle")
		m.SetPlaying(false)
		if fw.isCommunity() {
			m.abortDwell()
			return
		}
		m.reply(0, frame.Text(abortedText))
	}
	// A suspended job's queue is already empty, so the wait returns at once
	// (FW/.../Player.cpp:515-519, 22/.../Player.cpp:770-774).
	if m.opts.AbortDrain == 0 || state == "Pause" {
		finish()
		return
	}
	m.setState("Wait")
	m.startStep(stepAbortDrain, m.opts.AbortDrain, finish)
}

// jobActive is the firmware's playing_file; Run and Pause stand for it on
// stock, and CFW's is_playing counts too.
func (m *Machine) jobActive(state string) bool {
	if state == "Run" || state == "Pause" {
		return true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fw.isCommunity() && m.isPlaying
}

func (m *Machine) configSet(arg string) {
	f := strings.Fields(arg)
	if len(f) < 3 {
		m.reply(0, frame.Text("error:Unsupported command - config-set\n"))
		return
	}
	m.reply(0, frame.Text(fmt.Sprintf("%s: %s has been set to %s\r\n", f[0], f[1], f[2])))
}

// reply queues console output. A delayed entry holds back the replies to
// later lines, as the firmware runs lines one at a time, but never status
// or transfer frames, which bypass this queue.
func (m *Machine) reply(delay time.Duration, frames ...frame.Frame) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.draining && delay == 0 {
		for _, f := range frames {
			m.emitLocked(frame.Encode(f))
		}
		return
	}
	m.console = append(m.console, consoleEntry{delay: delay, frames: frames})
	if !m.draining {
		m.draining = true
		m.wg.Add(1)
		go m.drainConsole()
	}
}

func (m *Machine) drainConsole() {
	defer m.wg.Done()
	for {
		m.mu.Lock()
		if len(m.console) == 0 {
			m.draining = false
			m.mu.Unlock()
			return
		}
		e := m.console[0]
		m.console = m.console[1:]
		m.mu.Unlock()
		if e.delay > 0 {
			t := time.NewTimer(e.delay)
			select {
			case <-t.C:
			case <-m.done:
				t.Stop()
				return
			}
		}
		for _, f := range e.frames {
			m.send(f)
		}
	}
}

// link is one in-memory serial connection. Output is queued so a host that
// is slow to read never blocks the fake.
type link struct {
	host, dev net.Conn
	// tick, when set, delivers output in batches on tick boundaries.
	tick   time.Duration
	start  time.Time
	done   chan struct{}
	mu     sync.Mutex
	cond   *sync.Cond
	queue  []outChunk
	closed bool
}

// outChunk is output the host may see from ready on (zero: at once).
type outChunk struct {
	b     []byte
	ready time.Time
}

func newLink(tick time.Duration) *link {
	host, dev := net.Pipe()
	l := &link{host: host, dev: dev, tick: tick, start: time.Now(), done: make(chan struct{})}
	l.cond = sync.NewCond(&l.mu)
	return l
}

func (l *link) enqueue(b []byte, ready time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.queue = append(l.queue, outChunk{b: b, ready: ready})
	l.cond.Signal()
}

// deliverAt is when output ready at ready reaches the host.
func (l *link) deliverAt(ready time.Time) time.Time {
	if l.tick <= 0 || ready.IsZero() {
		return ready
	}
	n := (ready.Sub(l.start) + l.tick - 1) / l.tick
	return l.start.Add(n * l.tick)
}

func (l *link) writeLoop() {
	for {
		l.mu.Lock()
		for len(l.queue) == 0 && !l.closed {
			l.cond.Wait()
		}
		if l.closed {
			l.mu.Unlock()
			return
		}
		at := l.deliverAt(l.queue[0].ready)
		l.mu.Unlock()
		if d := time.Until(at); d > 0 {
			t := time.NewTimer(d)
			select {
			case <-t.C:
			case <-l.done:
				t.Stop()
				return
			}
		}
		// Everything due by now goes in one write, as one USB transfer.
		l.mu.Lock()
		var b []byte
		now := time.Now()
		for len(l.queue) != 0 && !l.deliverAt(l.queue[0].ready).After(now) {
			b = append(b, l.queue[0].b...)
			l.queue = l.queue[1:]
		}
		l.mu.Unlock()
		if len(b) == 0 {
			continue
		}
		if _, err := l.dev.Write(b); err != nil {
			return
		}
	}
}

func (l *link) close() {
	l.mu.Lock()
	if !l.closed {
		close(l.done)
	}
	l.closed = true
	l.queue = nil
	l.cond.Broadcast()
	l.mu.Unlock()
	l.host.Close()
	l.dev.Close()
}
