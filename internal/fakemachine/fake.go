// Package fakemachine is a test-only model of the serial side of a Carvera
// Air running stock firmware 1.0.8, as described in docs/protocol.md.
package fakemachine

import (
	"fmt"
	"io"
	"net"
	"sort"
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
	// lsFlushBytes is where the firmware flushes an 83 listing chunk
	// (SimpleShell.cpp:455-465).
	lsFlushBytes = 4000
	// fileTimestamp is the modification time listed for every file; the
	// fake has no clock-backed file system.
	fileTimestamp = "20260101000000"
	inputQueueLen = 1024
)

const statusFormat = "<%s|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1|W:0.00|C:2,0,0,1>\n"

// Reply is a scripted answer to one A2 line.
type Reply struct {
	Delay  time.Duration
	Frames []frame.Frame
}

// Options configures a Machine. Zero values give stock behaviour.
type Options struct {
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

	// Owned by the run goroutine.
	xfer         *transfer
	discardUntil time.Time
	notice       string
	deferred     []string
	retry        *time.Timer
	noticeTimer  *time.Timer
}

type input struct {
	f     frame.Frame
	at    time.Time
	crcOK bool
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
	if opts.Version == "" {
		opts.Version = defaultVersion
	}
	if opts.RetryIdle == 0 {
		opts.RetryIdle = defaultRetryIdle
	}
	m := &Machine{
		opts:        opts,
		in:          make(chan input, inputQueueLen),
		done:        make(chan struct{}),
		state:       "Idle",
		files:       make(map[string][]byte, len(opts.Files)),
		retry:       time.NewTimer(time.Hour),
		noticeTimer: time.NewTimer(time.Hour),
	}
	m.retry.Stop()
	m.noticeTimer.Stop()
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
// survives, like a USB cable pulled from a running machine.
func (m *Machine) Unplug() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.link.close()
}

// Replug replaces the link with a fresh one that Port then returns.
func (m *Machine) Replug() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.link != nil {
		m.link.close()
	}
	m.link = newLink()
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
	m.link.enqueue(frame.Encode(f))
}

func (m *Machine) readLoop(l *link) {
	// CRC is only checked during transfers (protocol.md §1), so the scanner
	// keeps bad-CRC frames and the run loop decides.
	sc := frame.NewScanner(maxTransferLen, false)
	buf := make([]byte, 4096)
	for {
		n, err := l.dev.Read(buf)
		now := time.Now()
		for _, it := range sc.Feed(buf[:n]) {
			if it.Frame == nil {
				continue
			}
			w := it.Wire
			crc := uint16(w[len(w)-4])<<8 | uint16(w[len(w)-3])
			in := input{f: *it.Frame, at: now, crcOK: frame.CRC16(w[2:len(w)-4]) == crc}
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

func (m *Machine) run() {
	defer m.wg.Done()
	defer m.retry.Stop()
	defer m.noticeTimer.Stop()
	for {
		select {
		case <-m.done:
			return
		case in := <-m.in:
			m.accept(in)
		case <-m.retry.C:
			m.retryIdle()
		case <-m.noticeTimer.C:
			m.finishCancel()
		}
	}
}

func (m *Machine) accept(in input) {
	if m.consumeDrop(in.f) || in.at.Before(m.discardUntil) {
		return
	}
	// Outside transfers the command receiver drops LEN > 513 (§1).
	if m.xfer == nil && len(in.f.Payload)+3 > frame.MaxCommandLen {
		return
	}
	m.mu.Lock()
	m.received = append(m.received, in.f)
	m.mu.Unlock()

	if m.xfer != nil {
		m.transferFrame(in)
		return
	}
	switch in.f.Type {
	case frame.TypeCtrlSingle:
		if len(in.f.Payload) == 1 {
			m.realtime(in.f.Payload[0])
		}
	case frame.TypeCtrlMulti, frame.TypeFileStart:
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
	m.mu.Lock()
	state := m.state
	switch b {
	case '?':
		m.mu.Unlock()
		m.send(frame.Frame{Type: frame.TypeStatus, Payload: []byte(fmt.Sprintf(statusFormat, state))})
		return
	case 0x18:
		// Halt prints in every state, but Tool/Pause/Sleep/Wait outrank
		// Alarm in the reported state (Kernel.cpp:229-253).
		switch state {
		case "Tool", "Pause", "Sleep", "Wait":
		default:
			m.state = "Alarm"
		}
		m.mu.Unlock()
		m.send(frame.Text("ALARM: Abort during cycle\r\n"))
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

// processLines runs console lines in order, like the firmware's console
// queue (SerialConsole.cpp:212-228). Lines that arrive while a transfer or
// its cancel notice is pending wait until it ends.
func (m *Machine) processLines(lines []string, at time.Time) {
	for _, line := range lines {
		if line == "" {
			continue
		}
		if m.xfer != nil || m.notice != "" {
			m.deferred = append(m.deferred, line)
			continue
		}
		m.handleLine(line, at)
	}
}

func (m *Machine) handleLine(line string, at time.Time) {
	if r, ok := m.opts.Script[line]; ok {
		m.reply(r.Delay, r.Frames...)
		return
	}
	cmd, arg, _ := strings.Cut(line, " ")
	m.mu.Lock()
	state := m.state
	m.mu.Unlock()
	switch {
	case cmd == "upload":
		m.startUpload(unescapePath(arg), at)
	case cmd == "download":
		m.startDownload(unescapePath(arg))
	case line == "version":
		m.reply(0, frame.Text("version = "+m.opts.Version+"\n"))
	case line == "model":
		m.reply(0, frame.Text("model = CA1, C1, 0, 0\n"))
	case line == "ftype":
		m.reply(0, frame.Text("ftype = lz\n"))
	case line == "time":
		m.reply(0, frame.Text(fmt.Sprintf("time = %d\n", time.Now().Unix())))
	case cmd == "time":
		// Setting the clock is silent (SimpleShell.cpp:762-770).
	case line == "diagnose":
		m.reply(0, frame.Frame{Type: frame.TypeDiag, Payload: []byte("{S:0,0|L:0,0}\n")})
	case line == "get wcs":
		m.reply(0, frame.Text("[current WCS: G54]\n"), frame.Text("[G54:0.0000,0.0000,0.0000,0.0000,0.0000]\n"))
	case cmd == "ls":
		m.reply(0, m.listing(arg)...)
	case strings.HasPrefix(line, "$J"):
		// A successful jog prints nothing (SimpleShell.cpp:354-357).
	case line == "$X":
		if state == "Alarm" {
			m.setState("Idle")
			m.reply(0, frame.Text("[Caution: Unlocked]\nok\n"))
		}
	case line == "$H" || strings.ContainsRune("GMTS", rune(line[0])):
		m.reply(0, frame.Text("ok\r\n"))
	case cmd == "config-set":
		m.configSet(arg)
	case cmd == "echo":
		m.reply(0, frame.Text("echo: "+arg+"\r\n"))
	case line == "abort":
		m.abort(state)
	case line == "suspend":
		m.setState("Pause")
		m.reply(0, frame.Text("Suspending , waiting for queue to empty...\n"))
	case line == "resume":
		m.setState("Run")
		m.reply(0, frame.Text("Playing file resumed\n"))
	case cmd == "play":
		m.setState("Run")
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

// abort models Player.cpp:504-556; Run and Pause stand for "playing".
func (m *Machine) abort(state string) {
	if state != "Run" && state != "Pause" {
		m.reply(0, frame.Text("Not currently playing\r\n"))
		return
	}
	m.setState("Idle")
	m.reply(0, frame.Text("Aborted playing or paused file. \r\n"))
}

func (m *Machine) configSet(arg string) {
	f := strings.Fields(arg)
	if len(f) < 3 {
		m.reply(0, frame.Text("error:Unsupported command - config-set\n"))
		return
	}
	m.reply(0, frame.Text(fmt.Sprintf("%s: %s has been set to %s\r\n", f[0], f[1], f[2])))
}

// listing answers `ls -e -s <dir>` with 83 chunks and 84, or 85 when the
// directory has no entries (SimpleShell.cpp:400-470).
func (m *Machine) listing(arg string) []frame.Frame {
	fields := strings.Fields(arg)
	if len(fields) == 0 {
		return []frame.Frame{{Type: frame.TypeLoadError, Payload: []byte("Could not open directory!\r\n")}}
	}
	dir := strings.TrimSuffix(unescapePath(fields[len(fields)-1]), "/") + "/"
	sizes := map[string]int{}
	m.mu.Lock()
	for p, b := range m.files {
		rest, ok := strings.CutPrefix(p, dir)
		if !ok || rest == "" {
			continue
		}
		if child, _, isDir := strings.Cut(rest, "/"); isDir {
			sizes[child+"/"] = 0
		} else {
			sizes[child] = len(b)
		}
	}
	m.mu.Unlock()
	if len(sizes) == 0 {
		return []frame.Frame{{Type: frame.TypeLoadError, Payload: []byte("Could not open directory!\r\n")}}
	}
	names := make([]string, 0, len(sizes))
	for n := range sizes {
		names = append(names, n)
	}
	sort.Strings(names)

	var out []frame.Frame
	var chunk []byte
	for _, n := range names {
		chunk = fmt.Appendf(chunk, "%s %d %s\r\n", strings.ReplaceAll(n, " ", "\x01"), sizes[n], fileTimestamp)
		if len(chunk) >= lsFlushBytes {
			out = append(out, frame.Frame{Type: frame.TypeLoadInfo, Payload: chunk})
			chunk = nil
		}
	}
	if len(chunk) != 0 {
		out = append(out, frame.Frame{Type: frame.TypeLoadInfo, Payload: chunk})
	}
	return append(out, frame.Frame{Type: frame.TypeLoadFinish, Payload: []byte("Load directory finished.\r\n")})
}

// unescapePath reverses the clients' path escaping (utils.cpp:122-157).
func unescapePath(p string) string {
	return strings.NewReplacer("\x01", " ", "\x02", "?", "\x03", "*", "\x04", "!", "\x05", "~").Replace(p)
}

// reply queues console output. A delayed entry holds back the replies to
// later lines, as the firmware runs lines one at a time, but never status
// or transfer frames, which bypass this queue.
func (m *Machine) reply(delay time.Duration, frames ...frame.Frame) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.draining && delay == 0 {
		for _, f := range frames {
			m.link.enqueue(frame.Encode(f))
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
	mu        sync.Mutex
	cond      *sync.Cond
	queue     [][]byte
	closed    bool
}

func newLink() *link {
	host, dev := net.Pipe()
	l := &link{host: host, dev: dev}
	l.cond = sync.NewCond(&l.mu)
	return l
}

func (l *link) enqueue(b []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.queue = append(l.queue, b)
	l.cond.Signal()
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
		b := l.queue[0]
		l.queue = l.queue[1:]
		l.mu.Unlock()
		if _, err := l.dev.Write(b); err != nil {
			return
		}
	}
}

func (l *link) close() {
	l.mu.Lock()
	l.closed = true
	l.queue = nil
	l.cond.Broadcast()
	l.mu.Unlock()
	l.host.Close()
	l.dev.Close()
}
