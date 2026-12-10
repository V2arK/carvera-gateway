package fakemachine

import (
	"strings"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

// The realistic receive model (Options.RealisticRx) follows docs/design.md
// "Serial writes": the firmware has no receive interrupt and reads its
// 16-byte UART FIFO only from on_idle, one frame per pass, alternating with
// running one queued console line; it is deaf while a handler runs and while
// it transmits (serial_putc spins).
const (
	// uartFIFOLen is the LPC1768 UART receive FIFO; bytes beyond it are lost.
	uartFIFOLen = 16
	// byteTime is one byte at 115200 8N1.
	byteTime = 87 * time.Microsecond
	// parserWait is how long the firmware's frame parser waits for the rest
	// of a frame before giving it up.
	parserWait = 100 * time.Millisecond
	// defaultRxTick is how often the host side sees machine output (the FTDI
	// latency timer).
	defaultRxTick = 16 * time.Millisecond
)

const (
	headerHi, headerLo = 0x86, 0x68
	footerHi, footerLo = 0x55, 0xAA
	// lenEnd is where LEN ends; frameOverhead is header + LEN + footer.
	lenEnd        = 4
	frameOverhead = 6
	minFrameLen   = 3
)

// rxChunk is one read from the host with the time it arrived.
type rxChunk struct {
	b  []byte
	at time.Time
}

// rxModel is the firmware's receive side. It is owned by the run goroutine;
// the transmit end time it depends on is Machine.txEnd, under Machine.mu.
type rxModel struct {
	byteTime   time.Duration
	parserWait time.Duration
	// clock is the time of the last event handled; passes never run earlier.
	clock time.Time
	// busyUntil is when the running console line's handler returns.
	busyUntil time.Time
	fifo      []byte
	lines     []string
	// isReadNext is set after a pass ran a line, so the next pass reads a
	// frame before it runs another line.
	isReadNext bool
	parser     rxParser
	timer      *time.Timer
}

func newRxModel(scale float64) *rxModel {
	t := time.NewTimer(time.Hour)
	t.Stop()
	return &rxModel{
		byteTime:   scaleDuration(byteTime, scale),
		parserWait: scaleDuration(parserWait, scale),
		timer:      t,
	}
}

func scaleDuration(d time.Duration, scale float64) time.Duration {
	return time.Duration(float64(d) * scale)
}

// rxParser assembles one frame at a time the way the firmware does: once it
// has a header it takes the next LEN-derived bytes as that frame, whatever
// they are, until parserWait passes. A frame whose tail the FIFO lost thus
// swallows the head of the next one.
type rxParser struct {
	buf      []byte
	need     int
	deadline time.Time
}

func (p *rxParser) reset() {
	p.buf = p.buf[:0]
	p.need = 0
}

// push adds one byte read at at and returns a complete, well-formed frame.
func (p *rxParser) push(b byte, at time.Time, wait time.Duration) ([]byte, bool) {
	if len(p.buf) != 0 && at.After(p.deadline) {
		p.reset()
	}
	switch len(p.buf) {
	case 0:
		if b != headerHi {
			return nil, false
		}
		p.deadline = at.Add(wait)
	case 1:
		if b != headerLo {
			p.reset()
			return p.push(b, at, wait)
		}
	}
	p.buf = append(p.buf, b)
	if len(p.buf) == lenEnd {
		n := int(p.buf[2])<<8 | int(p.buf[3])
		if n < minFrameLen || n > maxTransferLen {
			p.reset()
			return nil, false
		}
		p.need = n + frameOverhead
	}
	if p.need == 0 || len(p.buf) < p.need {
		return nil, false
	}
	wire := append([]byte(nil), p.buf...)
	p.reset()
	if wire[len(wire)-2] != footerHi || wire[len(wire)-1] != footerLo {
		return nil, false
	}
	return wire, true
}

// deafUntil is when the firmware next polls the UART.
func (m *Machine) deafUntil() time.Time {
	m.mu.Lock()
	t := m.txEnd
	m.mu.Unlock()
	if m.rx.busyUntil.After(t) {
		return m.rx.busyUntil
	}
	return t
}

func (m *Machine) rxHasWork() bool { return len(m.rx.lines) != 0 || len(m.rx.fifo) != 0 }

// rxBusyAt reports whether a pass at t has something to do besides reading
// the UART; a line held by HoldConsole does not count, because the idle loop
// keeps polling the UART during a dwell.
func (m *Machine) rxBusyAt(t time.Time) bool {
	return len(m.rx.fifo) != 0 || (len(m.rx.lines) != 0 && !m.consoleHeldAt(t))
}

func (m *Machine) rxPassTime() time.Time {
	p := m.rx.clock
	if d := m.deafUntil(); d.After(p) {
		p = d
	}
	// With only held lines queued, the next pass with work is when the hold ends.
	if hold := m.consoleHoldEnd(); len(m.rx.fifo) == 0 && hold.After(p) {
		p = hold
	}
	return p
}

// rxArrive handles bytes from the host: they reach the parser if the
// firmware is polling the UART when they arrive, else wait in the FIFO.
func (m *Machine) rxArrive(c rxChunk) {
	m.rxAdvance(c.at)
	if c.at.After(m.rx.clock) {
		m.rx.clock = c.at
	}
	for _, b := range c.b {
		if m.rxBusyAt(c.at) || m.deafUntil().After(c.at) {
			if len(m.rx.fifo) < uartFIFOLen {
				m.rx.fifo = append(m.rx.fifo, b)
			}
			continue
		}
		if wire, ok := m.rx.parser.push(b, c.at, m.rx.parserWait); ok {
			m.rx.isReadNext = false
			m.rxFrame(wire, c.at)
			m.rxAdvance(c.at)
		}
	}
}

// rxAdvance runs every idle pass due by now.
func (m *Machine) rxAdvance(now time.Time) {
	for m.rxHasWork() {
		p := m.rxPassTime()
		if p.After(now) {
			return
		}
		m.rxPass(p)
	}
}

// rxPass is one on_idle pass at p: run one queued console line, then, once
// the firmware is listening again, read one frame from the FIFO.
func (m *Machine) rxPass(p time.Time) {
	m.rx.clock = p
	if !m.rx.isReadNext && len(m.rx.lines) != 0 && !m.consoleHeldAt(p) {
		if m.xfer != nil || m.notice != "" || m.dec != nil || m.step != nil {
			// A line the firmware has not run yet waits for the transfer, the
			// decompression or the drain like one that arrived during it.
			m.deferred = append(m.deferred, m.rx.lines...)
			m.rx.lines = nil
			return
		}
		line := m.rx.lines[0]
		m.rx.lines = m.rx.lines[1:]
		cmd, _, _ := strings.Cut(line, " ")
		start := p.Add(m.opts.Busy[cmd])
		m.rx.busyUntil = start
		m.withOutputAt(start, func() { m.handleLine(line, start) })
		m.rx.isReadNext = true
		if m.deafUntil().After(p) {
			return
		}
	}
	m.rx.isReadNext = false
	for len(m.rx.fifo) != 0 {
		b := m.rx.fifo[0]
		m.rx.fifo = m.rx.fifo[1:]
		if wire, ok := m.rx.parser.push(b, p, m.rx.parserWait); ok {
			m.rxFrame(wire, p)
			return
		}
	}
}

// rxFrame processes one complete frame read at at.
func (m *Machine) rxFrame(wire []byte, at time.Time) {
	items := frame.NewScanner(maxTransferLen, false).Feed(wire)
	if len(items) != 1 || items[0].Frame == nil {
		return
	}
	m.withOutputAt(at, func() { m.accept(toInput(items[0], at)) })
}

// withOutputAt makes output produced by fn start transmitting at at, the
// model's time of the event, rather than when the run goroutine got to it.
func (m *Machine) withOutputAt(at time.Time, fn func()) {
	m.mu.Lock()
	m.outAt = at
	m.mu.Unlock()
	fn()
	m.mu.Lock()
	m.outAt = time.Time{}
	m.mu.Unlock()
}

// rxSchedule wakes the run goroutine for the next pass that has work.
func (m *Machine) rxSchedule() {
	if !m.rxHasWork() {
		m.rx.timer.Stop()
		return
	}
	m.rx.timer.Reset(max(time.Until(m.rxPassTime()), 0))
}

// emitLocked queues output for the host. In the realistic model each frame
// occupies the transmitter for its length in byte times, the firmware is
// deaf meanwhile, and the host sees it only once it has been sent.
func (m *Machine) emitLocked(b []byte) {
	if m.rx == nil {
		m.link.enqueue(b, time.Time{})
		return
	}
	start := m.outAt
	if start.IsZero() {
		start = time.Now()
	}
	if m.txEnd.After(start) {
		start = m.txEnd
	}
	m.txEnd = start.Add(time.Duration(len(b)) * m.rx.byteTime)
	m.link.enqueue(b, m.txEnd)
}
