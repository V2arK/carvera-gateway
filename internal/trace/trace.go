// Package trace writes the optional serial trace: one line per frame written
// to or read from the machine, for diagnosing frame loss without a socat tap.
package trace

import (
	"bufio"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

const (
	// DirWrite marks a frame written to the machine.
	DirWrite = '>'
	// DirRead marks bytes read from the machine.
	DirRead = '<'
	// OriginGateway is the origin of frames the gateway writes on its own
	// account.
	OriginGateway = "gateway"
	// OriginMachine is the origin of everything read from the machine.
	OriginMachine = "machine"
	// DefaultMaxSize is the size at which the file rotates.
	DefaultMaxSize = 50 << 20

	// fileMode keeps the file private: it can contain config values.
	fileMode = 0o600
	// rotatedSuffix names the single old file kept after a rotation.
	rotatedSuffix = ".1"
	// queueLen bounds the lines waiting for the writer; the link drops lines
	// instead of waiting when it is full.
	queueLen = 8192
	// timeLayout is RFC 3339 with a fixed nanosecond width, so lines align.
	timeLayout = "2006-01-02T15:04:05.000000000Z07:00"
	// rawType is the type column of bytes that are not part of a frame.
	rawType = "RAW"
	// emptyHex stands for a B-frame without payload.
	emptyHex = "-"
	// dropReportEvery is how often a growing drop count is logged.
	dropReportEvery = 10 * time.Second
)

// entry is one traced item, formatted by the writer goroutine so the link
// pays only for a copy.
type entry struct {
	at      time.Time
	dir     byte
	origin  string
	typ     string
	payload string
}

// Tracer queues trace lines for one goroutine that owns the file. A nil
// *Tracer is valid and does nothing, so a disabled trace costs a nil check.
type Tracer struct {
	lines   chan entry
	dropped atomic.Uint64
	now     func() time.Time
	quit    chan struct{}
	done    chan struct{}
	log     *slog.Logger

	path    string
	maxSize int64
	file    *os.File
	w       *bufio.Writer
	size    int64
}

// Open starts a trace appending to path. An empty path returns a nil tracer.
func Open(path string, log *slog.Logger) (*Tracer, error) {
	if path == "" {
		return nil, nil
	}
	return open(path, log, DefaultMaxSize, time.Now)
}

func open(path string, log *slog.Logger, maxSize int64, now func() time.Time) (*Tracer, error) {
	t := &Tracer{
		lines:   make(chan entry, queueLen),
		now:     now,
		quit:    make(chan struct{}),
		done:    make(chan struct{}),
		log:     log,
		path:    path,
		maxSize: maxSize,
	}
	if err := t.create(); err != nil {
		return nil, err
	}
	// The existing size counts, so a restart does not double the file.
	if st, err := t.file.Stat(); err == nil {
		t.size = st.Size()
	}
	go t.run()
	return t, nil
}

func (t *Tracer) create() error {
	f, err := os.OpenFile(t.path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, fileMode)
	if err != nil {
		return fmt.Errorf("open serial trace: %w", err)
	}
	t.file = f
	t.w = bufio.NewWriter(f)
	t.size = 0
	return nil
}

// Frame traces one frame. Every B-frame payload is hex, because transfer
// data is binary; other payloads are escaped text.
func (t *Tracer) Frame(dir byte, origin string, f frame.Frame) {
	if t == nil {
		return
	}
	payload := strconv.Quote(string(f.Payload))
	if f.Type >= frame.TypeFileStart && f.Type <= frame.TypeFileRetry {
		payload = hexPayload(f.Payload)
	}
	t.enqueue(entry{
		at:      t.now(),
		dir:     dir,
		origin:  origin,
		typ:     fmt.Sprintf("%02X %d", f.Type, len(f.Payload)),
		payload: payload,
	})
}

// hexPayload encodes a B-frame payload; an empty one (B5) is marked so the
// payload column is never blank.
func hexPayload(b []byte) string {
	if len(b) == 0 {
		return emptyHex
	}
	return hex.EncodeToString(b)
}

// Raw traces bytes that are not part of a frame.
func (t *Tracer) Raw(dir byte, origin string, b []byte) {
	if t == nil {
		return
	}
	t.enqueue(entry{
		at:      t.now(),
		dir:     dir,
		origin:  origin,
		typ:     fmt.Sprintf("%s %d", rawType, len(b)),
		payload: strconv.Quote(string(b)),
	})
}

func (t *Tracer) enqueue(e entry) {
	select {
	case t.lines <- e:
	default:
		t.dropped.Add(1)
	}
}

// Dropped is the number of lines lost because the queue was full.
func (t *Tracer) Dropped() uint64 { return t.dropped.Load() }

// Close writes what is queued, flushes and closes the file. Lines traced
// after Close are dropped.
func (t *Tracer) Close() {
	if t == nil {
		return
	}
	close(t.quit)
	<-t.done
}

func (t *Tracer) run() {
	defer close(t.done)
	report := time.NewTicker(dropReportEvery)
	defer report.Stop()
	var reported uint64
	for {
		select {
		case e := <-t.lines:
			t.write(e)
			// Flush when idle, so the file can be followed live while a burst
			// is still written in large blocks.
			if len(t.lines) == 0 {
				t.flush()
			}
		case <-report.C:
			reported = t.reportDrops(reported)
		case <-t.quit:
			for {
				select {
				case e := <-t.lines:
					t.write(e)
				default:
					t.flush()
					if err := t.file.Close(); err != nil {
						t.log.Warn("closing serial trace", "err", err)
					}
					if n := t.Dropped(); n != 0 {
						t.log.Warn("serial trace dropped lines", "dropped", n)
					}
					return
				}
			}
		}
	}
}

func (t *Tracer) reportDrops(reported uint64) uint64 {
	n := t.Dropped()
	if n != reported {
		t.log.Warn("serial trace dropping lines, disk too slow", "dropped", n)
	}
	return n
}

func (t *Tracer) write(e entry) {
	line := e.at.UTC().Format(timeLayout) + " " + string(e.dir) + " " + e.origin + " " + e.typ + " " + e.payload + "\n"
	if t.size != 0 && t.size+int64(len(line)) > t.maxSize {
		t.rotate()
	}
	n, err := t.w.WriteString(line)
	t.size += int64(n)
	if err != nil {
		t.dropped.Add(1)
		t.log.Warn("writing serial trace", "err", err)
	}
}

func (t *Tracer) flush() {
	if err := t.w.Flush(); err != nil {
		t.log.Warn("flushing serial trace", "err", err)
	}
}

// rotate moves the file to path.1, replacing the previous old file. If that
// fails the current file keeps growing rather than losing lines; the size
// restarts from zero so the retry comes a full limit later, not per line.
func (t *Tracer) rotate() {
	t.flush()
	if err := t.file.Close(); err != nil {
		t.log.Warn("closing serial trace for rotation", "err", err)
	}
	if err := os.Rename(t.path, t.path+rotatedSuffix); err != nil {
		t.log.Warn("rotating serial trace", "err", err)
	}
	if err := t.create(); err != nil {
		t.log.Error("reopening serial trace after rotation", "err", err)
	}
}
