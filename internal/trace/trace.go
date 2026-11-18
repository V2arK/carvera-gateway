// Package trace writes the optional serial trace: one line per frame written
// to or read from the machine, for diagnosing frame loss without a socat tap.
package trace

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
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
	// failedMark ends the line of a frame whose port write failed.
	failedMark = "ERR"
	// retryEvery is how often a growing drop count is logged and an unusable
	// file is reopened.
	retryEvery = 10 * time.Second
)

// entry is one traced item. The writer goroutine formats it, so the link
// pays only for a copy of the payload.
type entry struct {
	at       time.Time
	dir      byte
	origin   string
	isRaw    bool
	isFailed bool
	typ      byte
	payload  []byte
}

// Tracer queues trace lines for one goroutine that owns the file. A nil
// *Tracer is valid and does nothing, so a disabled trace costs a nil check.
type Tracer struct {
	lines chan entry
	// queueDropped counts lines lost to a full queue, writeDropped lines lost
	// because the file could not be written.
	queueDropped atomic.Uint64
	writeDropped atomic.Uint64
	quit         chan struct{}
	done         chan struct{}
	closeOnce    sync.Once
	log          *slog.Logger

	// The fields below belong to the writer goroutine. w is nil while the
	// file is unusable.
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
	return open(path, log, DefaultMaxSize)
}

func open(path string, log *slog.Logger, maxSize int64) (*Tracer, error) {
	t := &Tracer{
		lines:   make(chan entry, queueLen),
		quit:    make(chan struct{}),
		done:    make(chan struct{}),
		log:     log,
		path:    path,
		maxSize: maxSize,
	}
	if err := t.create(); err != nil {
		return nil, err
	}
	go t.run()
	return t, nil
}

// create opens the file for appending; the existing size counts, so a restart
// does not double the file. The mode is forced because OpenFile leaves an
// existing file's permissions alone.
func (t *Tracer) create() error {
	f, err := os.OpenFile(t.path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, fileMode)
	if err != nil {
		return fmt.Errorf("open serial trace: %w", err)
	}
	if err := f.Chmod(fileMode); err != nil {
		f.Close()
		return fmt.Errorf("restrict serial trace: %w", err)
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return fmt.Errorf("stat serial trace: %w", err)
	}
	t.file = f
	t.w = bufio.NewWriter(f)
	t.size = st.Size()
	return nil
}

// Frame traces one frame stamped at. Every B-frame payload is hex, because
// transfer data is binary; other payloads are escaped text.
func (t *Tracer) Frame(at time.Time, dir byte, origin string, f frame.Frame) {
	if t == nil {
		return
	}
	t.enqueue(entry{at: at, dir: dir, origin: origin, typ: f.Type, payload: bytes.Clone(f.Payload)})
}

// FailedWrite traces a frame whose port write returned an error; the bytes
// may or may not have reached the machine.
func (t *Tracer) FailedWrite(at time.Time, origin string, f frame.Frame) {
	if t == nil {
		return
	}
	t.enqueue(entry{at: at, dir: DirWrite, origin: origin, typ: f.Type, isFailed: true, payload: bytes.Clone(f.Payload)})
}

// Raw traces bytes that are not part of a frame.
func (t *Tracer) Raw(at time.Time, dir byte, origin string, b []byte) {
	if t == nil {
		return
	}
	t.enqueue(entry{at: at, dir: dir, origin: origin, isRaw: true, payload: bytes.Clone(b)})
}

func (t *Tracer) enqueue(e entry) {
	select {
	case t.lines <- e:
	default:
		t.queueDropped.Add(1)
	}
}

// Dropped is the number of lines lost because the queue was full.
func (t *Tracer) Dropped() uint64 { return t.queueDropped.Load() }

// WriteFailures is the number of lines lost because the file could not be
// written.
func (t *Tracer) WriteFailures() uint64 { return t.writeDropped.Load() }

// Close writes what is queued, flushes and closes the file. Lines traced
// after Close are dropped. It is safe to call more than once.
func (t *Tracer) Close() {
	if t == nil {
		return
	}
	t.closeOnce.Do(func() { close(t.quit) })
	<-t.done
}

func (t *Tracer) run() {
	defer close(t.done)
	tick := time.NewTicker(retryEvery)
	defer tick.Stop()
	var reportedQueue uint64
	for {
		select {
		case e := <-t.lines:
			t.write(e)
			// Flush when idle, so the file can be followed live while a burst
			// is still written in large blocks.
			if len(t.lines) == 0 {
				t.flush()
			}
		case <-tick.C:
			reportedQueue = t.report(reportedQueue)
			t.retry()
		case <-t.quit:
			t.drain()
			return
		}
	}
}

func (t *Tracer) drain() {
	for {
		select {
		case e := <-t.lines:
			t.write(e)
		default:
			t.flush()
			if t.file != nil {
				if err := t.file.Close(); err != nil {
					t.log.Warn("closing serial trace", "err", err)
				}
			}
			if n := t.Dropped(); n != 0 {
				t.log.Warn("serial trace queue was full, lines dropped", "dropped", n)
			}
			if n := t.WriteFailures(); n != 0 {
				t.log.Warn("serial trace lines lost to write failures", "lost", n)
			}
			return
		}
	}
}

func (t *Tracer) report(reported uint64) uint64 {
	n := t.Dropped()
	if n != reported {
		t.log.Warn("serial trace queue full, dropping lines", "dropped", n)
	}
	return n
}

// retry reopens an unusable file; failures stay silent after the first one,
// which fail already logged.
func (t *Tracer) retry() {
	if t.w != nil {
		return
	}
	if err := t.create(); err != nil {
		return
	}
	t.log.Info("serial trace file usable again")
}

// format renders one line; hex for B-frames, escaped text otherwise.
func (e entry) format() string {
	var b strings.Builder
	b.WriteString(e.at.UTC().Format(timeLayout))
	b.WriteByte(' ')
	b.WriteByte(e.dir)
	b.WriteByte(' ')
	b.WriteString(e.origin)
	b.WriteByte(' ')
	switch {
	case e.isRaw:
		b.WriteString(rawType)
	default:
		fmt.Fprintf(&b, "%02X", e.typ)
	}
	b.WriteByte(' ')
	b.WriteString(strconv.Itoa(len(e.payload)))
	b.WriteByte(' ')
	switch {
	case !e.isRaw && e.typ >= frame.TypeFileStart && e.typ <= frame.TypeFileRetry:
		b.WriteString(hexPayload(e.payload))
	default:
		b.WriteString(strconv.Quote(string(e.payload)))
	}
	if e.isFailed {
		b.WriteByte(' ')
		b.WriteString(failedMark)
	}
	b.WriteByte('\n')
	return b.String()
}

// hexPayload encodes a B-frame payload; an empty one (B5) is marked so the
// payload column is never blank.
func hexPayload(b []byte) string {
	if len(b) == 0 {
		return emptyHex
	}
	return hex.EncodeToString(b)
}

func (t *Tracer) write(e entry) {
	if t.w == nil {
		t.writeDropped.Add(1)
		return
	}
	line := e.format()
	if t.size != 0 && t.size+int64(len(line)) > t.maxSize {
		t.rotate()
		if t.w == nil {
			t.writeDropped.Add(1)
			return
		}
	}
	n, err := t.w.WriteString(line)
	t.size += int64(n)
	if err != nil {
		t.writeDropped.Add(1)
		t.fail("writing serial trace", err)
	}
}

func (t *Tracer) flush() {
	if t.w == nil {
		return
	}
	if err := t.w.Flush(); err != nil {
		t.fail("flushing serial trace", err)
	}
}

// fail logs once and leaves the trace unusable: later lines are only counted
// as lost until retry reopens the file, so a dead disk cannot flood the log.
func (t *Tracer) fail(msg string, err error) {
	t.log.Error(msg, "err", err)
	if t.file != nil {
		t.file.Close()
	}
	t.file, t.w = nil, nil
}

// rotate moves the file to path.1, replacing the previous old file. If the
// rename fails the current file keeps growing rather than losing lines, since
// create appends to it; if the new file cannot be created the trace becomes
// unusable until retry succeeds.
func (t *Tracer) rotate() {
	t.flush()
	if t.w == nil {
		return
	}
	if err := t.file.Close(); err != nil {
		t.log.Warn("closing serial trace for rotation", "err", err)
	}
	if err := os.Rename(t.path, t.path+rotatedSuffix); err != nil {
		t.log.Warn("rotating serial trace", "err", err)
	}
	t.file, t.w = nil, nil
	if err := t.create(); err != nil {
		t.log.Error("reopening serial trace after rotation", "err", err)
	}
}
