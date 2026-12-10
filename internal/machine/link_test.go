package machine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
	"github.com/V2arK/carvera-gateway/internal/status"
	"github.com/V2arK/carvera-gateway/internal/trace"
)

const (
	// eventually bounds waits for events that must happen; generous so the
	// suite stays deterministic under -race on a loaded machine.
	eventually = 5 * time.Second
	// silence is how long a test watches for something that must not happen.
	silence = 300 * time.Millisecond
	// testPriorityResend shortens the priority re-send wait of the harness's
	// link; tests of the real 2.5 s wait set DefaultConfig's value.
	testPriorityResend = 500 * time.Millisecond
	testInputBlackout  = 10 * time.Millisecond
)

// testOrigin is the client behind realtime bytes and priority lines sent
// by tests that do not look at the origin log.
var testOrigin = Origin{Client: 1, Remote: "192.0.2.1:50000"}

// record is one frame (or raw run) the link handed to the Sink.
type record struct {
	client    uint64
	broadcast bool
	f         frame.Frame
	at        time.Time
}

type recSink struct {
	mu   sync.Mutex
	recs []record
}

func decodeWire(wire []byte) frame.Frame {
	items := frame.NewScanner(frame.MaxClientLen, false).Feed(wire)
	if len(items) == 1 && items[0].Frame != nil {
		return *items[0].Frame
	}
	return frame.Frame{Payload: append([]byte(nil), wire...)}
}

func (s *recSink) Deliver(clientID uint64, wire []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recs = append(s.recs, record{client: clientID, f: decodeWire(wire), at: time.Now()})
}

func (s *recSink) Broadcast(wire []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recs = append(s.recs, record{broadcast: true, f: decodeWire(wire), at: time.Now()})
}

func (s *recSink) count(match func(record) bool) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, r := range s.recs {
		if match(r) {
			n++
		}
	}
	return n
}

// all returns every record that matches, in order.
func (s *recSink) all(match func(record) bool) []record {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []record
	for _, r := range s.recs {
		if match(r) {
			out = append(out, r)
		}
	}
	return out
}

// texts returns the 90 payloads delivered to client, in order.
func (s *recSink) texts(client uint64) []string {
	var out []string
	for _, r := range s.all(deliveredText(client, "")) {
		out = append(out, string(r.f.Payload))
	}
	return out
}

func textIs(prefix string) func(record) bool {
	return func(r record) bool {
		return r.f.Type == frame.TypeText && strings.HasPrefix(string(r.f.Payload), prefix)
	}
}

func broadcastText(prefix string) func(record) bool {
	return func(r record) bool { return r.broadcast && textIs(prefix)(r) }
}

func deliveredText(client uint64, prefix string) func(record) bool {
	return func(r record) bool { return !r.broadcast && r.client == client && textIs(prefix)(r) }
}

// wireLog records every frame the link wrote, including ones the fake then
// drops, so tests can count the link's own re-sends.
type wireLog struct {
	mu     sync.Mutex
	frames []frame.Frame
	at     []time.Time
}

func (w *wireLog) add(p []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	for _, it := range frame.NewScanner(frame.MaxClientLen, false).Feed(p) {
		if it.Frame != nil {
			w.frames = append(w.frames, *it.Frame)
			w.at = append(w.at, now)
		}
	}
}

// since returns the frames written from index mark on, with their times.
func (w *wireLog) since(mark int) ([]frame.Frame, []time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]frame.Frame(nil), w.frames[mark:]...), append([]time.Time(nil), w.at[mark:]...)
}

func (w *wireLog) len() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.frames)
}

func (w *wireLog) count(match func(frame.Frame) bool) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, f := range w.frames {
		if match(f) {
			n++
		}
	}
	return n
}

// testPort wraps the fake's port: it logs writes, can fail chosen writes
// (the device vanishing mid-write), and can drop chosen inbound frames.
type testPort struct {
	io.ReadWriteCloser
	h       *harness
	sc      *frame.Scanner
	buf     []byte
	pending []byte
}

func (p *testPort) Write(b []byte) (int, error) {
	p.h.wire.add(b)
	if p.h.shouldFail(decodeWire(b)) {
		return 0, errors.New("device vanished")
	}
	return p.ReadWriteCloser.Write(b)
}

func (p *testPort) Read(b []byte) (int, error) {
	for len(p.pending) == 0 {
		n, err := p.ReadWriteCloser.Read(p.buf)
		for _, it := range p.sc.Feed(p.buf[:n]) {
			if it.Frame == nil {
				p.pending = append(p.pending, it.Raw...)
			} else if !p.h.shouldDrop(*it.Frame) {
				p.h.noteInbound(*it.Frame)
				p.pending = append(p.pending, it.Wire...)
			}
		}
		if err != nil && len(p.pending) == 0 {
			return 0, err
		}
	}
	n := copy(b, p.pending)
	p.pending = p.pending[n:]
	return n, nil
}

type harness struct {
	t     *testing.T
	m     *fakemachine.Machine
	link  *Link
	cache *status.Cache
	sink  *recSink
	wire  *wireLog

	// stop ends Run and waits for it, as the gateway's shutdown does.
	stop func()

	mu      sync.Mutex
	plugged bool
	failOn  func(frame.Frame) bool
	dropIn  func(frame.Frame) bool
	dropped int
	// statusAt is when each status reply reached the link, in order.
	statusAt []time.Time
	// origins holds the link's origin log records, in order.
	origins []originRecord
	// oobWaits is how long each out-of-band frame the link wrote past an
	// unanswered `?` had been queued, as the link logged it.
	oobWaits []time.Duration
	// warnings holds the message of every Warn or Error record, in order.
	warnings []string
	// messages holds the message of every Info or higher record, in order;
	// messageAttrs its attributes as key=value text.
	messages     []string
	messageAttrs []string
}

// originRecord is one origin log record: the frame kind and either the
// client and remote address or the gateway origin.
type originRecord struct {
	kind, origin, remote, byteText string
	client                         uint64
}

// waitLog keeps the link's out-of-band wait, origin and warning records and
// drops other logs.
type waitLog struct{ h *harness }

func (w *waitLog) Enabled(context.Context, slog.Level) bool { return true }

func (w *waitLog) Handle(_ context.Context, r slog.Record) error {
	if r.Level >= slog.LevelInfo {
		var attrs []string
		r.Attrs(func(a slog.Attr) bool {
			attrs = append(attrs, a.String())
			return true
		})
		w.h.mu.Lock()
		w.h.messages = append(w.h.messages, r.Message)
		w.h.messageAttrs = append(w.h.messageAttrs, strings.Join(attrs, " "))
		w.h.mu.Unlock()
	}
	if r.Level >= slog.LevelWarn {
		w.h.mu.Lock()
		w.h.warnings = append(w.h.warnings, r.Message)
		w.h.mu.Unlock()
	}
	if r.Message == originLogMessage {
		var rec originRecord
		r.Attrs(func(a slog.Attr) bool {
			switch a.Key {
			case "kind":
				rec.kind = a.Value.String()
			case "byte":
				rec.byteText = a.Value.String()
			case "origin":
				rec.origin = a.Value.String()
			case "remote":
				rec.remote = a.Value.String()
			case "client":
				rec.client = a.Value.Uint64()
			}
			return true
		})
		w.h.mu.Lock()
		w.h.origins = append(w.h.origins, rec)
		w.h.mu.Unlock()
		return nil
	}
	r.Attrs(func(a slog.Attr) bool {
		if a.Key != "waited" {
			return true
		}
		w.h.mu.Lock()
		w.h.oobWaits = append(w.h.oobWaits, a.Value.Duration())
		w.h.mu.Unlock()
		return false
	})
	return nil
}

func (w *waitLog) WithAttrs([]slog.Attr) slog.Handler { return w }

func (w *waitLog) WithGroup(string) slog.Handler { return w }

// Open is OpenIdle without the job check, so tests of the grant rules need
// not first show an idle machine with no job.
func (l *Link) Open(ctx context.Context, clientID uint64) (*Session, error) {
	return l.openReq(ctx, &openReq{client: clientID, reply: make(chan openResult, 1)})
}

func newHarness(t *testing.T, opts fakemachine.Options, tune ...func(*Config)) *harness {
	t.Helper()
	h := &harness{
		t:       t,
		m:       fakemachine.New(opts),
		cache:   &status.Cache{},
		sink:    &recSink{},
		wire:    &wireLog{},
		plugged: true,
	}
	cfg := DefaultConfig()
	cfg.Reopen = 100 * time.Millisecond
	cfg.PriorityResend = testPriorityResend
	// Short, so tests not about the input-blackout hold do not wait it out
	// after each port open; those about it set their own.
	cfg.InputBlackout = testInputBlackout
	for _, f := range tune {
		f(&cfg)
	}
	h.link = New(h.open, cfg, h.cache, nil, slog.New(&waitLog{h: h}))
	h.link.SetSink(h.sink)
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- h.link.Run(ctx) }()
	h.stop = sync.OnceFunc(func() {
		cancel()
		<-runDone
	})
	t.Cleanup(func() {
		h.stop()
		h.m.Close()
	})
	h.waitFor(eventually, "link up", h.link.Up)
	return h
}

// open models a serial device node that disappears while unplugged.
func (h *harness) open() (io.ReadWriteCloser, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.plugged {
		return nil, errors.New("no such device")
	}
	return &testPort{
		ReadWriteCloser: h.m.Port(),
		h:               h,
		sc:              frame.NewScanner(frame.MaxClientLen, false),
		buf:             make([]byte, 4096),
	}, nil
}

// shouldFail reports whether a write must fail; the device then counts as
// unplugged until replug.
func (h *harness) shouldFail(f frame.Frame) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.failOn == nil || !h.failOn(f) {
		return false
	}
	h.plugged = false
	return true
}

func (h *harness) failWrites(match func(frame.Frame) bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.failOn = match
}

func (h *harness) shouldDrop(f frame.Frame) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.dropIn == nil || !h.dropIn(f) {
		return false
	}
	h.dropped++
	return true
}

func (h *harness) dropInbound(match func(frame.Frame) bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.dropIn = match
	h.dropped = 0
}

func (h *harness) noteInbound(f frame.Frame) {
	if f.Type != frame.TypeStatus {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.statusAt = append(h.statusAt, time.Now())
}

func (h *harness) outOfBandWaits() []time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.oobWaits)
}

func (h *harness) statusTimes() []time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.statusAt)
}

func (h *harness) warningCount(message string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, m := range h.warnings {
		if m == message {
			n++
		}
	}
	return n
}

// logCount counts the Info or higher records with message.
func (h *harness) logCount(message string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, m := range h.messages {
		if m == message {
			n++
		}
	}
	return n
}

// logAttrs returns the attributes of each Info or higher record with
// message, as key=value text.
func (h *harness) logAttrs(message string) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var attrs []string
	for i, m := range h.messages {
		if m == message {
			attrs = append(attrs, h.messageAttrs[i])
		}
	}
	return attrs
}

func (h *harness) droppedInbound() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.dropped
}

func (h *harness) unplug() {
	h.mu.Lock()
	h.plugged = false
	h.mu.Unlock()
	h.m.Unplug()
}

func (h *harness) replug() {
	h.m.Replug()
	h.mu.Lock()
	h.plugged = true
	h.mu.Unlock()
}

func (h *harness) waitFor(within time.Duration, what string, cond func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			h.t.Fatalf("timed out after %v waiting for %s", within, what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func (h *harness) waitClosed(ch <-chan struct{}, within time.Duration, what string) {
	h.t.Helper()
	select {
	case <-ch:
	case <-time.After(within):
		h.t.Fatalf("%s did not end within %v", what, within)
	}
}

func (h *harness) received(match func(frame.Frame) bool) int {
	n := 0
	for _, f := range h.m.Received() {
		if match(f) {
			n++
		}
	}
	return n
}

func isA2(text string) func(frame.Frame) bool {
	return func(f frame.Frame) bool { return f.Type == frame.TypeCtrlMulti && string(f.Payload) == text }
}

func isA1(b byte) func(frame.Frame) bool {
	return func(f frame.Frame) bool {
		return f.Type == frame.TypeCtrlSingle && len(f.Payload) == 1 && f.Payload[0] == b
	}
}

func isCancel(f frame.Frame) bool { return f.Type == frame.TypeFileCancel }

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func okReply(delay time.Duration) fakemachine.Reply {
	return fakemachine.Reply{Delay: delay, Frames: []frame.Frame{frame.Text("ok\r\n")}}
}

func TestLinkPollsStatusIntoCache(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.waitFor(time.Second, "cached Idle status", func() bool { return h.cache.State() == "Idle" })
	time.Sleep(silence)
	if n := h.sink.count(func(r record) bool { return r.f.Type == frame.TypeStatus }); n != 0 {
		t.Fatalf("sink got %d status frames, want 0", n)
	}
}

func TestLinkPollsDuringLongTransaction(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": okReply(2 * time.Second)}})
	done := h.link.Submit(1, "$H")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	started := time.Now()
	time.Sleep(time.Second)
	// A status younger than the time since $H started arrived during $H.
	if _, ok := h.cache.Get(time.Now(), time.Since(started)-100*time.Millisecond); !ok {
		t.Fatal("no status arrived while $H ran")
	}
	if isClosed(done) {
		t.Fatal("$H ended before its ok")
	}
	h.waitClosed(done, eventually, "$H")
}

func TestLinkRoutesReplyToRequester(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.waitClosed(h.link.Submit(7, "version"), eventually, "version")
	if n := h.sink.count(deliveredText(7, "version = 1.0.8\n")); n != 1 {
		t.Fatalf("client 7 got %d version replies, want 1", n)
	}
	if n := h.sink.count(func(r record) bool { return r.broadcast || r.client != 7 }); n != 0 {
		t.Fatalf("%d frames went to someone other than client 7", n)
	}
}

func TestLinkBroadcastsAlarmInsideTransaction(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{
		"G0 X1": {Frames: []frame.Frame{frame.Text("ALARM: Hard limit +X\n"), frame.Text("ok\r\n")}},
	}})
	h.waitClosed(h.link.Submit(3, "G0 X1"), eventually, "G0 X1")
	if n := h.sink.count(broadcastText("ALARM: Hard limit")); n != 1 {
		t.Fatalf("ALARM broadcast %d times, want 1", n)
	}
	if n := h.sink.count(deliveredText(3, "ALARM")); n != 0 {
		t.Fatal("ALARM was also delivered to the requester")
	}
	if n := h.sink.count(deliveredText(3, "ok")); n != 1 {
		t.Fatalf("requester got %d ok, want 1", n)
	}
	if n := h.sink.count(broadcastText("ok")); n != 0 {
		t.Fatal("ok was broadcast")
	}
}

func TestLinkMarkerEndsJog(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	// Start timing once the firmware kind is known, so only the jog itself
	// counts: a marker-class line waits for the kind.
	h.waitFor(eventually, "firmware kind", func() bool { return h.firmware() == proto.FirmwareStock })
	h.waitClosed(h.link.Submit(2, "$J X1 F100"), 100*time.Millisecond, "jog")
	marked := regexp.MustCompile(`^\$J X1 F100\necho gw\d+$`)
	n := h.received(func(f frame.Frame) bool { return f.Type == frame.TypeCtrlMulti })
	if n != 1 || h.received(func(f frame.Frame) bool { return marked.Match(f.Payload) }) != 1 {
		t.Fatalf("fake got %d A2 frames, want one matching %q: %q", n, marked, h.m.Received())
	}
	time.Sleep(silence)
	if n := h.sink.count(textIs("echo: gw")); n != 0 {
		t.Fatalf("marker reply reached the sink %d times", n)
	}
}

func TestLinkMarkerKeepsLateReplyWithRequester(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{
		"config-set sd a b": {Delay: 300 * time.Millisecond, Frames: []frame.Frame{frame.Text("sd: a has been set to b\r\n")}},
	}})
	first := h.link.Submit(1, "config-set sd a b")
	second := h.link.Submit(2, "config-set sd c d")
	h.waitClosed(first, eventually, "first config-set")
	h.waitClosed(second, eventually, "second config-set")
	if n := h.sink.count(deliveredText(1, "sd: a has been set")); n != 1 {
		t.Fatalf("requester got the late reply %d times, want 1", n)
	}
	if n := h.sink.count(deliveredText(2, "sd: a")); n != 0 {
		t.Fatal("late reply went to the next submitter")
	}
	if n := h.sink.count(deliveredText(2, "sd: c has been set")); n != 1 {
		t.Fatalf("second submitter got its reply %d times, want 1", n)
	}
}

func TestLinkStrayOKDropped(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.m.Emit(frame.Text("ok\r\n"))
	h.m.Emit(frame.Text("ALARM: test\n"))
	h.waitFor(eventually, "ALARM broadcast", func() bool { return h.sink.count(broadcastText("ALARM: test")) == 1 })
	if n := h.sink.count(textIs("ok")); n != 0 {
		t.Fatalf("stray ok reached the sink %d times", n)
	}
}

func TestLinkStaleMarkerSwallowed(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.m.Emit(frame.Text("echo: gw999\r\n"))
	h.m.Emit(frame.Text("ALARM: test\n"))
	h.waitFor(eventually, "ALARM broadcast", func() bool { return h.sink.count(broadcastText("ALARM: test")) == 1 })
	if n := h.sink.count(textIs("echo: gw")); n != 0 {
		t.Fatalf("stale marker reached the sink %d times", n)
	}
}

func TestLinkErrorEndsAfterQuiet(t *testing.T) {
	// A fast poll proves 81 frames do not hold the quiet timer open.
	const quiet = 500 * time.Millisecond
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{
		"G1 X1": {Frames: []frame.Frame{frame.Text("error:Soft limit\n")}},
		"G1 X2": {Frames: []frame.Frame{frame.Text("error:Soft limit\n"), frame.Text("Entering Alarm/Halt state\n")}},
	}}, func(c *Config) { c.Poll = 20 * time.Millisecond; c.Quiet = quiet })

	start := time.Now()
	h.waitClosed(h.link.Submit(1, "G1 X1"), eventually, "error without halt text")
	if took := time.Since(start); took < quiet {
		t.Fatalf("error transaction ended after %v, before the %v quiet", took, quiet)
	}
	if n := h.sink.count(deliveredText(1, "error:Soft limit")); n != 1 {
		t.Fatalf("requester got %d error lines, want 1", n)
	}

	start = time.Now()
	h.waitClosed(h.link.Submit(1, "G1 X2"), eventually, "error with halt text")
	if took := time.Since(start); took >= quiet {
		t.Fatalf("halt text did not end the transaction at once (%v)", took)
	}
}

func TestLinkRealtimeBypassesQueue(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": okReply(2 * time.Second)}})
	homing := h.link.Submit(1, "$H")
	queued := h.link.Submit(1, "version")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	h.link.Realtime(testOrigin, '!')
	h.waitFor(eventually, "feed hold at the fake", func() bool { return h.received(isA1('!')) == 1 })
	if isClosed(homing) || h.received(isA2("version")) != 0 {
		t.Fatal("feed hold waited for the queue")
	}
	h.waitClosed(queued, eventually, "queued version")
}

func TestLinkPriorityBypassesQueue(t *testing.T) {
	// The fake holds the abort reply behind $H's, so re-sends may add
	// replies; every one of them must be broadcast.
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": okReply(2 * time.Second)}})
	// While the kind is unknown a priority line waits for a blocking line.
	h.waitKind(proto.FirmwareStock)
	homing := h.link.Submit(1, "$H")
	h.link.Submit(1, "version")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	h.link.Priority(Origin{Client: 1}, "abort")
	h.waitFor(eventually, "abort at the fake", func() bool { return h.received(isA2("abort")) >= 1 })
	if isClosed(homing) || h.received(isA2("version")) != 0 {
		t.Fatal("abort waited for the queue")
	}
	h.waitFor(eventually, "abort reply broadcast", func() bool {
		return h.sink.count(broadcastText("Not currently playing")) >= 1
	})
	if n := h.sink.count(func(r record) bool { return !r.broadcast && textIs("Not currently playing")(r) }); n != 0 {
		t.Fatal("abort reply was delivered to one client")
	}
}

func TestLinkPriorityResend(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	isAbort := isA2("abort")
	h.m.DropNext(isAbort, 1)
	h.link.Priority(Origin{Client: 1}, "abort")
	h.waitFor(eventually, "confirmation", func() bool { return h.sink.count(broadcastText("Not currently playing")) == 1 })
	time.Sleep(700 * time.Millisecond)
	if n := h.wire.count(isAbort); n != 2 {
		t.Fatalf("link wrote abort %d times, want 2", n)
	}
	if n := h.received(isAbort); n != 1 {
		t.Fatalf("fake accepted abort %d times, want 1", n)
	}
	if n := h.sink.count(broadcastText("Not currently playing")); n != 1 {
		t.Fatalf("confirmation broadcast %d times, want 1", n)
	}
}

func TestPlayDropsPriorityResends(t *testing.T) {
	for name, line := range map[string]string{
		"play line": "play /sd/gcodes/a.nc",
		// The firmware runs every line of an A2, not just the first.
		"play after another line": "time 1763400000\nplay /sd/gcodes/a.nc",
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{})
			isSuspend := isA2("suspend")
			h.m.DropNext(isSuspend, 10)
			h.link.Priority(Origin{Client: 1}, "suspend")
			h.waitFor(eventually, "first suspend", func() bool { return h.wire.count(isSuspend) == 1 })
			h.waitClosed(h.link.Submit(1, line), eventually, "play")
			time.Sleep(1200 * time.Millisecond)
			if n := h.wire.count(isSuspend); n != 1 {
				t.Fatalf("link wrote suspend %d times after play, want 1", n)
			}
		})
	}
}

func TestLinkHaltConfirmResends(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	isHalt := isA1(0x18)
	h.m.DropNext(isHalt, 1)
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(eventually, "fake in Alarm", func() bool { return h.m.State() == "Alarm" })
	time.Sleep(500 * time.Millisecond)
	if n := h.wire.count(isHalt); n != 2 {
		t.Fatalf("link wrote 0x18 %d times, want 2", n)
	}
	if n := h.received(isHalt); n != 1 {
		t.Fatalf("fake accepted 0x18 %d times, want 1", n)
	}
}

func TestLinkHaltConfirmedByTextInToolState(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.m.SetState("Tool")
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(eventually, "halt text", func() bool { return h.sink.count(broadcastText("ALARM: Abort during cycle")) == 1 })
	time.Sleep(500 * time.Millisecond)
	if n := h.wire.count(isA1(0x18)); n != 1 {
		t.Fatalf("link wrote 0x18 %d times, want 1", n)
	}
	if s := h.m.State(); s != "Tool" {
		t.Fatalf("fake state %q, want Tool", s)
	}
}

func TestHaltLoopBlocksOpenUntilUnlock(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	isHalt := isA1(0x18)
	h.m.DropNext(isHalt, 1000)
	h.link.Realtime(testOrigin, 0x18)
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(eventually, "repeated halt re-sends", func() bool { return h.wire.count(isHalt) >= 3 })
	wantOpenBusy(t, h.link, 1, "halt pending")
	h.waitClosed(h.link.Submit(1, "$X"), eventually, "$X")
	n := h.wire.count(isHalt)
	time.Sleep(500 * time.Millisecond)
	if m := h.wire.count(isHalt); m != n {
		t.Fatalf("halt loop kept writing after $X: %d -> %d", n, m)
	}
	s, err := h.link.Open(context.Background(), 1)
	if err != nil {
		t.Fatalf("Open after $X: %v", err)
	}
	s.Close(false)
}

func TestLinkSerializes(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	const goroutines, each = 4, 5
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var dones []<-chan struct{}
			for i := range each {
				dones = append(dones, h.link.Submit(uint64(g+1), fmt.Sprintf("config-set sd k%d_%d v", g, i)))
			}
			for _, d := range dones {
				<-d
			}
		}()
	}
	wg.Wait()
	for g := range goroutines {
		for i := range each {
			want := fmt.Sprintf("sd: k%d_%d has been set", g, i)
			if n := h.sink.count(deliveredText(uint64(g+1), want)); n != 1 {
				t.Fatalf("client %d got %q %d times, want 1", g+1, want, n)
			}
			if n := h.sink.count(textIs(want)); n != 1 {
				t.Fatalf("%q reached the sink %d times, want 1", want, n)
			}
		}
	}
}

func TestLinkUnplugMidTransaction(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": okReply(time.Second)}})
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	done := h.link.Submit(1, "$H")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	unplugged := time.Now()
	h.unplug()
	h.waitClosed(done, eventually, "$H after unplug")
	h.waitFor(eventually, "link down", func() bool { return !h.link.Up() })

	time.Sleep(time.Until(unplugged.Add(1600 * time.Millisecond)))
	if _, ok := h.cache.Get(time.Now(), 1500*time.Millisecond); ok {
		t.Fatal("status still served 1.6 s after unplug")
	}
	if n := h.sink.count(broadcastText("ALARM: gateway lost machine link\n")); n != 1 {
		t.Fatalf("link-loss ALARM broadcast %d times, want 1", n)
	}

	h.replug()
	h.waitFor(3*time.Second, "link up after replug", h.link.Up)
	h.waitClosed(h.link.Submit(1, "version"), eventually, "version after replug")
	if n := h.sink.count(deliveredText(1, "version = ")); n != 1 {
		t.Fatalf("version after replug delivered %d times, want 1", n)
	}
}

func TestLinkForgetDropsQueuedWork(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": okReply(time.Second)}})
	homing := h.link.Submit(1, "$H")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	version := h.link.Submit(2, "version")
	model := h.link.Submit(2, "model")
	h.link.Forget(2)
	// Forget returns after the queue is purged, so the channels are closed now.
	if !isClosed(version) || !isClosed(model) {
		t.Fatal("Forget returned with the client's lines still queued")
	}
	if isClosed(homing) {
		t.Fatal("Forget ended another client's transaction")
	}
	h.waitClosed(homing, eventually, "$H")
	time.Sleep(silence)
	if n := h.received(isA2("version")) + h.received(isA2("model")); n != 0 {
		t.Fatalf("fake received %d forgotten lines", n)
	}

	// The in-flight transaction of a forgotten client runs out, silently.
	inflight := h.link.Submit(3, "$H")
	h.waitFor(eventually, "second $H at the fake", func() bool { return h.received(isA2("$H")) == 2 })
	h.link.Forget(3)
	h.waitClosed(inflight, eventually, "forgotten $H")
	if n := h.sink.count(func(r record) bool { return r.client == 3 }); n != 0 {
		t.Fatalf("forgotten client got %d frames", n)
	}
}

func TestSessionExclusive(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	ctx := context.Background()
	s, err := h.link.Open(ctx, 1)
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	if !h.link.SessionActive() {
		t.Fatal("SessionActive false with a session open")
	}
	start := time.Now()
	wantOpenBusy(t, h.link, 2, "transfer running")
	if took := time.Since(start); took > time.Second {
		t.Fatalf("second Open took %v to refuse", took)
	}
	s.Close(false)
	s2, err := h.link.Open(ctx, 2)
	if err != nil {
		t.Fatalf("Open after Close: %v", err)
	}
	s2.Close(false)
}

func TestOpenBusyDuringLongCommand(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": okReply(time.Second)}})
	h.link.Submit(1, "$H")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	start := time.Now()
	wantOpenBusy(t, h.link, 2, "blocking-line hold")
	if took := time.Since(start); took > time.Second {
		t.Fatalf("Open took %v to refuse", took)
	}
}

func TestSessionRelaysFrames(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	s, err := h.link.Open(context.Background(), 1)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close(false)
	polls := h.wire.count(isA1('?'))
	cancels := h.wire.count(isCancel)

	h.m.Emit(frame.Frame{Type: frame.TypeFileRetry})
	h.m.Emit(frame.Text("ALARM: test\n"))
	h.m.Emit(frame.Text("Info: something\r\n"))
	for _, want := range []frame.Frame{{Type: frame.TypeFileRetry}, frame.Text("Info: something\r\n")} {
		f, err := s.Recv(eventually)
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		if f.Type != want.Type || !bytes.Equal(f.Payload, want.Payload) {
			t.Fatalf("Recv got %x %q, want %x %q", f.Type, f.Payload, want.Type, want.Payload)
		}
	}
	if n := h.sink.count(broadcastText("ALARM: test")); n != 1 {
		t.Fatalf("ALARM during session broadcast %d times, want 1", n)
	}
	if _, err := s.Recv(50 * time.Millisecond); !errors.Is(err, ErrTimeout) {
		t.Fatalf("empty Recv: %v, want ErrTimeout", err)
	}

	if err := s.Send(frame.Frame{Type: frame.TypeFileCancel}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	h.waitFor(eventually, "B5 written", func() bool { return h.wire.count(isCancel) == cancels+1 })
	time.Sleep(silence)
	if n := h.wire.count(isA1('?')); n != polls {
		t.Fatalf("link polled %d times during the session", n-polls)
	}
}

func TestRealtimeCancelsBlockedSession(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	s, err := h.link.Open(context.Background(), 1)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	release := make(chan struct{})
	recvErr := make(chan error, 1)
	go func() {
		<-release
		_, err := s.Recv(eventually)
		recvErr <- err
	}()

	mark := len(h.m.Received())
	cancels := h.wire.count(isCancel)
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(300*time.Millisecond, "B5 then 0x18 at the fake", func() bool {
		after := h.m.Received()[mark:]
		return len(after) >= 2 && isCancel(after[0]) && isA1(0x18)(after[1])
	})
	h.waitClosed(s.Done(), eventually, "session Done")
	close(release)
	if err := <-recvErr; !errors.Is(err, ErrCancelled) {
		t.Fatalf("Recv after cancel: %v, want ErrCancelled", err)
	}
	if err := s.Send(frame.Frame{Type: frame.TypeFileData}); !errors.Is(err, ErrCancelled) {
		t.Fatalf("Send after cancel: %v, want ErrCancelled", err)
	}
	s.Close(true)
	time.Sleep(silence)
	if n := h.wire.count(isCancel) - cancels; n != 1 {
		t.Fatalf("link wrote B5 %d times, want 1 (Close after cancel is release-only)", n)
	}
}

func TestFollowUpRoutesInfo(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	s, err := h.link.Open(context.Background(), 4)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	s.Close(false)
	h.link.FollowUp(4, time.Second)
	h.m.Emit(frame.Text("Info: upload success: /sd/a.nc.\r\n"))
	h.waitFor(eventually, "follow-up delivery", func() bool {
		return h.sink.count(deliveredText(4, "Info: upload success")) == 1
	})
	if n := h.sink.count(textIs("Info: upload success")); n != 1 {
		t.Fatalf("follow-up text reached the sink %d times, want 1", n)
	}

	time.Sleep(1200 * time.Millisecond)
	h.m.Emit(frame.Text("Info: later\r\n"))
	h.waitFor(eventually, "broadcast after quiet", func() bool { return h.sink.count(broadcastText("Info: later")) == 1 })
}

func TestLinkRefusesWorkAfterRun(t *testing.T) {
	m := fakemachine.New(fakemachine.Options{})
	defer m.Close()
	l := New(func() (io.ReadWriteCloser, error) { return m.Port(), nil }, DefaultConfig(), &status.Cache{}, &recSink{}, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- l.Run(ctx) }()
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Run: %v", err)
	}
	select {
	case <-l.Submit(1, "version"):
	case <-time.After(time.Second):
		t.Fatal("Submit after Run never ended")
	}
	if _, err := l.Open(context.Background(), 1); !errors.Is(err, ErrBusy) {
		t.Fatalf("Open after Run: %v, want ErrBusy", err)
	}
}

func TestLinkSurvivesFailedB5Write(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	// Forget goes first: the halt that Realtime starts keeps Open busy.
	cancels := []struct {
		name   string
		cancel func()
	}{
		{"Forget", func() { h.link.Forget(1) }},
		{"Realtime", func() { h.link.Realtime(testOrigin, 0x18) }},
	}
	for _, c := range cancels {
		h.failWrites(isCancel)
		s, err := h.link.Open(context.Background(), 1)
		if err != nil {
			t.Fatalf("%s: Open: %v", c.name, err)
		}
		c.cancel()
		h.waitClosed(s.Done(), eventually, c.name+": session after failed B5")
		h.waitFor(eventually, c.name+": link down", func() bool { return !h.link.Up() })
		h.failWrites(nil)
		h.replug()
		h.waitFor(eventually, c.name+": link up", h.link.Up)
	}
	h.waitClosed(h.link.Submit(1, "version"), eventually, "version after failed B5 writes")
	if n := h.sink.count(deliveredText(1, "version = ")); n != 1 {
		t.Fatalf("version delivered %d times, want 1", n)
	}
}

func TestHaltLoopSurvivesLinkLoss(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	isHalt := isA1(0x18)
	h.m.DropNext(isHalt, 1000)
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(eventually, "first 0x18", func() bool { return h.wire.count(isHalt) >= 1 })
	h.unplug()
	h.waitFor(eventually, "link down", func() bool { return !h.link.Up() })
	before := h.wire.count(isHalt)
	h.replug()
	h.waitFor(eventually, "link up", h.link.Up)
	h.waitFor(eventually, "0x18 re-sent after reopen", func() bool { return h.wire.count(isHalt) > before })
	wantOpenBusy(t, h.link, 1, "halt pending")
	h.waitClosed(h.link.Submit(1, "$X"), eventually, "$X")
}

func TestHaltNeedsAlarmFromLaterPoll(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	isHalt := isA1(0x18)
	// Without the 0x18 the fake prints no halt text, so only status can confirm.
	h.m.DropNext(isHalt, 1000)
	isStatus := func(f frame.Frame) bool { return f.Type == frame.TypeStatus }
	// Lose replies to three `?` written before the 0x18 so they stay
	// outstanding, then answer one of them late with Alarm.
	h.dropInbound(isStatus)
	h.waitFor(eventually, "three unanswered polls", func() bool { return h.droppedInbound() >= 3 })
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(eventually, "0x18 written", func() bool { return h.wire.count(isHalt) >= 1 })
	h.dropInbound(nil)
	h.m.Emit(frame.Frame{Type: frame.TypeStatus, Payload: []byte("<Alarm|MPos:0,0,0>\n")})
	h.waitFor(eventually, "late Alarm reply", func() bool { return h.cache.State() == "Alarm" })

	n := h.wire.count(isHalt)
	h.waitFor(eventually, "halt loop still running", func() bool { return h.wire.count(isHalt) >= n+2 })
	wantOpenBusy(t, h.link, 1, "halt pending")

	h.m.SetState("Alarm")
	h.waitFor(eventually, "halt confirmed by a later poll", func() bool {
		s, err := h.link.Open(context.Background(), 1)
		if err != nil {
			return false
		}
		s.Close(false)
		return true
	})
}

func TestSubmitWhileDownGetsError(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.unplug()
	h.waitFor(eventually, "link down", func() bool { return !h.link.Up() })
	h.waitClosed(h.link.Submit(5, "version"), eventually, "version while down")
	if n := h.sink.count(deliveredText(5, "error: gateway lost machine link\n")); n != 1 {
		t.Fatalf("requester got %d link-lost errors, want 1", n)
	}
}

func TestHaltConfirmEndsInFlightTransaction(t *testing.T) {
	// $H that never reports models motion cut short by the halt.
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": {}}})
	homing := h.link.Submit(1, "$H")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	h.link.Realtime(testOrigin, 0x18)
	h.waitClosed(homing, eventually, "$H after confirmed halt")
	h.waitClosed(h.link.Submit(1, "version"), eventually, "version after halt")
	if n := h.sink.count(deliveredText(1, "version = ")); n != 1 {
		t.Fatalf("version after halt delivered %d times, want 1", n)
	}
}

func TestHaltWhileDownSentOnReopen(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.unplug()
	h.waitFor(eventually, "link down", func() bool { return !h.link.Up() })
	h.link.Realtime(testOrigin, 0x18)
	h.replug()
	h.waitFor(eventually, "0x18 at the fake after reopen", func() bool { return h.received(isA1(0x18)) >= 1 })
	h.waitFor(eventually, "fake in Alarm", func() bool { return h.m.State() == "Alarm" })
	h.waitFor(eventually, "halt confirmed", func() bool {
		s, err := h.link.Open(context.Background(), 1)
		if err != nil {
			return false
		}
		s.Close(false)
		return true
	})
}

func TestHaltAfterFailedB5SentOnReopen(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.failWrites(isCancel)
	s, err := h.link.Open(context.Background(), 1)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	h.link.Realtime(testOrigin, 0x18)
	h.waitClosed(s.Done(), eventually, "session after failed B5")
	h.waitFor(eventually, "link down", func() bool { return !h.link.Up() })
	h.failWrites(nil)
	h.replug()
	h.waitFor(eventually, "0x18 at the fake after reopen", func() bool { return h.received(isA1(0x18)) >= 1 })
	h.waitFor(eventually, "fake in Alarm", func() bool { return h.m.State() == "Alarm" })
}

func TestUnlockEndsHaltedTransaction(t *testing.T) {
	// $H never replies, and every 0x18 is lost, so the halt loop keeps running.
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": {}}})
	isHalt := isA1(0x18)
	h.m.DropNext(isHalt, 1000)
	homing := h.link.Submit(1, "$H")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(eventually, "0x18 written", func() bool { return h.wire.count(isHalt) >= 1 })
	unlock := h.link.Submit(1, "$X")
	isUnlock := func(f frame.Frame) bool {
		return f.Type == frame.TypeCtrlMulti && strings.HasPrefix(string(f.Payload), "$X\n")
	}
	h.waitFor(time.Second, "$X at the fake", func() bool { return h.received(isUnlock) == 1 })
	h.waitClosed(homing, eventually, "halted $H")
	h.waitClosed(unlock, eventually, "$X")
}

// busyPrefix starts every busy refusal, the machine's own and the gateway's.
const busyPrefix = "error: Machine is busy."

// busyReply is the gateway's busy refusal with its reason.
func busyReply(reason string) string { return busyPrefix + " (" + reason + ")\r\n" }

// wantOpenBusy checks that a transfer Open by client is refused busy with reason.
func wantOpenBusy(t *testing.T, l *Link, client uint64, reason string) {
	t.Helper()
	_, err := l.Open(context.Background(), client)
	var b *BusyError
	if !errors.Is(err, ErrBusy) || !errors.As(err, &b) || b.Reason != reason {
		t.Fatalf("Open = %v, want ErrBusy with reason %q", err, reason)
	}
}

// slowConfigSet holds the queue for slowConfigDelay, so tests can queue
// lines behind it.
const (
	slowConfigSet   = "config-set sd slow v"
	slowConfigDelay = time.Second
)

func slowScript() map[string]fakemachine.Reply {
	return map[string]fakemachine.Reply{
		slowConfigSet: {Delay: slowConfigDelay, Frames: []frame.Frame{frame.Text("sd: slow has been set to v\r\n")}},
	}
}

func hasA2Prefix(prefix string) func(frame.Frame) bool {
	return func(f frame.Frame) bool {
		return f.Type == frame.TypeCtrlMulti && strings.HasPrefix(string(f.Payload), prefix)
	}
}

func TestLinesDuringTransferAreRefused(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	s, err := h.link.Open(context.Background(), 9)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	const versions = 300
	var dones []<-chan struct{}
	for range versions {
		dones = append(dones, h.link.Submit(1, "version"))
	}
	dones = append(dones, h.link.Submit(2, "$J G91 X10"))
	for i, d := range dones {
		h.waitClosed(d, eventually, fmt.Sprintf("line %d during the transfer", i))
	}
	if n := h.sink.count(deliveredText(1, busyReply("transfer running"))); n != versions {
		t.Fatalf("client 1 got %d busy errors, want %d", n, versions)
	}
	if n := h.sink.count(deliveredText(2, busyReply("transfer running"))); n != 1 {
		t.Fatalf("client 2 got %d busy errors, want 1", n)
	}
	s.Close(false)
	h.waitClosed(h.link.Submit(3, "model"), eventually, "model after the transfer")
	time.Sleep(silence)
	if n := h.received(isA2("version")) + h.received(hasA2Prefix("$J")); n != 0 {
		t.Fatalf("fake received %d lines sent during the transfer", n)
	}
}

func TestQueuePerClientCap(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: slowScript()})
	slow := h.link.Submit(1, slowConfigSet)
	h.waitFor(eventually, "slow line at the fake", func() bool { return h.received(hasA2Prefix(slowConfigSet)) == 1 })
	var dones []<-chan struct{}
	for i := range maxQueuedPerClient + 1 {
		dones = append(dones, h.link.Submit(1, fmt.Sprintf("config-set sd k%d v", i)))
	}
	other := h.link.Submit(2, "config-set sd other v")
	// The line over the cap refuses every line the client still has
	// queued, so a burst never runs half-way.
	for _, d := range dones {
		h.waitClosed(d, eventually, "client 1 line")
	}
	if isClosed(slow) {
		t.Fatal("slow line ended before the cap was checked")
	}
	if n := h.sink.count(deliveredText(1, busyReply("queue wait"))); n != maxQueuedPerClient+1 {
		t.Fatalf("client 1 got %d busy errors, want %d", n, maxQueuedPerClient+1)
	}
	h.waitClosed(other, eventually, "other client's line")
	time.Sleep(silence)
	if n := h.received(hasA2Prefix("config-set sd k")); n != 0 {
		t.Fatalf("%d lines of the refused burst ran, want 0", n)
	}
	if n := h.sink.count(deliveredText(2, "sd: other has been set")); n != 1 {
		t.Fatalf("other client's line ran %d times, want 1", n)
	}
	if n := h.sink.count(deliveredText(2, busyPrefix)); n != 0 {
		t.Fatalf("other client got %d busy errors", n)
	}
}

func TestUnlockExemptFromQueueCap(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: slowScript()})
	h.link.Submit(1, slowConfigSet)
	h.waitFor(eventually, "slow line at the fake", func() bool { return h.received(hasA2Prefix(slowConfigSet)) == 1 })
	var dones []<-chan struct{}
	for i := range maxQueuedPerClient {
		dones = append(dones, h.link.Submit(1, fmt.Sprintf("config-set sd k%d v", i)))
	}
	dones = append(dones, h.link.Submit(1, "$X"), h.link.Submit(1, "M999"))
	for _, d := range dones {
		h.waitClosed(d, eventually, "queued line")
	}
	if n := h.sink.count(deliveredText(1, busyPrefix)); n != 0 {
		t.Fatalf("client 1 got %d busy errors, want 0", n)
	}
	if n := h.received(hasA2Prefix("$X\n")) + h.received(hasA2Prefix("M999")); n != 2 {
		t.Fatalf("fake received %d unlock lines, want 2", n)
	}

	// The cap exemption does not reach past a transfer.
	s, err := h.link.Open(context.Background(), 9)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close(false)
	h.waitClosed(h.link.Submit(1, "$X"), eventually, "$X during a transfer")
	if n := h.sink.count(deliveredText(1, busyReply("transfer running"))); n != 1 {
		t.Fatalf("$X during a transfer got %d busy errors, want 1", n)
	}
}

func TestQueueRunsRepeatedMacroLines(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: slowScript()})
	h.link.Submit(1, slowConfigSet)
	h.waitFor(eventually, "slow line at the fake", func() bool { return h.received(hasA2Prefix(slowConfigSet)) == 1 })
	macro := []string{"G91", "G0 Z5", "G0 X10", "G0 Z-5", "G0 Z5", "G0 X10", "G0 Z-5", "G0 Z5", "G90"}
	var dones []<-chan struct{}
	for _, line := range macro {
		dones = append(dones, h.link.Submit(1, line))
	}
	for _, d := range dones {
		h.waitClosed(d, eventually, "macro line")
	}
	var got []string
	for _, f := range h.m.Received() {
		if f.Type == frame.TypeCtrlMulti && strings.HasPrefix(string(f.Payload), "G") {
			got = append(got, string(f.Payload))
		}
	}
	if !slices.Equal(got, macro) {
		t.Fatalf("fake received %q, want %q", got, macro)
	}
}

func TestQueueDropsDuplicateLine(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: slowScript()})
	slow := h.link.Submit(1, slowConfigSet)
	h.waitFor(eventually, "slow line at the fake", func() bool { return h.received(hasA2Prefix(slowConfigSet)) == 1 })
	first := h.link.Submit(1, "version")
	dup := h.link.Submit(1, "version")
	other := h.link.Submit(2, "version")
	h.waitClosed(dup, eventually, "duplicate line")
	if isClosed(slow) || isClosed(first) {
		t.Fatal("duplicate was not dropped while the original waited")
	}
	h.waitClosed(first, eventually, "original line")
	h.waitClosed(other, eventually, "other client's line")
	if n := h.received(isA2("version")); n != 2 {
		t.Fatalf("fake received version %d times, want 2 (one per client)", n)
	}
	if n := h.sink.count(deliveredText(1, "version = ")); n != 1 {
		t.Fatalf("client 1 got %d version replies, want 1", n)
	}
	if n := h.sink.count(deliveredText(1, busyPrefix)); n != 0 {
		t.Fatalf("duplicate got %d busy errors, want none", n)
	}
}

func TestQueueRefusesStaleLines(t *testing.T) {
	// The tail line is queued late enough that it would not go stale
	// before the slow line ends on its own.
	const maxWait = 600 * time.Millisecond
	h := newHarness(t, fakemachine.Options{Script: slowScript()}, func(c *Config) { c.QueueMaxWait = maxWait })
	slow := h.link.Submit(1, slowConfigSet)
	h.waitFor(eventually, "slow line at the fake", func() bool { return h.received(hasA2Prefix(slowConfigSet)) == 1 })
	start := time.Now()
	stale := h.link.Submit(2, "version")
	time.Sleep(500 * time.Millisecond)
	// Behind the client's stale line: refused with it.
	tail := h.link.Submit(2, "model")
	h.waitClosed(stale, eventually, "stale line")
	if took := time.Since(start); took < maxWait || isClosed(slow) {
		t.Fatalf("stale line refused after %v (slow line ended: %v)", took, isClosed(slow))
	}
	h.waitClosed(tail, eventually, "line behind the stale one")
	if isClosed(slow) {
		t.Fatal("line behind the stale one waited for the slow line")
	}
	if n := h.sink.count(deliveredText(2, busyReply("waiting for a slow reply"))); n != 2 {
		t.Fatalf("client 2 got %d busy errors, want 2", n)
	}
	h.waitClosed(slow, eventually, "slow line")
	time.Sleep(silence)
	if n := h.received(isA2("version")) + h.received(isA2("model")); n != 0 {
		t.Fatalf("fake received %d refused lines", n)
	}
}

// Reply limits small enough for tests: a reply limitTestDelay late misses
// testShortLimit but not testJobLimit. testShortLimit is a whole second so
// the timeout notice names it.
const (
	testShortLimit = time.Second
	testJobLimit   = 4 * time.Second
	limitTestDelay = 2 * time.Second
	slowVersion    = "version = 1.0.8\r\n"
)

func tuneLimits(c *Config) {
	c.ShortLimit = testShortLimit
	c.JobLimit = testJobLimit
}

func slowVersionScript() map[string]fakemachine.Reply {
	return map[string]fakemachine.Reply{"version": {Delay: limitTestDelay, Frames: []frame.Frame{frame.Text(slowVersion)}}}
}

func timeoutNotice(limit time.Duration) string {
	return fmt.Sprintf(TimeoutNoticeFormat, int(limit/time.Second))
}

func waitPlayingStatus(h *harness) {
	h.t.Helper()
	h.waitFor(eventually, "fresh status with a job playing", func() bool {
		p, ok := h.cache.Get(time.Now(), h.link.cfg.StatusMaxAge)
		return ok && proto.StatusPlaying(p)
	})
}

func TestShortLimitLongerWhileJobPlaying(t *testing.T) {
	for _, c := range []struct {
		name string
		opts fakemachine.Options
		fw   proto.Firmware
	}{
		{"stock", fakemachine.Options{Script: slowVersionScript()}, proto.FirmwareStock},
		{"CFW", cfwOptions(fakemachine.Options{Script: slowVersionScript()}), proto.FirmwareCommunity},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, c.opts, tuneLimits)
			h.waitKind(c.fw)
			h.m.StartJob("/sd/gcodes/a.nc")
			waitPlayingStatus(h)
			start := time.Now()
			h.waitClosed(h.link.Submit(1, "version"), eventually, "version")
			if took := time.Since(start); took < limitTestDelay {
				t.Fatalf("version ended after %v, before its %v reply", took, limitTestDelay)
			}
			if n := h.warningCount("transaction timed out"); n != 0 {
				t.Fatalf("%d transactions timed out", n)
			}
			if n := h.sink.count(deliveredText(1, slowVersion)); n != 1 {
				t.Fatalf("requester got the reply %d times, want 1", n)
			}
			if n := h.sink.count(textIs("gateway:")); n != 0 {
				t.Fatalf("%d timeout notices sent", n)
			}
		})
	}
}

func TestJobLimitNotUsedInAlarm(t *testing.T) {
	for _, c := range []struct {
		name  string
		opts  fakemachine.Options
		fw    proto.Firmware
		tune  func(*Config)
		setup func(h *harness)
	}{
		{"Alarm", fakemachine.Options{Script: slowVersionScript()}, proto.FirmwareStock, nil, func(h *harness) {
			h.m.SetState("Alarm")
			h.waitFor(eventually, "Alarm status", func() bool { return h.cache.State() == "Alarm" })
		}},
		{"Home", fakemachine.Options{Script: slowVersionScript()}, proto.FirmwareStock, nil, func(h *harness) {
			h.m.SetState("Home")
			h.waitFor(eventually, "Home status", func() bool { return h.cache.State() == "Home" })
		}},
		// A job plays, but the status showing it is too old to trust.
		{"stale status", fakemachine.Options{Script: slowVersionScript()}, proto.FirmwareStock, func(c *Config) { c.StatusMaxAge = time.Nanosecond }, func(h *harness) {
			h.m.StartJob("/sd/gcodes/a.nc")
			h.waitFor(eventually, "status with a job playing", func() bool {
				p, ok := h.cache.Last()
				return ok && proto.StatusPlaying(p)
			})
		}},
		// CFW keeps P: after a job, with is_playing 0.
		{"CFW job over", cfwOptions(fakemachine.Options{Script: slowVersionScript()}), proto.FirmwareCommunity, nil, func(h *harness) {
			h.m.StartJob("/sd/gcodes/a.nc")
			waitPlayingStatus(h)
			h.m.StopJob()
			h.waitFor(eventually, "fresh status with P: and no job playing", func() bool {
				p, ok := h.cache.Get(time.Now(), h.link.cfg.StatusMaxAge)
				return ok && strings.Contains(string(p), "|P:") && !proto.StatusPlaying(p)
			})
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			tune := []func(*Config){tuneLimits}
			if c.tune != nil {
				tune = append(tune, c.tune)
			}
			h := newHarness(t, c.opts, tune...)
			h.waitKind(c.fw)
			c.setup(h)
			start := time.Now()
			h.waitClosed(h.link.Submit(1, "version"), eventually, "version")
			if took := time.Since(start); took < testShortLimit || took >= limitTestDelay {
				t.Fatalf("version ended after %v, want the %v short limit", took, testShortLimit)
			}
			if n := h.warningCount("transaction timed out"); n != 1 {
				t.Fatalf("%d transactions timed out, want 1", n)
			}
			if n := h.sink.count(deliveredText(1, timeoutNotice(testShortLimit))); n != 1 {
				t.Fatalf("requester got %q, want the timeout notice once", h.sink.texts(1))
			}
		})
	}
}

func TestTimeoutSendsNotice(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: slowVersionScript()}, tuneLimits)
	h.waitKind(proto.FirmwareStock)
	h.waitClosed(h.link.Submit(1, "version"), eventually, "version")
	if got := h.sink.texts(1); !slices.Equal(got, []string{"gateway: no reply within 1 s; the line may still run\r\n"}) {
		t.Fatalf("requester got %q, want only the timeout notice", got)
	}
	if n := h.sink.count(func(r record) bool { return textIs("gateway:")(r) && r.client != 1 }); n != 0 {
		t.Fatalf("%d timeout notices went to other clients", n)
	}

	// A requester that has left is told nothing. The first line's late
	// reply reaches its requester; it must be out of the way first, or the
	// second line would take it and not time out.
	h.waitFor(eventually, "late reply at its requester", func() bool { return h.sink.count(deliveredText(1, slowVersion)) == 1 })
	departed := h.link.Submit(2, "version")
	h.waitFor(eventually, "second version at the fake", func() bool { return h.received(isA2("version")) == 2 })
	h.link.Forget(2)
	h.waitClosed(departed, eventually, "departed client's version")
	if n := h.warningCount("transaction timed out"); n != 2 {
		t.Fatalf("%d transactions timed out, want 2", n)
	}
	if n := h.sink.count(deliveredText(2, "")); n != 0 {
		t.Fatalf("departed client got %q", h.sink.texts(2))
	}
}

func TestJogTimeoutNoticeBeforeCtrlY(t *testing.T) {
	// The fake keeps the jog running without a keepalive, so only the
	// link's limit can end it.
	h := cfwJogHarness(t, fakemachine.Options{JogKeepAlive: time.Minute})
	jog := h.link.Submit(jogOwner.Client, contJog)
	h.waitFor(eventually, "jog at the fake", func() bool { return h.received(isA2(contJog)) == 1 })
	// Fire the jog's 120 s limit now rather than wait it out.
	h.link.do(func() { h.link.cur.deadline.Reset(0) })
	h.waitClosed(jog, eventually, "jog")
	if got := h.sink.texts(jogOwner.Client); !slices.Equal(got, []string{timeoutNotice(proto.LongLimit), jogEndText}) {
		t.Fatalf("jog owner got %q, want the timeout notice then ^Y", got)
	}
}

func TestQueueLimitRefusalReason(t *testing.T) {
	const maxWait = 600 * time.Millisecond
	h := newHarness(t, fakemachine.Options{Script: slowVersionScript()}, tuneLimits, func(c *Config) { c.QueueMaxWait = maxWait })
	h.waitKind(proto.FirmwareStock)
	h.m.StartJob("/sd/gcodes/a.nc")
	waitPlayingStatus(h)
	slow := h.link.Submit(1, "version")
	h.waitFor(eventually, "version at the fake", func() bool { return h.received(isA2("version")) == 1 })
	start := time.Now()
	queued := h.link.Submit(2, "model")
	h.waitClosed(queued, eventually, "queued model")
	if took := time.Since(start); took < maxWait || isClosed(slow) {
		t.Fatalf("queued line refused after %v (slow reply came: %v)", took, isClosed(slow))
	}
	if got := h.sink.texts(2); !slices.Equal(got, []string{busyReply("waiting for a slow reply")}) {
		t.Fatalf("queued client got %q, want the busy refusal", got)
	}
	h.waitClosed(slow, eventually, "slow version")
	if n := h.warningCount("transaction timed out"); n != 0 {
		t.Fatalf("%d transactions timed out", n)
	}
	if n := h.received(isA2("model")); n != 0 {
		t.Fatalf("fake received the refused line %d times", n)
	}
}

func TestQueueLimitRefusalNamesWhatTheLineWaitedFor(t *testing.T) {
	cases := []struct {
		name   string
		set    func(l *Link)
		reason string
	}{
		{"slow reply", func(l *Link) {
			l.cur = &txn{client: 9, text: "version", rule: proto.EndRuleFor("version")}
		}, "waiting for a slow reply"},
		{"continuous jog in flight", func(l *Link) {
			l.cur = &txn{client: 9, text: "$J -c X1", rule: proto.EndRuleFor("$J -c X1"), isJog: true}
		}, "queue wait"},
		{"input blackout", func(l *Link) { l.startBlackout(time.Now()) }, "input-blackout hold"},
		{"drain", func(l *Link) { l.drainSeq = l.lastStatusSeq + 1 }, "drain hold"},
		{"nothing named", func(*Link) {}, "queue wait"},
		{"transfer before a slow reply", func(l *Link) {
			l.session = &Session{l: l}
			l.cur = &txn{client: 9, text: "version", rule: proto.EndRuleFor("version")}
		}, "transfer running"},
		{"halt before a hold", func(l *Link) {
			l.halt = &haltLoop{}
			l.startBlackout(time.Now())
		}, "halt pending"},
		{"hold before a held priority line", func(l *Link) {
			l.heldPriority = &priorityLine{word: "resume"}
			l.startBlackout(time.Now())
		}, "input-blackout hold"},
		// A priority line holds back only transfer grants, not client lines.
		{"pending priority line, slow reply", func(l *Link) {
			l.pendingPriority = &priorityLine{word: "abort"}
			l.cur = &txn{client: 9, text: "version", rule: proto.EndRuleFor("version")}
		}, "waiting for a slow reply"},
		{"held priority line", func(l *Link) { l.heldPriority = &priorityLine{word: "resume"} }, "queue wait"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l, sink := newBareLink(t)
			tc.set(l)
			now := time.Now()
			l.queue = []*txn{{client: 1, text: "G0 X1", rule: proto.EndRuleFor("G0 X1"), done: make(chan struct{}), queued: now.Add(-2 * l.cfg.QueueMaxWait)}}
			l.expireQueue(now)
			if got := sink.texts(1); !slices.Equal(got, []string{busyReply(tc.reason)}) {
				t.Fatalf("client got %q, want the refusal for %q", got, tc.reason)
			}
		})
	}
}

func TestHeldResumeRefusedDuringHaltSaysHaltPending(t *testing.T) {
	l, sink := newBareLink(t)
	l.halt = &haltLoop{}
	l.heldPriority = &priorityLine{word: resumeWord, text: resumeWord, origin: Origin{Client: 2}, heldAt: time.Now().Add(-2 * l.cfg.QueueMaxWait)}
	l.expireHeldPriority(time.Now())
	if got := sink.texts(2); !slices.Equal(got, []string{busyReply("halt pending")}) {
		t.Fatalf("held resume's sender got %q, want the halt-pending refusal", got)
	}
}

func TestQueuedLineExpiresDuringOtherTransfer(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: slowScript()}, func(c *Config) { c.QueueMaxWait = 1500 * time.Millisecond })
	h.waitKind(proto.FirmwareStock)
	h.link.Submit(1, slowConfigSet)
	h.waitFor(eventually, "slow line at the fake", func() bool { return h.received(hasA2Prefix(slowConfigSet)) == 1 })
	queued := h.link.Submit(2, "model")
	// The grant goes ahead of the queued line when the slow line ends.
	opened := make(chan *Session, 1)
	go func() {
		s, err := h.link.Open(context.Background(), 3)
		if err != nil {
			t.Errorf("Open: %v", err)
		}
		opened <- s
	}()
	h.waitClosed(queued, eventually, "line queued before the grant")
	if got := h.sink.texts(2); !slices.Equal(got, []string{busyReply("transfer running")}) {
		t.Fatalf("queued client got %q, want the transfer-running refusal", got)
	}
	if s := <-opened; s != nil {
		s.Close(false)
	}
	if n := h.received(isA2("model")); n != 0 {
		t.Fatalf("fake received the refused line %d times", n)
	}
}

func TestOpenTimeoutReasonNamesPriorityLine(t *testing.T) {
	cases := []struct {
		name   string
		set    func(l *Link)
		reason string
	}{
		{"pending priority line before a slow reply", func(l *Link) {
			l.pendingPriority = &priorityLine{word: "abort"}
			l.cur = &txn{client: 9, text: "version", rule: proto.EndRuleFor("version")}
		}, "priority-line hold"},
		{"held priority line", func(l *Link) { l.heldPriority = &priorityLine{word: "resume"} }, "priority-line hold"},
		{"hold before a priority line", func(l *Link) {
			l.heldPriority = &priorityLine{word: "resume"}
			l.startBlackout(time.Now())
		}, "input-blackout hold"},
		{"halt before a priority line", func(l *Link) {
			l.halt = &haltLoop{}
			l.pendingPriority = &priorityLine{word: "abort"}
		}, "halt pending"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l, _ := newBareLink(t)
			tc.set(l)
			if got := l.waitReason(time.Now(), true); got != tc.reason {
				t.Fatalf("grant timeout reason %q, want %q", got, tc.reason)
			}
		})
	}
}

func TestOpenTimeoutNamesHold(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{}))
	h.waitKind(proto.FirmwareCommunity)
	h.m.SetState(waitState)
	h.waitState(waitState)
	wantOpenBusy(t, h.link, 1, "drain hold")
}

func TestQueueWaitBehindBlockingCommandIsNotStale(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": okReply(time.Second)}},
		func(c *Config) { c.QueueMaxWait = 300 * time.Millisecond })
	homing := h.link.Submit(1, "$H")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	after := h.link.Submit(2, "version")
	h.waitClosed(homing, eventually, "$H")
	h.waitClosed(after, eventually, "line behind $H")
	if n := h.sink.count(deliveredText(2, "version = ")); n != 1 {
		t.Fatalf("line behind $H delivered %d replies, want 1", n)
	}
	if n := h.sink.count(deliveredText(2, busyPrefix)); n != 0 {
		t.Fatalf("line behind $H got %d busy errors", n)
	}
}

func TestLinesQueueAfterMachineEndsTransfer(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	s, err := h.link.Open(context.Background(), 9)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	h.m.Emit(frame.Frame{Type: frame.TypeFileEnd, Payload: []byte("ok\r\n")})
	if f, err := s.Recv(eventually); err != nil || f.Type != frame.TypeFileEnd {
		t.Fatalf("Recv: %x %v, want the machine B4", f.Type, err)
	}
	// The transfer's client saw its B4 and sends its next line while the
	// session still relays the firmware's closing text.
	next := h.link.Submit(9, "version")
	time.Sleep(silence)
	if isClosed(next) {
		t.Fatal("line after the machine B4 was refused")
	}
	s.Close(false)
	h.waitClosed(next, eventually, "line after the transfer")
	if n := h.sink.count(deliveredText(9, "version = ")); n != 1 {
		t.Fatalf("line after the transfer got %d replies, want 1", n)
	}
}

// checkB5Spacing fails unless every B5 in frames is at least cancelGap away
// from the 0x18 written before and after it.
func checkB5Spacing(t *testing.T, frames []frame.Frame, at []time.Time) {
	t.Helper()
	isHalt := isA1(0x18)
	for i, f := range frames {
		if !isCancel(f) {
			continue
		}
		for j := i - 1; j >= 0; j-- {
			if isHalt(frames[j]) {
				if d := at[i].Sub(at[j]); d < cancelGap {
					t.Fatalf("B5 written %v after a 0x18, want >= %v", d, cancelGap)
				}
				break
			}
		}
		for j := i + 1; j < len(frames); j++ {
			if isHalt(frames[j]) {
				if d := at[j].Sub(at[i]); d < cancelGap {
					t.Fatalf("0x18 written %v after a B5, want >= %v", d, cancelGap)
				}
				break
			}
		}
	}
}

func TestHaltLoopResendsB5WithoutSession(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	// An unconfirmed halt models a firmware still in a transfer the gateway
	// does not know about, which ignores the 0x18 until it gets a B5.
	h.m.DropNext(isA1(0x18), 1000)
	mark := h.wire.len()
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(eventually, "two B5 re-sends", func() bool {
		frames, _ := h.wire.since(mark)
		n := 0
		for _, f := range frames {
			if isCancel(f) {
				n++
			}
		}
		return n >= 2
	})
	h.waitFor(eventually, "0x18 after the second B5", func() bool {
		frames, _ := h.wire.since(mark)
		last := -1
		for i, f := range frames {
			if isCancel(f) {
				last = i
			}
		}
		return slices.ContainsFunc(frames[last+1:], isA1(0x18))
	})
	frames, at := h.wire.since(mark)
	checkB5Spacing(t, frames, at)
	first := slices.IndexFunc(frames, isCancel)
	second := first + 1 + slices.IndexFunc(frames[first+1:], isCancel)
	if d := at[second].Sub(at[first]); d < haltB5Resend-100*time.Millisecond || d > 2*haltB5Resend {
		t.Fatalf("B5 re-sent after %v, want about %v", d, haltB5Resend)
	}
}

func TestLinkUpWritesB5BeforePolling(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.waitFor(eventually, "first poll", func() bool { return h.wire.count(isA1('?')) >= 1 })
	if frames, _ := h.wire.since(0); !isCancel(frames[0]) {
		t.Fatalf("first frame after open is %x, want B5", frames[0].Type)
	}
	h.unplug()
	h.waitFor(eventually, "link down", func() bool { return !h.link.Up() })
	mark := h.wire.len()
	h.replug()
	h.waitFor(eventually, "poll after reopen", func() bool {
		frames, _ := h.wire.since(mark)
		return slices.ContainsFunc(frames, isA1('?'))
	})
	if frames, _ := h.wire.since(mark); !isCancel(frames[0]) {
		t.Fatalf("first frame after reopen is %x, want B5", frames[0].Type)
	}
}

func TestShutdownCancelsOpenSession(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	if _, err := h.link.Open(context.Background(), 1); err != nil {
		t.Fatalf("Open: %v", err)
	}
	cancels := h.wire.count(isCancel)
	h.stop()
	if n := h.wire.count(isCancel) - cancels; n != 1 {
		t.Fatalf("shutdown with an open session wrote B5 %d times, want 1", n)
	}
}

func TestShutdownWithoutSessionWritesNoB5(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	cancels := h.wire.count(isCancel)
	h.stop()
	if n := h.wire.count(isCancel) - cancels; n != 0 {
		t.Fatalf("shutdown without a session wrote B5 %d times, want 0", n)
	}
}

func TestLinkLossCancelsOpenSession(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	s, err := h.link.Open(context.Background(), 1)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	isData := func(f frame.Frame) bool { return f.Type == frame.TypeFileData }
	h.failWrites(isData)
	mark := h.wire.len()
	if err := s.Send(frame.Frame{Type: frame.TypeFileData, Payload: []byte{0, 0, 0, 1}}); !errors.Is(err, ErrCancelled) {
		t.Fatalf("Send on a failing port: %v, want ErrCancelled", err)
	}
	frames, _ := h.wire.since(mark)
	if len(frames) != 2 || !isData(frames[0]) || !isCancel(frames[1]) {
		t.Fatalf("frames written around the link loss: %v, want the failed B3 then B5", frames)
	}
}

func TestNewPriorityLineDropsOtherResends(t *testing.T) {
	for _, c := range []struct{ first, next string }{{"resume", "suspend"}, {"suspend", "abort"}} {
		t.Run(c.first+" then "+c.next, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{})
			isFirst := isA2(c.first)
			// The first line never reaches the firmware, so it stays unconfirmed.
			h.m.DropNext(isFirst, 10)
			h.link.Priority(Origin{Client: 1}, c.first)
			h.waitFor(eventually, "first "+c.first, func() bool { return h.wire.count(isFirst) == 1 })
			h.link.Priority(Origin{Client: 1}, c.next)
			h.waitFor(eventually, c.next+" written", func() bool { return h.wire.count(isA2(c.next)) >= 1 })
			n := h.wire.count(isFirst)
			time.Sleep(3 * testPriorityResend)
			if m := h.wire.count(isFirst); m != n {
				t.Fatalf("link re-sent %s %d times after %s", c.first, m-n, c.next)
			}
		})
	}
}

func TestPriorityWhileDownGetsError(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.unplug()
	h.waitFor(eventually, "link down", func() bool { return !h.link.Up() })
	h.link.Priority(Origin{Client: 5}, "abort")
	h.waitFor(eventually, "link-lost error", func() bool {
		return h.sink.count(deliveredText(5, "error: gateway lost machine link\n")) == 1
	})
	time.Sleep(silence)
	if n := h.sink.count(textIs("error: gateway lost machine link")); n != 1 {
		t.Fatalf("link-lost error reached the sink %d times, want 1 (to the sender)", n)
	}
}

func (h *harness) originLog() []originRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.origins)
}

func TestPriorityResendWaitsTwoAndAHalfSeconds(t *testing.T) {
	// On hardware the reply to a priority line arrives about 2 s after it
	// while the machine moves; a shorter wait sent duplicates.
	const replyDelay = 2 * time.Second
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{
		"suspend": {Delay: replyDelay, Frames: []frame.Frame{frame.Text("Suspending, waiting for pause...\r\n")}},
	}}, func(c *Config) { c.PriorityResend = DefaultConfig().PriorityResend })
	isSuspend := isA2("suspend")
	h.link.Priority(testOrigin, "suspend")
	h.waitFor(eventually, "suspend confirmation", func() bool { return h.sink.count(broadcastText("Suspending")) == 1 })
	time.Sleep(DefaultConfig().PriorityResend - replyDelay + silence)
	if n := h.wire.count(isSuspend); n != 1 {
		t.Fatalf("link wrote suspend %d times, want 1", n)
	}
}

func TestPriorityResendCapThreeWrites(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	isAbort := isA2("abort")
	h.m.DropNext(isAbort, 10)
	h.link.Priority(testOrigin, "abort")
	h.waitFor(eventually, "three abort writes", func() bool { return h.wire.count(isAbort) == 3 })
	time.Sleep(2 * testPriorityResend)
	if n := h.wire.count(isAbort); n != 3 {
		t.Fatalf("link wrote abort %d times, want 3", n)
	}
}

func TestRealtimeLogsOrigin(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	other := Origin{Client: 7, Remote: "192.0.2.7:50007"}
	h.m.DropNext(isA1(0x18), 1000)
	h.link.Realtime(testOrigin, '!')
	h.link.Realtime(other, 0x1A)
	h.waitFor(eventually, "feed hold at the fake", func() bool { return h.received(isA1('!')) == 1 })
	h.link.Priority(other, "abort")
	h.waitFor(eventually, "abort at the fake", func() bool { return h.received(isA2("abort")) == 1 })
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(eventually, "halt-loop B5", func() bool {
		return slices.ContainsFunc(h.originLog(), func(r originRecord) bool { return r.kind == kindB5 && r.origin == gatewayOrigin })
	})
	h.waitFor(eventually, "0x18 re-send by the gateway", func() bool {
		return slices.ContainsFunc(h.originLog(), func(r originRecord) bool { return r.byteText == "0x18" && r.origin == gatewayOrigin })
	})
	var holds, keepalives, aborts, firstHalts int
	for _, r := range h.originLog() {
		switch {
		case r.byteText == "0x21" && r.client == testOrigin.Client && r.remote == testOrigin.Remote:
			holds++
		case r.byteText == "0x18" && r.client == testOrigin.Client && r.remote == testOrigin.Remote:
			firstHalts++
		case r.kind == "priority line" && r.client == other.Client && r.remote == other.Remote:
			aborts++
		case r.client == other.Client && r.kind == "realtime byte":
			keepalives++
		}
	}
	if firstHalts != 1 || holds != 1 || aborts != 1 || keepalives != 0 {
		t.Fatalf("origin log %+v: holds %d, aborts %d, keepalives %d", h.originLog(), holds, aborts, keepalives)
	}
}

func TestClientCancelledTransferB5LogsItsClient(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	s, err := h.link.Open(context.Background(), 4)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	s.Close(true)
	h.waitFor(eventually, "B5 origin log", func() bool {
		return slices.ContainsFunc(h.originLog(), func(r originRecord) bool { return r.kind == kindB5 && r.client == 4 && r.origin == "" })
	})
}

func TestTraceRecordsSubmitAndReplyInOrderWithClientID(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.log")
	tr, err := trace.Open(path, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, fakemachine.Options{}, func(c *Config) { c.Tracer = tr; c.Poll = 10 * time.Millisecond })
	h.waitClosed(h.link.Submit(7, "version"), eventually, "version")
	h.waitFor(eventually, "a poll", func() bool {
		_, ok := h.cache.Last()
		return ok
	})
	h.stop()
	tr.Close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var sent, reply, polls int
	for i, l := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		f := strings.Fields(l)
		if len(f) < 4 {
			t.Fatalf("line %d malformed: %q", i, l)
		}
		switch {
		case f[1] == ">" && f[2] == "7" && f[3] == "A2" && strings.Contains(l, `version`):
			if reply != 0 {
				t.Fatalf("reply traced before the request: %q", l)
			}
			sent++
		case f[1] == "<" && f[2] == "machine" && f[3] == "90" && sent == 1:
			reply++
		case f[1] == ">" && f[2] == "gateway" && f[3] == "A1":
			polls++
		}
	}
	if sent != 1 || reply == 0 || polls == 0 {
		t.Fatalf("sent=%d reply=%d polls=%d in trace:\n%s", sent, reply, polls, data)
	}
}

func TestTraceMarksFailedWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.log")
	tr, err := trace.Open(path, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, fakemachine.Options{}, func(c *Config) { c.Tracer = tr })
	h.failWrites(func(f frame.Frame) bool { return f.Type == frame.TypeCtrlMulti })
	h.link.Submit(4, "G0 X1")
	h.waitFor(eventually, "link down", func() bool { return !h.link.Up() })
	h.stop()
	tr.Close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var failed bool
	for _, l := range strings.Split(string(data), "\n") {
		if strings.Contains(l, " > 4 A2 ") && strings.HasSuffix(l, " ERR") {
			failed = true
		}
	}
	if !failed {
		t.Fatalf("no ERR line for the failed write in trace:\n%s", data)
	}
}

// stockShapedStatus is an 81 with no G: field, as stock 1.0.8 prints it.
const stockShapedStatus = "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1|W:0.00|C:2,0,0,1>\n"

// firmware reads the link's firmware kind on the Run goroutine.
func (h *harness) firmware() proto.Firmware {
	var k proto.Firmware
	h.link.do(func() { k = h.link.firmware })
	return k
}

// passOneStatus lets only the next 81 frame with a G: field through to the
// link, until the next dropInbound.
func (h *harness) passOneStatus() {
	var passed atomic.Int64
	h.dropInbound(func(f frame.Frame) bool {
		return f.Type == frame.TypeStatus && strings.Contains(string(f.Payload), "|G:") && passed.Add(1) > 1
	})
}

// waitStatusSince waits until the link has cached a status received after t.
func (h *harness) waitStatusSince(t time.Time, what string) {
	h.t.Helper()
	h.waitFor(eventually, what, func() bool {
		_, ok := h.cache.Get(time.Now(), time.Since(t))
		return ok
	})
}

func TestLinkFirmwareKindNeedsTwoAgreeingStatuses(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Firmware: fakemachine.Community220})
	start := time.Now()
	h.passOneStatus()
	h.waitStatusSince(start, "first status")
	if k := h.firmware(); k != proto.FirmwareUnknown {
		t.Fatalf("kind after one status = %v, want unknown", k)
	}
	h.dropInbound(nil)
	h.waitFor(eventually, "community kind", func() bool { return h.firmware() == proto.FirmwareCommunity })
}

func TestLinkFirmwareKindIgnoresBadCRC(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Firmware: fakemachine.Community220})
	start := time.Now()
	h.passOneStatus()
	h.waitStatusSince(start, "first status")
	// Two stock-shaped frames in a row would agree, were their CRC trusted.
	h.m.InjectStatus([]byte(stockShapedStatus), true)
	h.m.InjectStatus([]byte(stockShapedStatus), true)
	h.dropInbound(nil)
	deadline := time.Now().Add(eventually)
	for {
		switch h.firmware() {
		case proto.FirmwareStock:
			t.Fatal("kind set from CRC-bad status frames")
		case proto.FirmwareCommunity:
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("kind never became community")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestLinkFirmwareKindStickyUntilStatusLoss(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Firmware: fakemachine.Community220})
	h.waitFor(eventually, "community kind", func() bool { return h.firmware() == proto.FirmwareCommunity })
	h.m.InjectStatus([]byte(stockShapedStatus), false)
	h.waitFor(eventually, "injected status cached", func() bool {
		p, ok := h.cache.Last()
		return ok && string(p) == stockShapedStatus
	})
	if k := h.firmware(); k != proto.FirmwareCommunity {
		t.Fatalf("kind after one disagreeing status = %v, want community", k)
	}
	h.m.Reflash(fakemachine.Stock108, 1200*time.Millisecond)
	h.waitFor(eventually, "unknown kind after the status loss", func() bool { return h.firmware() == proto.FirmwareUnknown })
	h.waitFor(eventually, "stock kind", func() bool { return h.firmware() == proto.FirmwareStock })
}

func TestLinkFirmwareKindResetOnReopen(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Firmware: fakemachine.Community220})
	h.waitFor(eventually, "community kind", func() bool { return h.firmware() == proto.FirmwareCommunity })
	h.unplug()
	h.waitFor(eventually, "link down", func() bool { return !h.link.Up() })
	if k := h.firmware(); k != proto.FirmwareUnknown {
		t.Fatalf("kind with the port closed = %v, want unknown", k)
	}
	h.passOneStatus()
	start := time.Now()
	h.replug()
	h.waitFor(eventually, "link up", h.link.Up)
	h.waitStatusSince(start, "first status after reopen")
	if k := h.firmware(); k != proto.FirmwareUnknown {
		t.Fatalf("kind after one status on the new port = %v, want unknown", k)
	}
	h.dropInbound(nil)
	h.waitFor(eventually, "community kind", func() bool { return h.firmware() == proto.FirmwareCommunity })
}

func TestLinkWarnsOnVersionMismatch(t *testing.T) {
	for _, c := range []struct {
		version  string
		warnings int
	}{{"2.2.0c", 0}, {"1.0.8", 1}} {
		t.Run(c.version, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Firmware: fakemachine.Community220, Version: c.version})
			h.waitFor(eventually, "community kind", func() bool { return h.firmware() == proto.FirmwareCommunity })
			h.waitClosed(h.link.Submit(1, "version"), eventually, "version")
			if n := h.sink.count(deliveredText(1, "version = "+c.version)); n != 1 {
				t.Fatalf("client got %d version replies, want 1", n)
			}
			if n := h.warningCount(versionMismatchLogMessage); n != c.warnings {
				t.Fatalf("got %d version mismatch warnings, want %d", n, c.warnings)
			}
		})
	}
}

// cfwShapedStatus is an 81 with a G: field, as CFW 2.2.0c prints it.
const cfwShapedStatus = "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|R:0.0000|G:0|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1,0|W:0.00|C:2,0,0,1|PWM:0.000>\n"

// newLoggedBareLink is newBareLink with its log kept in a buffer.
func newLoggedBareLink(t *testing.T) (*Link, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	l := New(nil, DefaultConfig(), &status.Cache{}, &recSink{}, slog.New(slog.NewTextHandler(&buf, nil)))
	return l, &buf
}

// routeStatus hands the link one CRC-good 81 frame with payload.
func routeStatus(l *Link, payload string) {
	f := frame.Frame{Type: frame.TypeStatus, Payload: []byte(payload)}
	l.route(frame.Item{Frame: &f, Wire: frame.Encode(f)})
}

func TestLinkFirmwareKindNotSetByReplyAfterExpiry(t *testing.T) {
	l, log := newLoggedBareLink(t)
	routeStatus(l, cfwShapedStatus)
	// The `?` this reply answers has been unanswered past the expiry, and
	// no poll tick has expired it yet.
	l.unanswered = &pollRecord{seq: l.wseq, at: time.Now().Add(-l.cfg.StatusAnswerExpiry)}
	routeStatus(l, cfwShapedStatus)
	if l.firmware != proto.FirmwareUnknown {
		t.Fatalf("kind after a status loss and one reply = %v, want unknown", l.firmware)
	}
	if n := strings.Count(log.String(), firmwareLogMessage); n != 0 {
		t.Fatalf("got %d firmware log records, want 0:\n%s", n, log)
	}
	routeStatus(l, cfwShapedStatus)
	if l.firmware != proto.FirmwareCommunity {
		t.Fatalf("kind after two replies following the loss = %v, want community", l.firmware)
	}
}

func TestLinkFirmwareKindLoggedOnlyWhenChanged(t *testing.T) {
	l, log := newLoggedBareLink(t)
	detect := func(payload string) {
		l.forgetFirmware()
		routeStatus(l, payload)
		routeStatus(l, payload)
	}
	detect(cfwShapedStatus)
	detect(cfwShapedStatus)
	if n := strings.Count(log.String(), firmwareLogMessage); n != 1 {
		t.Fatalf("got %d firmware log records after the same kind twice, want 1:\n%s", n, log)
	}
	detect(stockShapedStatus)
	if n := strings.Count(log.String(), firmwareLogMessage); n != 2 {
		t.Fatalf("got %d firmware log records after a change, want 2:\n%s", n, log)
	}
}

// waitKind waits until the link knows the firmware kind k.
func (h *harness) waitKind(k proto.Firmware) {
	h.t.Helper()
	h.waitFor(eventually, "firmware kind "+k.String(), func() bool { return h.firmware() == k })
}

func cfwOptions(opts fakemachine.Options) fakemachine.Options {
	opts.Firmware = fakemachine.Community220
	return opts
}

// wroteAt returns when the link wrote the first frame that matches.
func (h *harness) wroteAt(match func(frame.Frame) bool) (time.Time, bool) {
	frames, at := h.wire.since(0)
	for i, f := range frames {
		if match(f) {
			return at[i], true
		}
	}
	return time.Time{}, false
}

// closedAt waits for ch and returns when it closed, for ordering checks.
func (h *harness) closedAt(ch <-chan struct{}, within time.Duration, what string) time.Time {
	h.t.Helper()
	h.waitClosed(ch, within, what)
	return time.Now()
}

func isMarkerFrame(f frame.Frame) bool {
	return f.Type == frame.TypeCtrlMulti && strings.Contains(string(f.Payload), "echo gw")
}

func TestLinkStatusEndOnCFW(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{}))
	h.waitKind(proto.FirmwareCommunity)
	mark := h.wire.len()
	h.waitClosed(h.link.Submit(2, "$J X1 F100"), 100*time.Millisecond, "jog")
	frames, at := h.wire.since(mark)
	i := slices.IndexFunc(frames, isA2("$J X1 F100"))
	if i < 0 || i+1 >= len(frames) {
		t.Fatalf("wire after submit: %q", frames)
	}
	if !isA1('?')(frames[i+1]) || at[i+1].Sub(at[i]) > 50*time.Millisecond {
		t.Fatalf("frame after the line = %q %v later, want `?` after only the pacing gap", frames[i+1].Payload, at[i+1].Sub(at[i]))
	}
	time.Sleep(silence)
	if n := h.wire.count(isMarkerFrame); n != 0 {
		t.Fatalf("link wrote %d marker frames on CFW", n)
	}
	if n := h.sink.count(textIs("error:bad axis")); n != 0 {
		t.Fatal("a client got error:bad axis: the line carried junk arguments")
	}
}

func TestLinkConfigSetOnCFWWritesCleanValue(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{}))
	h.waitKind(proto.FirmwareCommunity)
	done := h.link.Submit(1, "config-set sd a b")
	h.waitClosed(done, eventually, "config-set")
	if n := h.sink.count(deliveredText(1, "sd: a has been set to b")); n != 1 {
		t.Fatalf("requester had %d replies when its channel closed, want 1", n)
	}
	var lines []string
	for _, f := range h.m.Received() {
		if f.Type == frame.TypeCtrlMulti {
			lines = append(lines, string(f.Payload))
		}
	}
	if !slices.Equal(lines, []string{"config-set sd a b"}) {
		t.Fatalf("fake recorded lines %q, want exactly the config-set", lines)
	}
}

// catFile is ASCII lines, so no byte of it starts a frame.
func catFile(n int) []byte {
	var b []byte
	for len(b) < n {
		b = append(b, fmt.Sprintf("line %04d of the cat test file\n", len(b))...)
	}
	b = b[:n-1]
	return append(b, '\n')
}

// rawFrom returns the raw (unframed) runs delivered to client, in order.
func rawFrom(h *harness, client uint64) []record {
	return h.sink.all(func(r record) bool { return !r.broadcast && r.client == client && r.f.Type == 0 })
}

func checkCatOutput(t *testing.T, h *harness, client uint64, want []byte, closed time.Time) {
	t.Helper()
	raw := rawFrom(h, client)
	var got []byte
	for _, r := range raw {
		got = append(got, r.f.Payload...)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("requester got %d raw bytes, want the %d of the file", len(got), len(want))
	}
	if n := h.sink.count(func(r record) bool { return r.broadcast && r.f.Type == 0 }); n != 0 {
		t.Fatalf("%d raw runs were broadcast", n)
	}
	last := raw[len(raw)-1].at
	if d := closed.Sub(last); d < h.link.cfg.CatQuiet || d > h.link.cfg.CatQuiet+150*time.Millisecond {
		t.Fatalf("cat ended %v after its last output, want about %v", d, h.link.cfg.CatQuiet)
	}
}

func TestCatEndsAfterAllOutputOnCFW(t *testing.T) {
	data := catFile(1000)
	h := newHarness(t, cfwOptions(fakemachine.Options{Files: map[string][]byte{"/sd/a.txt": data}}))
	h.waitKind(proto.FirmwareCommunity)
	done := h.link.Submit(3, "cat /sd/a.txt")
	h.waitFor(eventually, "cat at the fake", func() bool { return h.received(isA2("cat /sd/a.txt")) == 1 })
	version := h.link.Submit(4, "version")
	closed := h.closedAt(done, eventually, "cat")
	checkCatOutput(t, h, 3, data, closed)
	h.waitClosed(version, eventually, "version")
	if at, ok := h.wroteAt(isA2("version")); !ok || at.Before(closed.Add(-5*time.Millisecond)) {
		t.Fatalf("version written at %v, before cat ended at %v", at, closed)
	}
}

func TestCatDelayEndsAfterOutputOnCFW(t *testing.T) {
	data := catFile(1000)
	h := newHarness(t, cfwOptions(fakemachine.Options{Files: map[string][]byte{"/sd/a.txt": data}}))
	h.waitKind(proto.FirmwareCommunity)
	done := h.link.Submit(3, "cat /sd/a.txt -d 1")
	h.waitFor(eventually, "cat at the fake", func() bool { return h.received(isA2("cat /sd/a.txt -d 1")) == 1 })
	version := h.link.Submit(4, "version")
	time.Sleep(900 * time.Millisecond)
	if isClosed(done) {
		t.Fatal("cat ended during its delay")
	}
	closed := h.closedAt(done, eventually, "cat")
	checkCatOutput(t, h, 3, data, closed)
	h.waitClosed(version, eventually, "version")
	if at, ok := h.wroteAt(isA2("version")); !ok || at.Before(closed.Add(-5*time.Millisecond)) {
		t.Fatalf("version written at %v, before cat ended at %v", at, closed)
	}
	if f := h.m.Freezes(); len(f) != 0 {
		t.Fatalf("freezes %+v", f)
	}
}

func TestPlayWithBufferedM495DoesNotFreezeOnCFW(t *testing.T) {
	const m495 = "M495 X0Y0P1"
	h := newHarness(t, cfwOptions(fakemachine.Options{Script: map[string]fakemachine.Reply{m495: okReply(3 * time.Second)}}))
	h.waitKind(proto.FirmwareCommunity)
	h.waitClosed(h.link.Submit(1, "buffer "+m495), eventually, "buffer")
	mark := h.wire.len()
	played := time.Now()
	h.waitClosed(h.link.Submit(1, "play /sd/gcodes/a.nc"), eventually, "play")
	// Status stays fresh while the buffered M495 runs.
	for time.Since(played) < time.Second {
		if _, ok := h.cache.Get(time.Now(), 1500*time.Millisecond); !ok {
			t.Fatal("status older than 1.5 s during the buffered M495")
		}
		time.Sleep(20 * time.Millisecond)
	}
	halted := time.Now()
	h.link.Realtime(testOrigin, haltByte)
	h.waitFor(250*time.Millisecond, "halt confirmed", func() bool {
		var isRunning bool
		h.link.do(func() { isRunning = h.link.halt != nil })
		return !isRunning
	})
	t.Logf("halt confirmed %v after 0x18", time.Since(halted))
	frames, _ := h.wire.since(mark)
	var lines []string
	for _, f := range frames {
		if f.Type == frame.TypeCtrlMulti {
			lines = append(lines, string(f.Payload))
		}
	}
	if !slices.Equal(lines, []string{"play /sd/gcodes/a.nc"}) {
		t.Fatalf("link wrote A2 lines %q from play on, want only play", lines)
	}
	if f := h.m.Freezes(); len(f) != 0 {
		t.Fatalf("freezes %+v", f)
	}
}

func TestFeedOverrideDuringJobOnCFW(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{FeedBlock: 2 * time.Second}))
	h.waitKind(proto.FirmwareCommunity)
	h.m.StartJob("/sd/gcodes/a.nc")
	mark := h.wire.len()
	h.waitClosed(h.link.Submit(1, "$F S120"), eventually, "$F S120")
	time.Sleep(silence)
	frames, _ := h.wire.since(mark)
	n := 0
	for _, f := range frames {
		if f.Type == frame.TypeCtrlMulti || f.Type == frame.TypeFileStart {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("link wrote %d A2/B0 frames, want only the client's line", n)
	}
	for _, f := range h.m.Freezes() {
		if f.Cause != "$F S120" {
			t.Fatalf("freeze caused by %q, want only the client's line", f.Cause)
		}
	}
}

func TestDwellFromMDIIsLong(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{Script: map[string]fakemachine.Reply{"G4 S8": okReply(8 * time.Second)}}))
	h.waitKind(proto.FirmwareCommunity)
	dwell := h.link.Submit(1, "G4 S8")
	h.waitFor(eventually, "dwell at the fake", func() bool { return h.received(isA2("G4 S8")) == 1 })
	next := h.link.Submit(2, "G0 X1")
	time.Sleep(6 * time.Second)
	if isClosed(dwell) || h.received(isA2("G0 X1")) != 0 {
		t.Fatal("dwell timed out at the short limit and the next line went into it")
	}
	h.waitClosed(dwell, eventually, "dwell")
	h.waitClosed(next, eventually, "G0 X1")
	if n := h.warningCount("transaction timed out"); n != 0 {
		t.Fatalf("%d transactions timed out", n)
	}
	if f := h.m.Freezes(); len(f) != 0 {
		t.Fatalf("freezes %+v", f)
	}
}

func TestLinkLineWaitsForFirmwareKind(t *testing.T) {
	for _, c := range []struct {
		name   string
		fw     fakemachine.Firmware
		framed *regexp.Regexp
	}{
		{"stock", fakemachine.Stock108, regexp.MustCompile(`^\$X\necho gw\d+$`)},
		{"community", fakemachine.Community220, regexp.MustCompile(`^\$X$`)},
	} {
		t.Run(c.name+"/needs an end", func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Firmware: c.fw, StatusDelay: 300 * time.Millisecond})
			done := h.link.Submit(1, "$X")
			h.waitClosed(done, eventually, "$X")
			statuses := h.statusTimes()
			if len(statuses) < 2 {
				t.Fatalf("$X ended after %d status replies", len(statuses))
			}
			at, ok := h.wroteAt(func(f frame.Frame) bool { return f.Type == frame.TypeCtrlMulti })
			if !ok || at.Before(statuses[1]) {
				t.Fatalf("first A2 written at %v, before the second status at %v", at, statuses[1])
			}
			if n := h.received(func(f frame.Frame) bool { return f.Type == frame.TypeCtrlMulti && c.framed.Match(f.Payload) }); n != 1 {
				t.Fatalf("fake got %q, want one A2 matching %q", h.m.Received(), c.framed)
			}
		})
		t.Run(c.name+"/ok-line", func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Firmware: c.fw, StatusDelay: 300 * time.Millisecond})
			done := h.link.Submit(1, "G0 X1")
			h.waitClosed(done, eventually, "G0 X1")
			// The line needs no end, so it goes as soon as the gate allows;
			// it must not wait for the second status.
			statuses := h.statusTimes()
			at, ok := h.wroteAt(isA2("G0 X1"))
			if !ok || (len(statuses) != 0 && at.Sub(statuses[0]) > h.link.cfg.Poll) {
				t.Fatalf("G0 X1 written at %v, statuses at %v: held for the kind", at, statuses)
			}
		})
	}
}

func TestFeedOverrideEndsOnBothFirmwares(t *testing.T) {
	for _, c := range []struct {
		name string
		fw   fakemachine.Firmware
		kind proto.Firmware
		text []string
	}{
		{"stock", fakemachine.Stock108, proto.FirmwareStock, []string{"error:Invalid statement\n"}},
		{"community", fakemachine.Community220, proto.FirmwareCommunity, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Firmware: c.fw})
			h.waitKind(c.kind)
			h.waitClosed(h.link.Submit(1, "$F S100"), 100*time.Millisecond, "$F S100")
			if got := h.sink.texts(1); !slices.Equal(got, c.text) {
				t.Fatalf("requester got %q when the line ended, want %q", got, c.text)
			}
		})
	}
}

func TestCatDelayNotCutShortByOutputOnCFW(t *testing.T) {
	data := catFile(1000)
	h := newHarness(t, cfwOptions(fakemachine.Options{Files: map[string][]byte{"/sd/a.txt": data}}))
	h.waitKind(proto.FirmwareCommunity)
	done := h.link.Submit(3, "cat /sd/a.txt -d 1")
	h.waitFor(eventually, "cat at the fake", func() bool { return h.received(isA2("cat /sd/a.txt -d 1")) == 1 })
	version := h.link.Submit(4, "version")
	time.Sleep(200 * time.Millisecond)
	// The idle loop runs during the delay, so text can arrive then.
	h.m.Emit(frame.Text("Info: unrelated text\n"))
	time.Sleep(800 * time.Millisecond)
	if isClosed(done) {
		t.Fatal("cat ended during its delay after unrelated output")
	}
	closed := h.closedAt(done, eventually, "cat")
	checkCatOutput(t, h, 3, data, closed)
	h.waitClosed(version, eventually, "version")
	if at, ok := h.wroteAt(isA2("version")); !ok || at.Before(closed.Add(-5*time.Millisecond)) {
		t.Fatalf("version written at %v, before cat ended at %v", at, closed)
	}
}
