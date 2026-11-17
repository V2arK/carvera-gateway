package machine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/status"
)

const (
	// eventually bounds waits for events that must happen; generous so the
	// suite stays deterministic under -race on a loaded machine.
	eventually = 5 * time.Second
	// silence is how long a test watches for something that must not happen.
	silence = 300 * time.Millisecond
)

// record is one frame (or raw run) the link handed to the Sink.
type record struct {
	client    uint64
	broadcast bool
	f         frame.Frame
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
	s.recs = append(s.recs, record{client: clientID, f: decodeWire(wire)})
}

func (s *recSink) Broadcast(wire []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recs = append(s.recs, record{broadcast: true, f: decodeWire(wire)})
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
}

func (w *wireLog) add(p []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, it := range frame.NewScanner(frame.MaxClientLen, false).Feed(p) {
		if it.Frame != nil {
			w.frames = append(w.frames, *it.Frame)
		}
	}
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

type recordingPort struct {
	io.ReadWriteCloser
	log *wireLog
}

func (p *recordingPort) Write(b []byte) (int, error) {
	p.log.add(b)
	return p.ReadWriteCloser.Write(b)
}

type harness struct {
	t     *testing.T
	m     *fakemachine.Machine
	link  *Link
	cache *status.Cache
	sink  *recSink
	wire  *wireLog

	mu      sync.Mutex
	plugged bool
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
	for _, f := range tune {
		f(&cfg)
	}
	h.link = New(h.open, cfg, h.cache, nil, slog.New(slog.DiscardHandler))
	h.link.SetSink(h.sink)
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- h.link.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-runDone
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
	return &recordingPort{ReadWriteCloser: h.m.Port(), log: h.wire}, nil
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
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": okReply(time.Second)}})
	done := h.link.Submit(1, "$H")
	for range 2 {
		time.Sleep(400 * time.Millisecond)
		if _, ok := h.cache.Get(time.Now(), 300*time.Millisecond); !ok {
			t.Fatal("no status younger than 300 ms while $H runs")
		}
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
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{
		"G1 X1": {Frames: []frame.Frame{frame.Text("error:Soft limit\n")}},
		"G1 X2": {Frames: []frame.Frame{frame.Text("error:Soft limit\n"), frame.Text("Entering Alarm/Halt state\n")}},
	}}, func(c *Config) { c.Poll = 20 * time.Millisecond })

	start := time.Now()
	h.waitClosed(h.link.Submit(1, "G1 X1"), time.Second, "error without halt text")
	if took := time.Since(start); took < 140*time.Millisecond {
		t.Fatalf("error transaction ended after %v, before the 150 ms quiet", took)
	}
	if n := h.sink.count(deliveredText(1, "error:Soft limit")); n != 1 {
		t.Fatalf("requester got %d error lines, want 1", n)
	}

	start = time.Now()
	h.waitClosed(h.link.Submit(1, "G1 X2"), time.Second, "error with halt text")
	if took := time.Since(start); took >= 140*time.Millisecond {
		t.Fatalf("halt text did not end the transaction at once (%v)", took)
	}
}

func TestLinkRealtimeBypassesQueue(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": okReply(500 * time.Millisecond)}})
	homing := h.link.Submit(1, "$H")
	queued := h.link.Submit(1, "version")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	h.link.Realtime('!')
	h.waitFor(300*time.Millisecond, "feed hold at the fake", func() bool { return h.received(isA1('!')) == 1 })
	if isClosed(homing) || h.received(isA2("version")) != 0 {
		t.Fatal("feed hold waited for the queue")
	}
	h.waitClosed(queued, eventually, "queued version")
}

func TestLinkPriorityBypassesQueue(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": okReply(300 * time.Millisecond)}})
	homing := h.link.Submit(1, "$H")
	h.link.Submit(1, "version")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	h.link.Priority("abort")
	h.waitFor(300*time.Millisecond, "abort at the fake", func() bool { return h.received(isA2("abort")) == 1 })
	if isClosed(homing) || h.received(isA2("version")) != 0 {
		t.Fatal("abort waited for the queue")
	}
	h.waitFor(eventually, "abort reply broadcast", func() bool {
		return h.sink.count(broadcastText("Not currently playing")) == 1
	})
	if n := h.sink.count(func(r record) bool { return !r.broadcast && textIs("Not currently playing")(r) }); n != 0 {
		t.Fatal("abort reply was delivered to one client")
	}
}

func TestLinkPriorityResend(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	isAbort := isA2("abort")
	h.m.DropNext(isAbort, 1)
	h.link.Priority("abort")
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
	h := newHarness(t, fakemachine.Options{})
	isSuspend := isA2("suspend")
	h.m.DropNext(isSuspend, 10)
	h.link.Priority("suspend")
	h.waitFor(eventually, "first suspend", func() bool { return h.wire.count(isSuspend) == 1 })
	h.waitClosed(h.link.Submit(1, "play /sd/gcodes/a.nc"), eventually, "play")
	time.Sleep(1200 * time.Millisecond)
	if n := h.wire.count(isSuspend); n != 1 {
		t.Fatalf("link wrote suspend %d times after play, want 1", n)
	}
}

func TestLinkHaltConfirmResends(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	isHalt := isA1(0x18)
	h.m.DropNext(isHalt, 1)
	h.link.Realtime(0x18)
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
	h.link.Realtime(0x18)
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
	h.link.Realtime(0x18)
	h.link.Realtime(0x18)
	h.waitFor(eventually, "repeated halt re-sends", func() bool { return h.wire.count(isHalt) >= 3 })
	if _, err := h.link.Open(context.Background(), 1); !errors.Is(err, ErrBusy) {
		t.Fatalf("Open during halt loop: %v, want ErrBusy", err)
	}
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
	h.waitClosed(done, 500*time.Millisecond, "$H after unplug")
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
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": okReply(400 * time.Millisecond)}})
	homing := h.link.Submit(1, "$H")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	version := h.link.Submit(2, "version")
	model := h.link.Submit(2, "model")
	h.link.Forget(2)
	h.waitClosed(version, 100*time.Millisecond, "forgotten version")
	h.waitClosed(model, 100*time.Millisecond, "forgotten model")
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
	if _, err := h.link.Open(ctx, 2); !errors.Is(err, ErrBusy) {
		t.Fatalf("second Open: %v, want ErrBusy", err)
	}
	if took := time.Since(start); took > 100*time.Millisecond {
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
	if _, err := h.link.Open(context.Background(), 2); !errors.Is(err, ErrBusy) {
		t.Fatalf("Open during $H: %v, want ErrBusy", err)
	}
	if took := time.Since(start); took > 100*time.Millisecond {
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
	h.waitFor(eventually, "B5 at the fake", func() bool { return h.received(isCancel) == 1 })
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
	h.link.Realtime(0x18)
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
	if n := h.wire.count(isCancel); n != 1 {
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
	h.link.FollowUp(4, 300*time.Millisecond)
	h.m.Emit(frame.Text("Info: upload success: /sd/a.nc.\r\n"))
	h.waitFor(eventually, "follow-up delivery", func() bool {
		return h.sink.count(deliveredText(4, "Info: upload success")) == 1
	})
	if n := h.sink.count(textIs("Info: upload success")); n != 1 {
		t.Fatalf("follow-up text reached the sink %d times, want 1", n)
	}

	time.Sleep(400 * time.Millisecond)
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
