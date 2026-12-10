package itest_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/gateway"
	"github.com/V2arK/carvera-gateway/internal/itest"
	"github.com/V2arK/carvera-gateway/internal/machine"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

const (
	// eventually bounds waits for events that must happen; generous so the
	// suite stays deterministic under -race on a loaded machine.
	eventually = 10 * time.Second
	// silence is how long a test watches for something that must not happen.
	silence = 300 * time.Millisecond
	// clientPoll is how often the controller apps send `?`.
	clientPoll = 200 * time.Millisecond
	// statusWindow is how long live status is measured.
	statusWindow = 2 * time.Second
	// minStatusFrames is the fewest status frames a client may see in the
	// window: ten polls, with room for scheduling jitter.
	minStatusFrames = 8
	// maxMachinePolls is the most `?` the machine may see in the window: the
	// gateway's own 200 ms poll, never one per client.
	maxMachinePolls = 12
	configPath      = "/sd/config.txt"
	// configSize spans several 8192-byte client packets and many 128-byte
	// machine packets.
	configSize = 20000
	// keepSettle covers the gateway writing its copy of an upload to disk
	// after the machine's success text.
	keepSettle = time.Second
	// answerWithin is how soon a line queued behind a jog or config-set is
	// answered once their end is seen.
	answerWithin = time.Second
	// abortDrain is how long the fake's abort waits for its motion queue:
	// in Wait on stock and 2.2.0c, flushed without Wait on 2.3.0c.
	abortDrain = 500 * time.Millisecond
	// abortDwell is the fake's spindle-off dwell after a Community Firmware
	// abort's drain, during which a decoded line would freeze halt.
	abortDwell = 1500 * time.Millisecond
	// pendingAbortDrain keeps a 2.3.0c abort pending past the gateway's
	// re-send, which comes with the first slowPoll after the abort.
	pendingAbortDrain = 2500 * time.Millisecond
	// slowPoll spaces the gateway's status polls so that an abort sent just
	// after a poll is written before any status shows the job playing.
	slowPoll = time.Second
	// jogHold is how long a continuous jog button is held.
	jogHold = time.Second
	// quickTaps is how many quick taps precede the normal press, and
	// tapLength the time between a tap's `$J -c` and its 0x19: still a quick
	// tap, but long enough for the press to reach the link first, since a
	// release that overtakes its press refuses the next press for 1 s
	// (JogStopMemory, design.md "Realtime and priority").
	quickTaps = 3
	tapLength = 20 * time.Millisecond
	// m495Run is how long the buffered M495 blocks CFW's main loop.
	m495Run = 3 * time.Second
	// haltWithin is how soon a halt must act during the M495.
	haltWithin = 300 * time.Millisecond
	// jogStop and jogKeepAlive are the continuous-jog realtime bytes, and
	// jogEnd the text that ends a continuous jog.
	jogStop      = 0x19
	jogKeepAlive = 0x1A
	jogEnd       = "^Y"
	// The gateway's log messages the tests look for.
	txnTimeoutMessage           = "transaction timed out"
	haltConfirmedMessage        = "halt confirmed"
	abortAcceptedMessage        = "abort accepted; holding lines until it finishes"
	priorityNotConfirmedMessage = "priority line not confirmed"
	// abortedText starts the text a Community Firmware abort prints after
	// its dwell; it ends the drain.
	abortedText = "Aborted playing or paused file."
)

type harness struct {
	m    *fakemachine.Machine
	addr string
	logs *logRecorder
	// clients are the connections opened by dial.
	clients []*itest.Client
}

// logRecorder keeps the messages of the gateway's Info and higher logs.
type logRecorder struct {
	mu   sync.Mutex
	msgs []string
}

func (r *logRecorder) Enabled(_ context.Context, l slog.Level) bool { return l >= slog.LevelInfo }

func (r *logRecorder) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.msgs = append(r.msgs, rec.Message)
	return nil
}

func (r *logRecorder) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *logRecorder) WithGroup(string) slog.Handler      { return r }

func (r *logRecorder) count(msg string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, m := range r.msgs {
		if m == msg {
			n++
		}
	}
	return n
}

type firmwareCase struct {
	name string
	fw   fakemachine.Firmware
}

var communityFirmwares = []firmwareCase{{"community22", fakemachine.Community220}, {"community23", fakemachine.Community230}}

var allFirmwares = append([]firmwareCase{{"stock", fakemachine.Stock108}}, communityFirmwares...)

// forEachFirmware runs test once per modelled firmware. The fake's
// realistic receive model (the 16-byte FIFO) exists for stock only, so
// isRealistic is set for the stock run alone.
func forEachFirmware(t *testing.T, test func(t *testing.T, fw fakemachine.Firmware, isRealistic bool)) {
	for _, c := range allFirmwares {
		t.Run(c.name, func(t *testing.T) { test(t, c.fw, c.fw == fakemachine.Stock108) })
	}
}

// forCommunityFirmwares runs test once per modelled Community Firmware
// release.
func forCommunityFirmwares(t *testing.T, test func(t *testing.T, fw fakemachine.Firmware)) {
	for _, c := range communityFirmwares {
		t.Run(c.name, func(t *testing.T) { test(t, c.fw) })
	}
}

// newHarness runs gateway.Run against a fake machine, as the binary does
// against the serial port, and waits until the gateway has fresh status.
// On Community Firmware the test ends with requireNoGatewayFreeze.
func newHarness(t *testing.T, opts fakemachine.Options, tune ...func(*machine.Config)) *harness {
	t.Helper()
	m := fakemachine.New(opts)
	cfg := machine.DefaultConfig()
	// A short pacing gap keeps the transfer tests fast; with the fake's
	// realistic receive model the write gate, not the gap, keeps frames
	// from overrunning its FIFO.
	cfg.Pace = time.Millisecond
	cfg.Reopen = 100 * time.Millisecond
	for _, f := range tune {
		f(&cfg)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	open := func() (io.ReadWriteCloser, error) { return m.Port(), nil }
	stateDir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	logs := &logRecorder{}
	go func() {
		done <- gateway.Run(ctx, gateway.Config{Name: "test", Port: 2222, StateDir: stateDir, Link: cfg}, open, ln, slog.New(logs))
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("gateway.Run: %v", err)
			}
		case <-time.After(eventually):
			t.Error("gateway.Run did not return after cancel")
		}
		m.Close()
	})
	h := &harness{m: m, addr: ln.Addr().String(), logs: logs}
	if opts.Firmware != fakemachine.Stock108 {
		// Registered after the shutdown above, so it runs first, with the
		// fake's record complete.
		t.Cleanup(func() { requireNoGatewayFreeze(t, h) })
	}
	// Clients' `?` get no reply until a status is cached; two machine polls
	// mean the first one has been answered.
	h.waitFor(t, "machine polls", func() bool { return h.received(isA1('?')) >= 2 })
	return h
}

// dial connects a probed client that requireNoGatewayFreeze knows of.
func (h *harness) dial(t *testing.T) *itest.Client {
	t.Helper()
	c := dialProbed(t, h.addr)
	h.clients = append(h.clients, c)
	return c
}

// requireNoGatewayFreeze fails the test if a line the gateway wrote on its
// own was held by a CFW blocking step (design.md "Testing"): every line the
// fake held must be one a test client sent, and the fake must not have got
// it more often than clients sent it, which a gateway re-send would cause.
func requireNoGatewayFreeze(t *testing.T, h *harness) {
	t.Helper()
	sends := map[string]int{}
	for _, c := range h.clients {
		for _, line := range c.Sent() {
			sends[line]++
		}
	}
	for _, f := range h.m.Freezes() {
		n, ok := sends[f.Cause]
		if !ok {
			t.Errorf("the firmware held %q, which no client sent, with %d A1 behind it", f.Cause, f.A1)
			continue
		}
		isCause := func(r frame.Frame) bool {
			return (r.Type == frame.TypeCtrlMulti || r.Type == frame.TypeFileStart) && string(r.Payload) == f.Cause
		}
		if got := h.received(isCause); got > n {
			t.Errorf("the firmware held %q, written %d times for %d client sends", f.Cause, got, n)
		}
	}
}

func (h *harness) waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(eventually)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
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

func a1(b byte) frame.Frame { return frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{b}} }

func a2(text string) frame.Frame {
	return frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte(text)}
}

func isA1(b byte) func(frame.Frame) bool {
	return func(f frame.Frame) bool {
		return f.Type == frame.TypeCtrlSingle && len(f.Payload) == 1 && f.Payload[0] == b
	}
}

func isType(t byte) func(frame.Frame) bool {
	return func(f frame.Frame) bool { return f.Type == t }
}

func textPrefix(prefix string) func(frame.Frame) bool {
	return func(f frame.Frame) bool {
		return f.Type == frame.TypeText && strings.HasPrefix(string(f.Payload), prefix)
	}
}

// testConfig is a config.txt that spans several transfer packets.
func testConfig() []byte {
	return bytes.Repeat([]byte("sd.config_line 1\n"), configSize/len("sd.config_line 1\n"))
}

func dialProbed(t *testing.T, addr string) *itest.Client {
	t.Helper()
	c := itest.Dial(t, addr)
	if got := c.Probe(); len(got) != 0 {
		t.Fatalf("probe read %q, want silence", got)
	}
	return c
}

func TestThreeClientsSeeLiveStatus(t *testing.T) {
	forEachFirmware(t, testThreeClientsSeeLiveStatus)
}

func testThreeClientsSeeLiveStatus(t *testing.T, fw fakemachine.Firmware, isRealistic bool) {
	h := newHarness(t, fakemachine.Options{Firmware: fw, RealisticRx: isRealistic})
	clients := []*itest.Client{h.dial(t), h.dial(t), h.dial(t)}

	counts := make([]int, len(clients))
	before := h.received(isA1('?'))
	start := time.Now()
	tick := time.NewTicker(clientPoll)
	defer tick.Stop()
	for time.Since(start) < statusWindow {
		for i, c := range clients {
			c.Send(a1('?'))
			f := c.Expect(t, isType(frame.TypeStatus), clientPoll)
			if !strings.HasPrefix(string(f.Payload), "<Idle|") {
				t.Fatalf("client %d status %q", i, f.Payload)
			}
			counts[i]++
		}
		<-tick.C
	}
	polls := h.received(isA1('?')) - before

	for i, n := range counts {
		if n < minStatusFrames {
			t.Errorf("client %d saw %d status frames in %v, want at least %d", i, n, statusWindow, minStatusFrames)
		}
	}
	if polls > maxMachinePolls {
		t.Errorf("machine got %d `?` in %v, want at most %d", polls, statusWindow, maxMachinePolls)
	}
}

func TestHandoffWithoutReconnect(t *testing.T) {
	forEachFirmware(t, func(t *testing.T, fw fakemachine.Firmware, _ bool) { testHandoffWithoutReconnect(t, fw) })
}

func testHandoffWithoutReconnect(t *testing.T, fw fakemachine.Firmware) {
	h := newHarness(t, fakemachine.Options{Firmware: fw})
	laptop := h.dial(t)
	pi := h.dial(t)

	steps := []struct {
		c    *itest.Client
		line string
	}{{laptop, "G0 X1"}, {pi, "G0 X2"}, {laptop, "G0 X3"}}
	for _, s := range steps {
		s.c.Send(a2(s.line))
		s.c.Expect(t, textPrefix("ok"), eventually)
	}
	// Each ok went only to the client that sent the line.
	laptop.NoFrame(t, textPrefix("ok"), silence)
	pi.NoFrame(t, textPrefix("ok"), silence)

	var got []string
	for _, f := range h.m.Received() {
		if f.Type == frame.TypeCtrlMulti && strings.HasPrefix(string(f.Payload), "G0 ") {
			got = append(got, string(f.Payload))
		}
	}
	if want := []string{"G0 X1", "G0 X2", "G0 X3"}; strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("machine got %q, want %q", got, want)
	}

	// Both connections are still the original ones and still served.
	for _, c := range []*itest.Client{laptop, pi} {
		c.Send(a2("version"))
		c.Expect(t, textPrefix("version = "), eventually)
	}
}

func TestCommunityConnectSequence(t *testing.T) {
	forEachFirmware(t, testCommunityConnectSequence)
}

func testCommunityConnectSequence(t *testing.T, fw fakemachine.Firmware, isRealistic bool) {
	config := testConfig()
	h := newHarness(t, fakemachine.Options{Firmware: fw, Files: map[string][]byte{configPath: config}, RealisticRx: isRealistic})
	clients := []*itest.Client{h.dial(t), h.dial(t)}

	steps := []struct {
		line  string
		reply []func(frame.Frame) bool
	}{
		{"model", []func(frame.Frame) bool{textPrefix("model = ")}},
		{"version", []func(frame.Frame) bool{textPrefix("version = ")}},
		{"time", []func(frame.Frame) bool{textPrefix("time = ")}},
		{"ftype", []func(frame.Frame) bool{textPrefix("ftype = ")}},
		{"diagnose", []func(frame.Frame) bool{isType(frame.TypeDiag)}},
		{"get wcs", []func(frame.Frame) bool{textPrefix("[current WCS"), textPrefix("[G54:")}},
	}
	// The second client connects while the first is still connected, as a
	// Pi and a laptop Controller do; transfers are one at a time, so the
	// sequences run back to back.
	for i, c := range clients {
		for _, s := range steps[:2] {
			c.Send(a2(s.line))
			for _, want := range s.reply {
				c.Expect(t, want, eventually)
			}
		}
		got, err := c.Download(configPath)
		if err != nil {
			t.Fatalf("client %d download: %v", i, err)
		}
		if !bytes.Equal(got, config) {
			t.Fatalf("client %d config is %d bytes, differs from the machine's %d", i, len(got), len(config))
		}
		for _, s := range steps[2:] {
			c.Send(a2(s.line))
			for _, want := range s.reply {
				c.Expect(t, want, eventually)
			}
		}
	}
	// No reply leaked to the other client.
	for _, c := range clients {
		c.NoFrame(t, textPrefix("version = "), silence)
	}
}

// TestCommunityConnectDuringJob is the owner's report: a controller that
// connects while a job runs gets config.txt from the gateway's copy instead
// of the firmware's busy refusal.
func TestCommunityConnectDuringJob(t *testing.T) {
	forEachFirmware(t, func(t *testing.T, fw fakemachine.Firmware, _ bool) { testCommunityConnectDuringJob(t, fw) })
}

func testCommunityConnectDuringJob(t *testing.T, fw fakemachine.Firmware) {
	config := testConfig()
	h := newHarness(t, fakemachine.Options{Firmware: fw, Files: map[string][]byte{configPath: config}})
	first := h.dial(t)
	if _, err := first.Download(configPath); err != nil {
		t.Fatalf("download while idle: %v", err)
	}
	first.Send(a2("play /sd/gcodes/job.nc"))
	first.Expect(t, textPrefix("Playing /sd/gcodes/job.nc"), eventually)

	late := h.dial(t)
	for _, line := range []string{"model", "version"} {
		late.Send(a2(line))
		late.Expect(t, textPrefix(line+" = "), eventually)
	}
	got, err := late.Download(configPath)
	if err != nil {
		t.Fatalf("download during the job: %v", err)
	}
	if !bytes.Equal(got, config) {
		t.Fatalf("config during the job is %d bytes, differs from the machine's %d", len(got), len(config))
	}
	late.Send(a2("time"))
	late.Expect(t, textPrefix("time = "), eventually)
	late.NoFrame(t, textPrefix("error: Machine is busy."), silence)
	if h.m.State() != "Run" {
		t.Fatalf("machine state %s, want the job still running", h.m.State())
	}
}

// TestOtherAppOpensJobStartedElsewhere is the laptop following a job the Pi
// started: it hears which file plays and downloads it from the gateway's
// copy, without the machine being asked for it during the job.
func TestOtherAppOpensJobStartedElsewhere(t *testing.T) {
	forEachFirmware(t, testOtherAppOpensJobStartedElsewhere)
}

func testOtherAppOpensJobStartedElsewhere(t *testing.T, fw fakemachine.Firmware, isRealistic bool) {
	const jobPath = "/sd/gcodes/job.nc"
	job := bytes.Repeat([]byte("G1 X10 Y10 F500\n"), 2000)
	h := newHarness(t, fakemachine.Options{Firmware: fw, RealisticRx: isRealistic}, func(c *machine.Config) { c.SyncClients = true })
	pi := h.dial(t)
	laptop := h.dial(t)
	laptop.Send(a2("version"))
	laptop.Expect(t, textPrefix("version = "), eventually)

	if err := pi.Upload(jobPath, job); err != nil {
		t.Fatalf("upload: %v", err)
	}
	pi.Expect(t, textPrefix("Info: upload success: "+jobPath), eventually)
	// The gateway keeps its copy just after the success text.
	time.Sleep(keepSettle)
	pi.Send(a2("play " + jobPath))
	pi.Expect(t, textPrefix("Playing "+jobPath), eventually)
	laptop.Expect(t, textPrefix("Playing "+jobPath), eventually)

	got, err := laptop.Download(jobPath)
	if err != nil {
		t.Fatalf("download during the job: %v", err)
	}
	if !bytes.Equal(got, job) {
		t.Fatalf("laptop got %d bytes, differs from the %d uploaded", len(got), len(job))
	}
	if n := h.received(isDownloadB0); n != 0 {
		t.Fatalf("machine got %d download B0, want none during the job", n)
	}
	if h.m.State() != "Run" {
		t.Fatalf("machine state %s, want the job still running", h.m.State())
	}
}

// TestJogAndConfigSetOnBothFirmwares: a step jog and config-set end on
// stock's marker and on CFW's status end, so the line queued behind them is
// answered at once; on CFW no marker frame is written.
func TestJogAndConfigSetOnBothFirmwares(t *testing.T) {
	forEachFirmware(t, func(t *testing.T, fw fakemachine.Firmware, _ bool) {
		h := newHarness(t, fakemachine.Options{Firmware: fw})
		c := h.dial(t)
		c.Send(a2("$J X1 F100"))
		c.Send(a2("config-set sd a b"))
		c.Expect(t, textPrefix("sd: a has been set to b"), answerWithin)
		c.Send(a2("get wcs"))
		c.Expect(t, textPrefix("[current WCS"), answerWithin)
		c.Expect(t, textPrefix("[G54:"), answerWithin)
		if h.m.Jogs() != 1 {
			t.Fatalf("fake started %d jogs, want 1", h.m.Jogs())
		}
		if fw != fakemachine.Stock108 {
			if n := h.received(func(f frame.Frame) bool { return strings.Contains(string(f.Payload), "echo gw") }); n != 0 {
				t.Fatalf("fake got %d marker frames on CFW", n)
			}
		}
		if n := h.logs.count(txnTimeoutMessage); n != 0 {
			t.Fatalf("gateway logged %q %d times", txnTimeoutMessage, n)
		}
	})
}

// TestDownloadAfterJobOnCFW: after an abort CFW keeps P: with is_playing 0,
// which must not read as a job, so a controller connecting then gets
// config.txt from the machine, not from the gateway's copy.
func TestDownloadAfterJobOnCFW(t *testing.T) {
	forCommunityFirmwares(t, testDownloadAfterJobOnCFW)
}

func testDownloadAfterJobOnCFW(t *testing.T, fw fakemachine.Firmware) {
	config := testConfig()
	h := newHarness(t, fakemachine.Options{Firmware: fw, Files: map[string][]byte{configPath: config}, AbortDrain: abortDrain})
	pi := h.dial(t)
	pi.Send(a2("play /sd/gcodes/job.nc"))
	pi.Expect(t, textPrefix("Playing /sd/gcodes/job.nc"), eventually)
	pi.Send(a2("abort"))
	pi.Expect(t, textPrefix(abortedText), eventually)
	h.waitFor(t, "Idle after the abort", func() bool { return h.m.State() == "Idle" })

	laptop := h.dial(t)
	before := h.received(isDownloadB0)
	for _, line := range []string{"model", "version"} {
		laptop.Send(a2(line))
		laptop.Expect(t, textPrefix(line+" = "), eventually)
	}
	got, err := laptop.Download(configPath)
	if err != nil {
		t.Fatalf("download after the job: %v", err)
	}
	if !bytes.Equal(got, config) {
		t.Fatalf("config is %d bytes, differs from the machine's %d", len(got), len(config))
	}
	if n := h.received(isDownloadB0) - before; n != 1 {
		t.Fatalf("machine got %d download B0, want the download relayed once", n)
	}
	laptop.Send(a2("time"))
	laptop.Expect(t, textPrefix("time = "), eventually)
}

// TestAbortWithSecondClient: the Pi aborts a playing job, then the laptop
// presses abort and sends a line while the abort drains. The laptop's abort
// is answered without being written, its line waits for the abort's text
// (decoded during the M5 dwell it would freeze halt), and both apps see the
// text.
func TestAbortWithSecondClient(t *testing.T) {
	forCommunityFirmwares(t, testAbortWithSecondClient)
}

func testAbortWithSecondClient(t *testing.T, fw fakemachine.Firmware) {
	h := newHarness(t, fakemachine.Options{Firmware: fw, AbortDrain: abortDrain, AbortDwell: abortDwell})
	pi, laptop := h.dial(t), h.dial(t)
	askVersion(t, pi)
	askVersion(t, laptop)
	pi.Send(a2("play /sd/gcodes/job.nc"))
	pi.Expect(t, textPrefix("Playing /sd/gcodes/job.nc"), eventually)
	h.waitFor(t, "status showing the job playing", func() bool {
		pi.Send(a1('?'))
		return proto.StatusPlaying(pi.Expect(t, isType(frame.TypeStatus), clientPoll).Payload)
	})

	pi.Send(a2("abort"))
	h.waitFor(t, "abort accepted", func() bool { return h.logs.count(abortAcceptedMessage) == 1 })
	laptop.Send(a2("abort"))
	laptop.Expect(t, textPrefix("abort already in progress; halt stops at once\n"), eventually)
	versions := h.received(isLine("version"))
	laptop.Send(a2("version"))
	laptop.NoFrame(t, textPrefix("version = "), silence)
	if n := h.received(isLine("version")) - versions; n != 0 {
		t.Fatalf("machine got the laptop's version %d times while the abort drained", n)
	}

	for _, c := range []*itest.Client{pi, laptop} {
		c.Expect(t, textPrefix(abortedText), eventually)
	}
	laptop.Expect(t, textPrefix("version = "), eventually)
	if n := h.received(isLine("abort")); n != 1 {
		t.Fatalf("machine got abort %d times, want once", n)
	}
	if n := h.logs.count(priorityNotConfirmedMessage); n != 0 {
		t.Fatalf("gateway logged %q %d times", priorityNotConfirmedMessage, n)
	}
}

// TestAbortBeforeStatusShowsPlaying is an abort written before any status
// has shown the job playing, as when it is sent within one status poll of
// `play` (design.md "Known limitations"); here the machine starts the job
// just after a poll. The next status proves the abort was not taken, so the
// gateway writes it again, and Community Firmware 2.3.0c answers the repeat
// with `Abort already pending`. Every app sees that reply; it takes the
// abort without ending the drain, so the laptop's line still waits for the
// abort's text.
func TestAbortBeforeStatusShowsPlaying(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Firmware: fakemachine.Community230, AbortDrain: pendingAbortDrain, AbortDwell: abortDwell},
		func(c *machine.Config) { c.Poll = slowPoll })
	pi, laptop := h.dial(t), h.dial(t)
	askVersion(t, pi)
	askVersion(t, laptop)
	polls := h.received(isA1('?'))
	h.waitFor(t, "a fresh machine poll", func() bool { return h.received(isA1('?')) > polls })

	h.m.SetState("Run")
	h.m.SetPlaying(true)
	pi.Send(a2("abort"))
	for _, c := range []*itest.Client{pi, laptop} {
		c.Expect(t, textPrefix("Abort already pending"), eventually)
	}
	if n := h.received(isLine("abort")); n != 2 {
		t.Fatalf("machine got abort %d times, want the abort and one re-send", n)
	}
	if n := h.logs.count(abortAcceptedMessage); n != 1 {
		t.Fatalf("gateway logged %q %d times, want once", abortAcceptedMessage, n)
	}

	versions := h.received(isLine("version"))
	laptop.Send(a2("version"))
	laptop.NoFrame(t, textPrefix("version = "), silence)
	if n := h.received(isLine("version")) - versions; n != 0 {
		t.Fatalf("machine got the laptop's version %d times while the abort drained", n)
	}
	for _, c := range []*itest.Client{pi, laptop} {
		c.Expect(t, textPrefix(abortedText), eventually)
	}
	laptop.Expect(t, textPrefix("version = "), eventually)
	if n := h.received(isLine("abort")); n != 2 {
		t.Fatalf("machine got abort %d times after the drain, want 2", n)
	}
}

// TestContinuousJogThroughGateway is Community Controller's continuous jog:
// `$J -c`, then `?` and the keepalive with every status poll, then 0x19.
// Another client keeps getting status throughout.
func TestContinuousJogThroughGateway(t *testing.T) {
	forCommunityFirmwares(t, testContinuousJogThroughGateway)
}

func testContinuousJogThroughGateway(t *testing.T, fw fakemachine.Firmware) {
	h := newHarness(t, fakemachine.Options{Firmware: fw})
	jogger := h.dial(t)
	watcher := h.dial(t)
	askVersion(t, jogger)
	jogger.Send(a2("$J -c X1 F1000"))
	h.waitFor(t, "jog at the fake", func() bool { return h.m.Jogs() == 1 })
	tick := time.NewTicker(clientPoll)
	defer tick.Stop()
	for start := time.Now(); time.Since(start) < jogHold; <-tick.C {
		jogger.Send(a1('?'))
		jogger.Send(a1(jogKeepAlive))
		watcher.Send(a1('?'))
		watcher.Expect(t, isType(frame.TypeStatus), clientPoll)
	}
	jogger.Send(a1(jogStop))
	jogger.Expect(t, textPrefix(jogEnd), eventually)
	if how, _ := h.m.LastJogEnd(); how != "stop" {
		t.Fatalf("jog ended by %q, want the stop byte", how)
	}
	watcher.Send(a1('?'))
	watcher.Expect(t, isType(frame.TypeStatus), clientPoll)
}

// TestJobStartWithBufferedM495 is a job started with "go to path origin" and
// "margin": the buffered M495 blocks CFW's main loop when `play` runs it, and
// the gateway must not write a line of its own into it, so status stays
// fresh and a halt acts at once.
func TestJobStartWithBufferedM495(t *testing.T) {
	forCommunityFirmwares(t, testJobStartWithBufferedM495)
}

func testJobStartWithBufferedM495(t *testing.T, fw fakemachine.Firmware) {
	const m495 = "M495 X0Y0P1"
	h := newHarness(t, fakemachine.Options{
		Firmware: fw,
		Script:   map[string]fakemachine.Reply{m495: {Delay: m495Run, Frames: []frame.Frame{frame.Text("ok\r\n")}}},
	})
	pi := h.dial(t)
	laptop := h.dial(t)
	pi.Send(a2("buffer " + m495))
	pi.Expect(t, textPrefix("Command buffered: "+m495), eventually)
	pi.Send(a2("play /sd/gcodes/job.nc"))
	pi.Expect(t, textPrefix("Playing /sd/gcodes/job.nc"), eventually)
	tick := time.NewTicker(clientPoll)
	defer tick.Stop()
	// The server answers `?` only from status younger than 1.5 s.
	for start := time.Now(); time.Since(start) < statusWindow; <-tick.C {
		for _, c := range []*itest.Client{pi, laptop} {
			c.Send(a1('?'))
			c.Expect(t, isType(frame.TypeStatus), clientPoll)
		}
	}
	halted := time.Now()
	laptop.Send(a1(haltByte))
	laptop.Expect(t, textPrefix("ERROR: Abort during cycle"), haltWithin)
	h.waitFor(t, "halt confirmed", func() bool { return h.logs.count(haltConfirmedMessage) == 1 })
	if d := time.Since(halted); d > haltWithin {
		t.Fatalf("halt confirmed %v after 0x18, want within %v", d, haltWithin)
	}
	if n := h.m.FrozenA1(); n != 0 {
		t.Fatalf("%d A1 frames waited behind held lines", n)
	}
}

// TestLimitRecoveryEndToEnd: after a hard limit and `$X` the machine shows
// Home while the axis rests on the switch; a jog off it must go through.
func TestLimitRecoveryEndToEnd(t *testing.T) {
	forEachFirmware(t, func(t *testing.T, fw fakemachine.Firmware, _ bool) {
		h := newHarness(t, fakemachine.Options{Firmware: fw})
		c := h.dial(t)
		// A client gets no broadcast before its first frame.
		askVersion(t, c)
		h.m.TripLimit('X')
		c.Expect(t, func(f frame.Frame) bool {
			return f.Type == frame.TypeText && strings.Contains(string(f.Payload), "Hard limit +X")
		}, eventually)
		c.Send(a2("$X"))
		c.Expect(t, textPrefix("[Caution: Unlocked]"), eventually)
		h.waitFor(t, "Home on the latched limit", func() bool { return h.m.State() == "Home" })
		c.Send(a2("$J X-1 F100"))
		h.waitFor(t, "Idle off the switch", func() bool { return h.m.State() == "Idle" })
		h.waitFor(t, "Idle status at the client", func() bool {
			c.Send(a1('?'))
			return strings.HasPrefix(string(c.Expect(t, isType(frame.TypeStatus), clientPoll).Payload), "<Idle|")
		})
	})
}

// TestLinesRefusedWhileUploadDecompresses: after an .lz upload's B4 the
// firmware decompresses and runs (stock) or reads (Community Firmware) no
// line until it ends, so a second app's line is refused with the reason and
// never reaches the machine; after the success text it runs.
func TestLinesRefusedWhileUploadDecompresses(t *testing.T) {
	forEachFirmware(t, func(t *testing.T, fw fakemachine.Firmware, isRealistic bool) {
		h := newHarness(t, fakemachine.Options{Firmware: fw, RealisticRx: isRealistic, DecompressTime: 2 * time.Second})
		uploader, other := h.dial(t), h.dial(t)
		askVersion(t, uploader)
		askVersion(t, other)
		if err := uploader.Upload("/sd/gcodes/a.nc.lz", []byte("not really QuickLZ")); err != nil {
			t.Fatalf("Upload: %v", err)
		}
		other.Send(a2("M851"))
		other.Expect(t, textPrefix("error: Machine is busy. (upload decompressing)\r\n"), eventually)
		uploader.Expect(t, textPrefix("Info: upload success: /sd/gcodes/a.nc."), eventually)
		isM851 := func(f frame.Frame) bool {
			return f.Type == frame.TypeCtrlMulti && strings.HasPrefix(string(f.Payload), "M851")
		}
		if n := h.received(isM851); n != 0 {
			t.Fatalf("machine received M851 %d times during the decompression", n)
		}
		// The success text ends the state before the uploader can see it.
		other.Send(a2("M851"))
		other.Expect(t, textPrefix("ok"), eventually)
		if n := h.received(isM851); n != 1 {
			t.Fatalf("machine received M851 %d times, want the one after the decompression", n)
		}
	})
}

// TestBatchUploadAfterDecompression: Community Controller 2.3.0 sends a
// batch's next .lz upload about 0.1 s after the last one's success text,
// while the status is still stale from the polls paused for the upload and
// its decompression. The next upload waits for a fresh status and goes
// through; a refusal stops the batch.
func TestBatchUploadAfterDecompression(t *testing.T) {
	forEachFirmware(t, func(t *testing.T, fw fakemachine.Firmware, isRealistic bool) {
		h := newHarness(t, fakemachine.Options{Firmware: fw, RealisticRx: isRealistic, DecompressTime: 2 * time.Second})
		c := h.dial(t)
		askVersion(t, c)
		for i, after := range []time.Duration{-1, 0, 100 * time.Millisecond, 250 * time.Millisecond} {
			if after > 0 {
				time.Sleep(after)
			}
			path := fmt.Sprintf("/sd/gcodes/batch%d.nc.lz", i)
			if err := c.Upload(path, []byte("not really QuickLZ")); err != nil {
				t.Fatalf("upload %d (%v after the last success text): %v", i, after, err)
			}
			c.Expect(t, textPrefix("Info: upload success: "+strings.TrimSuffix(path, ".lz")), eventually)
		}
		// The gateway keeps its copy of the last upload just after the
		// success text, inside the test's state dir.
		time.Sleep(keepSettle)
	})
}

// TestQuickTapThenJog: Community Controller sends no new `$J -c` until it
// gets ^Y for the last one, so every tap the gateway refuses or removes
// must still end with ^Y, or the jog button stays dead.
func TestQuickTapThenJog(t *testing.T) {
	forCommunityFirmwares(t, testQuickTapThenJog)
}

func testQuickTapThenJog(t *testing.T, fw fakemachine.Firmware) {
	h := newHarness(t, fakemachine.Options{Firmware: fw})
	c := h.dial(t)
	askVersion(t, c)
	button := c.ContinuousJog()
	for i := range quickTaps {
		if !button.Press("$J -c X1 F1000") {
			t.Fatalf("tap %d not sent: the previous tap got no ^Y", i)
		}
		time.Sleep(tapLength)
		button.Release()
		h.waitFor(t, "^Y for the tap", button.IsCleared)
	}
	jogs := h.m.Jogs()
	if !button.Press("$J -c X-1 F1000") {
		t.Fatal("the press after the taps was not sent")
	}
	tick := time.NewTicker(clientPoll)
	defer tick.Stop()
	for start := time.Now(); time.Since(start) < jogHold; <-tick.C {
		button.Poll()
	}
	if n := h.m.Jogs() - jogs; n != 1 {
		t.Fatalf("the press started %d jogs, want 1", n)
	}
	button.Release()
	h.waitFor(t, "^Y for the press", button.IsCleared)
	if how, _ := h.m.LastJogEnd(); how != "stop" {
		t.Fatalf("the press ended by %q, want the stop byte", how)
	}
}

// askVersion is the start of a controller's connect sequence. Its answer
// also means the A2 hold after the gateway's port open has ended, which a
// continuous jog would otherwise spend its 400 ms queue limit in.
func askVersion(t *testing.T, c *itest.Client) {
	t.Helper()
	c.Send(a2("version"))
	c.Expect(t, textPrefix("version = "), eventually)
}

// isLine matches an A2 carrying exactly line.
func isLine(line string) func(frame.Frame) bool {
	return func(f frame.Frame) bool { return f.Type == frame.TypeCtrlMulti && string(f.Payload) == line }
}

func isDownloadB0(f frame.Frame) bool {
	return f.Type == frame.TypeFileStart && strings.HasPrefix(string(f.Payload), "download ")
}
