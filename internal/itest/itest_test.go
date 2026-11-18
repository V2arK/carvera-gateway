package itest_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/gateway"
	"github.com/V2arK/carvera-gateway/internal/itest"
	"github.com/V2arK/carvera-gateway/internal/machine"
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
)

type harness struct {
	m    *fakemachine.Machine
	addr string
}

// newHarness runs gateway.Run against a fake machine, as the binary does
// against the serial port, and waits until the gateway has fresh status.
func newHarness(t *testing.T, opts fakemachine.Options) *harness {
	t.Helper()
	m := fakemachine.New(opts)
	cfg := machine.DefaultConfig()
	// A short pacing gap keeps the transfer tests fast; with the fake's
	// realistic receive model the write gate, not the gap, keeps frames
	// from overrunning its FIFO.
	cfg.Pace = time.Millisecond
	cfg.Reopen = 100 * time.Millisecond
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	open := func() (io.ReadWriteCloser, error) { return m.Port(), nil }
	stateDir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- gateway.Run(ctx, gateway.Config{Name: "test", Port: 2222, StateDir: stateDir, Link: cfg}, open, ln, slog.New(slog.DiscardHandler))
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
	h := &harness{m: m, addr: ln.Addr().String()}
	// Clients' `?` get no reply until a status is cached; two machine polls
	// mean the first one has been answered.
	h.waitFor(t, "machine polls", func() bool { return h.received(isA1('?')) >= 2 })
	return h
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

func dialProbed(t *testing.T, addr string) *itest.Client {
	t.Helper()
	c := itest.Dial(t, addr)
	if got := c.Probe(); len(got) != 0 {
		t.Fatalf("probe read %q, want silence", got)
	}
	return c
}

func TestThreeClientsSeeLiveStatus(t *testing.T) {
	h := newHarness(t, fakemachine.Options{RealisticRx: true})
	clients := []*itest.Client{dialProbed(t, h.addr), dialProbed(t, h.addr), dialProbed(t, h.addr)}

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
	h := newHarness(t, fakemachine.Options{})
	laptop := dialProbed(t, h.addr)
	pi := dialProbed(t, h.addr)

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
	config := bytes.Repeat([]byte("sd.config_line 1\n"), configSize/len("sd.config_line 1\n"))
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{configPath: config}, RealisticRx: true})
	clients := []*itest.Client{dialProbed(t, h.addr), dialProbed(t, h.addr)}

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
	config := bytes.Repeat([]byte("sd.config_line 1\n"), configSize/len("sd.config_line 1\n"))
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{configPath: config}})
	first := dialProbed(t, h.addr)
	if _, err := first.Download(configPath); err != nil {
		t.Fatalf("download while idle: %v", err)
	}
	first.Send(a2("play /sd/gcodes/job.nc"))
	first.Expect(t, textPrefix("Playing /sd/gcodes/job.nc"), eventually)

	late := dialProbed(t, h.addr)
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
