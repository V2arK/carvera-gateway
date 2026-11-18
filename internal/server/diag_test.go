package server

import (
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/itest"
	"github.com/V2arK/carvera-gateway/internal/machine"
)

func isDiag(part string) func(frame.Frame) bool {
	return func(f frame.Frame) bool {
		return f.Type == frame.TypeDiag && strings.Contains(string(f.Payload), part)
	}
}

func TestSyncClientsPushesSwitchChangeToOtherApp(t *testing.T) {
	h := newHarnessConfig(t, fakemachine.Options{RealisticRx: true}, clientWriteTimeout,
		func(c *machine.Config) { c.SyncClients = true })
	probe := itest.Dial(t, h.addr)
	a := h.dial()
	b := h.dial()
	// Each app reads the state when it connects.
	for _, c := range []*itest.Client{a, b} {
		c.Send(a2("diagnose"))
		c.Expect(t, isDiag("|L:0,"), eventually)
	}
	time.Sleep(silence)
	reads := h.m.Diagnoses()
	start := time.Now()
	a.Send(a2("M821"))
	a.Expect(t, textPrefix("ok"), eventually)
	b.Expect(t, isDiag("|L:1,"), time.Second-time.Since(start))
	a.Expect(t, isDiag("|L:1,"), eventually)
	time.Sleep(silence)
	if n := h.m.Diagnoses() - reads; n != 1 {
		t.Fatalf("machine got %d diagnose reads for one switch change, want 1", n)
	}
	// A connection that never sent a valid frame gets nothing.
	probe.NoFrame(t, func(frame.Frame) bool { return true }, silence)
}

func TestClientDiagnoseSharesOneRead(t *testing.T) {
	h := newHarness(t, fakemachine.Options{RealisticRx: true})
	clients := []*itest.Client{h.dial(), h.dial(), h.dial()}
	for _, c := range clients {
		c.Send(a2("diagnose"))
	}
	// A second request while the first is pending is dropped.
	clients[0].Send(a2("diagnose\n"))
	for _, c := range clients {
		c.Expect(t, isDiag("{S:"), eventually)
	}
	for _, c := range clients {
		c.NoFrame(t, isDiag(""), silence)
	}
	if n := h.m.Diagnoses(); n != 1 {
		t.Fatalf("machine got %d diagnose reads for three clients, want 1", n)
	}
}
