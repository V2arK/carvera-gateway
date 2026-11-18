package fakemachine

import (
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

const defaultDiagnose = "{S:0,0|L:0,0|V:0,0|F:0,0|G:0,0,0,0,0|T:0|C:0|E:0,0,0,0,0,0,0,0|P:0,0|I:0|RSSI:-60}\n"

// diagnose asks for the 82 reply and returns its payload.
func (h *host) diagnose() string {
	h.t.Helper()
	h.cmd("diagnose")
	f := h.next()
	if f.Type != frame.TypeDiag {
		h.t.Fatalf("got %02X %q, want an 82 frame", f.Type, f.Payload)
	}
	return string(f.Payload)
}

func TestFakeDiagnoseRendersDefaultState(t *testing.T) {
	_, h := newMachine(t, Options{})
	if got := h.diagnose(); got != defaultDiagnose {
		t.Fatalf("diagnose = %q, want %q", got, defaultDiagnose)
	}
}

func TestFakeSwitchWordsChangeDiagnose(t *testing.T) {
	cases := []struct {
		line, field string
	}{
		{"M821", "|L:1,0|"},
		{"M822", "|L:0,0|"},
		{"M801", "|V:1,0|"},
		{"M802", "|V:0,0|"},
		{"M811", "|F:1,0|"},
		{"M812", "|F:0,0|"},
		{"M831", "|T:1|"},
		{"M832", "|T:0|"},
		{"M841", "|C:1|"},
		{"M842", "|C:0|"},
		{"M851", "|G:0,0,0,1,0|"},
		{"M852", "|G:0,0,0,0,0|"},
		{"M3 S8000", "{S:1,8000|"},
		{"S12000", "{S:1,12000|"},
		{"M5", "{S:0,12000|"},
		{"G0 X1 M821", "|L:1,0|"},
	}
	_, h := newMachine(t, Options{})
	for _, c := range cases {
		h.cmd(c.line)
		h.expect(frame.TypeText, "ok\r\n")
		if got := h.diagnose(); !strings.Contains(got, c.field) {
			t.Fatalf("after %q diagnose = %q, want it to contain %q", c.line, got, c.field)
		}
	}
}

func TestFakeSetDiagIsSpontaneousChange(t *testing.T) {
	m, h := newMachine(t, Options{})
	m.SetDiag("E", "1,0,0,0,0,0,0,0")
	m.SetDiag("RSSI", "-51")
	got := h.diagnose()
	for _, want := range []string{"|E:1,0,0,0,0,0,0,0|", "|RSSI:-51}"} {
		if !strings.Contains(got, want) {
			t.Fatalf("diagnose = %q, want it to contain %q", got, want)
		}
	}
	if m.Diag("E") != "1,0,0,0,0,0,0,0" {
		t.Fatalf("Diag(E) = %q", m.Diag("E"))
	}
}

func TestFakeCountsDiagnoseReads(t *testing.T) {
	m, h := newMachine(t, Options{})
	for range 3 {
		h.diagnose()
	}
	h.cmd("version")
	h.expect(frame.TypeText, "version = 1.0.8\n")
	if n := m.Diagnoses(); n != 3 {
		t.Fatalf("Diagnoses() = %d, want 3", n)
	}
}

func TestFakePlayingStatusCarriesP(t *testing.T) {
	m, h := newMachine(t, Options{})
	m.SetPlaying(true)
	h.rt('?')
	f := h.next()
	if f.Type != frame.TypeStatus || !strings.Contains(string(f.Payload), "|P:") {
		t.Fatalf("status while playing = %q, want a P: field", f.Payload)
	}
	m.SetPlaying(false)
	h.rt('?')
	h.expect(frame.TypeStatus, idleStatus)
}

func TestFakeHoldConsoleDefersLinesButAnswersStatus(t *testing.T) {
	const hold = 400 * time.Millisecond
	m, h := newMachine(t, Options{RealisticRx: true})
	start := time.Now()
	m.HoldConsole(hold)
	h.cmd("version")
	time.Sleep(20 * time.Millisecond)
	h.rt('?')
	h.expect(frame.TypeStatus, idleStatus)
	if el := time.Since(start); el >= hold {
		t.Fatalf("status answered after %v, want during the %v hold", el, hold)
	}
	h.expect(frame.TypeText, "version = 1.0.8\n")
	if el := time.Since(start); el < hold {
		t.Fatalf("line ran after %v, before the %v hold ended", el, hold)
	}
}

func TestFakeHoldConsoleFillsRing(t *testing.T) {
	m, h := newMachine(t, Options{RealisticRx: true})
	m.HoldConsole(time.Hour)
	// "diagnose\n" takes 9 of the ring's 255 bytes, so 28 fit.
	const fit = consoleRingCapacity / len("diagnose\n")
	for range fit + 2 {
		h.cmd("diagnose")
		time.Sleep(5 * time.Millisecond)
	}
	h.cmd("abort")
	time.Sleep(20 * time.Millisecond)
	if n := m.Diagnoses(); n != fit {
		t.Fatalf("ring took %d diagnose lines, want %d", n, fit)
	}
	if n := m.ConsoleDropped(); n != 3 {
		t.Fatalf("ring dropped %d lines, want 3 (two diagnose and the abort)", n)
	}
}
