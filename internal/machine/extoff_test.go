package machine

import (
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

// extOnDuty is the fake's EXT duty after M851.
const extOnDuty = 100

// withExtOff turns Config.StockHaltExtOff on.
func withExtOff(c *Config) { c.StockHaltExtOff = true }

// isLine matches the A2 frame of line, alone or with stock's end marker.
func isLine(line string) func(frame.Frame) bool {
	return func(f frame.Frame) bool {
		p := string(f.Payload)
		return f.Type == frame.TypeCtrlMulti && (p == line || strings.HasPrefix(p, line+"\n"))
	}
}

var isExtOffLine = isLine(extOffLine)

// extOffLines counts the gateway's `switch extendout off` lines on the wire.
func (h *harness) extOffLines() int { return h.wire.count(isExtOffLine) }

// switchOnExt turns the fake's EXT on through a client line.
func (h *harness) switchOnExt() {
	h.t.Helper()
	h.waitClosed(h.link.Submit(9, "M851"), eventually, "M851")
	if d := h.m.ExtOutDuty(); d != extOnDuty {
		h.t.Fatalf("EXT duty after M851 = %d, want %d", d, extOnDuty)
	}
}

// wantNoExtReply checks that no client got the `switch` command's text.
func (h *harness) wantNoExtReply() {
	h.t.Helper()
	if n := h.sink.count(textIs("switch extendout")); n != 0 {
		h.t.Fatalf("clients got the switch reply %d times, want 0", n)
	}
}

// wireIndex returns the position of the first written frame that matches.
func (h *harness) wireIndex(match func(frame.Frame) bool) int {
	frames, _ := h.wire.since(0)
	for i, f := range frames {
		if match(f) {
			return i
		}
	}
	return -1
}

func TestStockHaltExtOffFlagOff(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.waitKind(proto.FirmwareStock)
	h.switchOnExt()
	h.link.Realtime(testOrigin, haltByte)
	h.waitHaltConfirmed()
	time.Sleep(silence)
	if n := h.extOffLines(); n != 0 {
		t.Fatalf("link wrote %q %d times with the flag off, want 0", extOffLine, n)
	}
	if d := h.m.ExtOutDuty(); d != extOnDuty {
		t.Fatalf("EXT duty after a stock halt = %d, want %d (the halt keeps it)", d, extOnDuty)
	}
}

func TestStockHaltExtOffBeforeQueuedUnlock(t *testing.T) {
	const slowLine = "slow"
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{slowLine: okReply(200 * time.Millisecond)}}, withExtOff)
	h.waitKind(proto.FirmwareStock)
	h.switchOnExt()
	slow := h.link.Submit(1, slowLine)
	h.waitFor(eventually, "slow line written", func() bool { return h.wire.count(isLine(slowLine)) == 1 })
	// Queued before the halt, so the unlock does not end the halt loop:
	// do runs after the Submit, and the halt is posted after do.
	unlock := h.link.Submit(2, "$X")
	h.link.do(func() {})
	h.link.Realtime(testOrigin, haltByte)
	h.waitHaltConfirmed()
	h.waitClosed(slow, eventually, "slow line")
	h.waitClosed(unlock, eventually, "$X")
	time.Sleep(silence)
	if n := h.extOffLines(); n != 1 {
		t.Fatalf("link wrote %q %d times, want 1", extOffLine, n)
	}
	ext, x := h.wireIndex(isExtOffLine), h.wireIndex(isLine("$X"))
	if ext < 0 || x < 0 || ext > x {
		t.Fatalf("%q written at %d and $X at %d, want the EXT line first", extOffLine, ext, x)
	}
	if d := h.m.ExtOutDuty(); d != 0 {
		t.Fatalf("EXT duty = %d, want 0", d)
	}
	h.wantNoExtReply()
	if n := h.sink.count(deliveredText(2, "[Caution: Unlocked]")); n != 1 {
		t.Fatalf("$X requester got its reply %d times, want 1; texts %q", n, h.sink.texts(2))
	}
}

func TestStockHaltExtOffNotOnCFW(t *testing.T) {
	for _, fw := range []fakemachine.Firmware{fakemachine.Community220, fakemachine.Community230} {
		h := newHarness(t, fakemachine.Options{Firmware: fw}, withExtOff)
		h.waitKind(proto.FirmwareCommunity)
		h.link.Realtime(testOrigin, haltByte)
		h.waitHaltConfirmed()
		h.m.TripLimit('X')
		h.waitState(alarmState)
		time.Sleep(silence)
		if n := h.extOffLines(); n != 0 {
			t.Fatalf("link wrote %q %d times on Community Firmware, want 0", extOffLine, n)
		}
	}
}

func TestStockHaltExtOffOnLimitAlarm(t *testing.T) {
	h := newHarness(t, fakemachine.Options{}, withExtOff)
	h.waitKind(proto.FirmwareStock)
	h.switchOnExt()
	h.m.TripLimit('X')
	h.waitFor(eventually, "EXT line", func() bool { return h.extOffLines() == 1 })
	h.waitFor(eventually, "EXT off", func() bool { return h.m.ExtOutDuty() == 0 })
	time.Sleep(silence)
	if n := h.extOffLines(); n != 1 {
		t.Fatalf("link wrote %q %d times, want 1", extOffLine, n)
	}
	h.wantNoExtReply()
}

func TestStockHaltExtOffOncePerEpisode(t *testing.T) {
	h := newHarness(t, fakemachine.Options{}, withExtOff)
	h.waitKind(proto.FirmwareStock)
	h.link.Realtime(testOrigin, haltByte)
	h.waitFor(eventually, "EXT line", func() bool { return h.extOffLines() == 1 })
	h.link.Realtime(testOrigin, haltByte)
	h.waitFor(eventually, "second halt written", func() bool { return h.wire.count(isA1(haltByte)) >= 2 })
	h.waitHaltConfirmed()
	h.m.TripLimit('Y')
	time.Sleep(silence)
	if n := h.extOffLines(); n != 1 {
		t.Fatalf("link wrote %q %d times within one halt episode, want 1", extOffLine, n)
	}
	// The unlock ends the episode; the next halt starts another.
	h.waitClosed(h.link.Submit(2, "$X"), eventually, "$X")
	h.waitState("Home")
	h.waitClosed(h.link.Submit(2, "$H"), eventually, "$H")
	h.waitState("Idle")
	h.link.Realtime(testOrigin, haltByte)
	h.waitFor(eventually, "EXT line of the next episode", func() bool { return h.extOffLines() == 2 })
}

func TestStockHaltExtOffDeferredWhileKindUnknown(t *testing.T) {
	h := newHarness(t, fakemachine.Options{}, withExtOff)
	// No status reaches the link, so the kind stays unknown; the halt text
	// confirms the halt.
	h.dropInbound(isStatusFrame)
	h.link.Realtime(testOrigin, haltByte)
	h.waitHaltConfirmed()
	time.Sleep(silence)
	if k := h.firmware(); k != proto.FirmwareUnknown {
		t.Fatalf("kind %v, want unknown", k)
	}
	if n := h.extOffLines(); n != 0 {
		t.Fatalf("link wrote %q %d times while the kind is unknown, want 0", extOffLine, n)
	}
	h.dropInbound(nil)
	h.waitKind(proto.FirmwareStock)
	h.waitFor(eventually, "EXT line once stock", func() bool { return h.extOffLines() == 1 })
	time.Sleep(silence)
	if n := h.extOffLines(); n != 1 {
		t.Fatalf("link wrote %q %d times, want 1", extOffLine, n)
	}
}

func TestStockHaltExtOffDeferredWhileDecompressing(t *testing.T) {
	h := newDecompressHarness(t, firmwareCase{"stock", fakemachine.Stock108, proto.FirmwareStock}, fakemachine.Options{}, withExtOff)
	h.m.Emit(frame.Text("#Info: decompart = 11\r\n"))
	h.waitFor(eventually, "state started by text", h.link.Decompressing)
	h.link.Realtime(testOrigin, haltByte)
	h.waitHaltConfirmed()
	time.Sleep(silence)
	if n := h.extOffLines(); n != 0 {
		t.Fatalf("link wrote %q %d times during the decompression, want 0", extOffLine, n)
	}
	h.m.Emit(frame.Text(successPrefix + "/sd/gcodes/a.nc.\r\n"))
	h.waitDecompressEnd(eventually)
	h.waitFor(eventually, "EXT line after the decompression", func() bool { return h.extOffLines() == 1 })
	time.Sleep(silence)
	if n := h.extOffLines(); n != 1 {
		t.Fatalf("link wrote %q %d times, want 1", extOffLine, n)
	}
}

func TestStockHaltExtOffLateReplyDropped(t *testing.T) {
	const late = 1200 * time.Millisecond
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{
		extOffLine: {Delay: late, Frames: []frame.Frame{frame.Text("switch extendout set to: off\n")}},
	}}, withExtOff)
	h.waitKind(proto.FirmwareStock)
	h.link.Realtime(testOrigin, haltByte)
	h.waitFor(eventually, "EXT line", func() bool { return h.extOffLines() == 1 })
	unlock := h.link.Submit(2, "$X")
	h.waitFor(eventually, "$X written", func() bool { return h.wire.count(isLine("$X")) == 1 })
	extAt, _ := h.wroteAt(isExtOffLine)
	xAt, _ := h.wroteAt(isLine("$X"))
	if held := xAt.Sub(extAt); held > extOffWait+3*gateSlack {
		t.Fatalf("$X written %v after the EXT line, want at most %v", held, extOffWait)
	}
	// The fake runs console lines in order, so the late switch reply came
	// before the $X reply that ends it.
	h.waitClosed(unlock, eventually, "$X")
	time.Sleep(silence)
	h.wantNoExtReply()
	if n := h.sink.count(deliveredText(2, "[Caution: Unlocked]")); n != 1 {
		t.Fatalf("$X requester got its reply %d times, want 1; texts %q", n, h.sink.texts(2))
	}
}

func TestHaltEpisodeEndingLines(t *testing.T) {
	for line, want := range map[string]bool{
		"$X": true, "$x": true, "M999": true, "m999": true, "$H": true, "reset": true,
		"$X\nG0 X1": true, "": false, "G0 X1": false, "M852": false, "version": false,
		extOffLine: false,
	} {
		if got := isHaltClear(strings.Fields(line)); got != want {
			t.Errorf("isHaltClear(%q) = %v, want %v", line, got, want)
		}
	}
}

func TestStockHaltExtOffAlarmBeforeUnlockRunsOpensNoEpisode(t *testing.T) {
	const unlockDelay = 300 * time.Millisecond
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{
		"$X": {Delay: unlockDelay, Frames: []frame.Frame{frame.Text("[Caution: Unlocked]\nok\n")}},
	}}, withExtOff)
	h.waitKind(proto.FirmwareStock)
	// Tool outranks Alarm, so the halt is confirmed by its text while the
	// status still shows Tool.
	h.m.SetState("Tool")
	h.waitState("Tool")
	h.link.Realtime(testOrigin, haltByte)
	h.waitFor(eventually, "EXT line", func() bool { return h.extOffLines() == 1 })
	unlock := h.link.Submit(2, "$X")
	h.waitFor(eventually, "$X written", func() bool { return h.wire.count(isLine("$X")) == 1 })
	// The tool step ends before the firmware runs the $X: the status shows
	// the same halt as Alarm.
	h.m.SetState(alarmState)
	h.waitState(alarmState)
	h.m.SetState("Idle")
	h.waitClosed(unlock, eventually, "$X")
	h.waitState("Idle")
	time.Sleep(silence)
	if n := h.extOffLines(); n != 1 {
		t.Fatalf("link wrote %q %d times for one halt, want 1", extOffLine, n)
	}
	h.link.Realtime(testOrigin, haltByte)
	h.waitFor(eventually, "EXT line of the next halt", func() bool { return h.extOffLines() == 2 })
}

func TestStockHaltExtOffGoesAfterLineHoldWithEmptyQueue(t *testing.T) {
	// A slow poll leaves no other event to wake the gate soon after the
	// line hold that follows the 0x18 ends.
	const (
		slowPoll  = time.Second
		extOffDue = 150 * time.Millisecond
	)
	h := newHarness(t, fakemachine.Options{}, withExtOff, func(c *Config) { c.Poll = slowPoll })
	h.waitKind(proto.FirmwareStock)
	pressed := time.Now()
	h.link.Realtime(testOrigin, haltByte)
	h.waitHaltConfirmed()
	h.waitFor(eventually, "EXT line", func() bool { return h.extOffLines() == 1 })
	if d := time.Since(pressed); d > extOffDue {
		t.Fatalf("EXT line written %v after the halt, want within %v", d, extOffDue)
	}
}
