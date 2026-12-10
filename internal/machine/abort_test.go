package machine

import (
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

// Tests for an abort taken by is_playing and its drain's end: the text, a
// halt or AbortDrainMax (docs/design.md "Realtime and priority").

const (
	// spindleOffDwell stands for the G4P3 the M5 after an abort runs on
	// Community Firmware (cfw23/Player.cpp:968-993).
	spindleOffDwell = 3 * time.Second
	// abortStop stands for the 2.3.0c motion queue going idle after an
	// abort flushed it.
	abortStop = 300 * time.Millisecond
	abortText = "Aborted playing"
	// cfwPlayingStatus is cfwShapedStatus while a job plays, and
	// cfwStoppedStatus after it ended or was aborted (P: field 4 is
	// is_playing).
	cfwPlayingStatus = "<Run|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|R:0.0000|G:0|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1,0|W:0.00|P:10,5,3,1,10|C:2,0,0,1|PWM:0.000>\n"
	cfwStoppedStatus = "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|R:0.0000|G:0|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1,0|W:0.00|P:10,100,3,0,10|C:2,0,0,1|PWM:0.000>\n"
)

var cfw23 = firmwareCase{"cfw23", fakemachine.Community230, proto.FirmwareCommunity}

// wantNoSecondAbort fails if the link wrote abort more than once or a line
// waited behind a blocking step at the fake.
func wantNoSecondAbort(t *testing.T, h *harness) {
	t.Helper()
	if n := h.wire.count(isA2("abort")); n != 1 {
		t.Fatalf("link wrote abort %d times, want 1", n)
	}
	if f := h.m.Freezes(); len(f) != 0 {
		t.Fatalf("freezes %+v, want none", f)
	}
}

func TestCFW23AbortTakenByPlayingHoldsLinesUntilText(t *testing.T) {
	h := newJobHarness(t, cfw23, fakemachine.Options{AbortDrain: abortStop, AbortDwell: spindleOffDwell})
	h.link.Priority(Origin{Client: 2}, "abort")
	h.waitFor(eventually, "abort accepted", func() bool { return h.logCount(abortAcceptedMessage) == 1 })
	move := h.link.Submit(1, "G0 X1")
	wantOpenBusy(t, h.link, 3, "priority-line hold")
	// Another client's Stop during the dwell is answered, not written.
	time.Sleep(abortStop + spindleOffDwell/3)
	h.link.Priority(Origin{Client: 4}, "abort")
	h.waitFor(eventually, "second abort refused", func() bool {
		return h.sink.count(deliveredText(4, "abort already in progress; halt stops at once\n")) == 1
	})
	h.waitFor(abortStop+spindleOffDwell+time.Second, "abort text", func() bool { return h.sink.count(broadcastText(abortText)) == 1 })
	h.waitClosed(move, eventually, "G0 X1")
	aborted := h.firstAt(broadcastText(abortText), "abort text")
	if at, _ := h.wroteAt(isA2("G0 X1")); at.Before(aborted) {
		t.Fatalf("G0 X1 written %v before the abort text", aborted.Sub(at))
	}
	wantNoSecondAbort(t, h)
	if n := h.warningCount(priorityNotConfirmedMessage); n != 0 {
		t.Fatalf("got %d not-confirmed warnings, want 0", n)
	}
}

func TestCFW23HaltDuringAbortDwell(t *testing.T) {
	h := newJobHarness(t, cfw23, fakemachine.Options{AbortDrain: abortStop, AbortDwell: spindleOffDwell})
	h.link.Priority(Origin{Client: 2}, "abort")
	h.waitFor(eventually, "abort accepted", func() bool { return h.logCount(abortAcceptedMessage) == 1 })
	time.Sleep(abortStop + spindleOffDwell/3)
	h.link.Realtime(testOrigin, haltByte)
	pressed := time.Now()
	if d := h.waitHaltConfirmed().Sub(pressed); d > haltConfirmWithin {
		t.Fatalf("halt confirmed %v after the press, want within %v", d, haltConfirmWithin)
	}
	var isPending bool
	h.link.do(func() { isPending = h.link.pendingPriority != nil })
	if isPending {
		t.Fatal("abort still draining after the confirmed halt")
	}
	wantNoSecondAbort(t, h)
}

func TestCFW22AbortDwellAfterWaitHeld(t *testing.T) {
	h := newJobHarness(t, bothFirmwares[1], fakemachine.Options{AbortDrain: testDrain, AbortDwell: spindleOffDwell})
	h.link.Priority(Origin{Client: 2}, "abort")
	h.waitFor(eventually, "abort accepted", func() bool { return h.logCount(abortAcceptedMessage) == 1 })
	move := h.link.Submit(1, "G0 X1")
	h.waitFor(testDrain+spindleOffDwell+time.Second, "abort text", func() bool { return h.sink.count(broadcastText(abortText)) == 1 })
	h.waitClosed(move, eventually, "G0 X1")
	aborted := h.firstAt(broadcastText(abortText), "abort text")
	if at, _ := h.wroteAt(isA2("G0 X1")); at.Before(aborted) {
		t.Fatalf("G0 X1 written %v before the abort text, inside the M5 dwell", aborted.Sub(at))
	}
	wantNoSecondAbort(t, h)
}

func TestAbortDrainEndsAfterAbortDrainMax(t *testing.T) {
	const drainMax = time.Second
	h := newJobHarness(t, cfw23, fakemachine.Options{AbortDwell: spindleOffDwell}, func(c *Config) { c.AbortDrainMax = drainMax })
	h.link.Priority(Origin{Client: 2}, "abort")
	h.waitFor(eventually, "abort accepted", func() bool { return h.logCount(abortAcceptedMessage) == 1 })
	taken := time.Now()
	move := h.link.Submit(1, "G0 X1")
	h.waitFor(drainMax+time.Second, "G0 X1 written", func() bool { return h.wire.count(isA2("G0 X1")) == 1 })
	at, _ := h.wroteAt(isA2("G0 X1"))
	if d := at.Sub(taken); d < drainMax-writtenAtOnce || d > drainMax+writtenAtOnce {
		t.Fatalf("G0 X1 written %v after the abort was taken, want about %v", d, drainMax)
	}
	if n := h.warningCount(abortDrainEndedMessage); n != 1 {
		t.Fatalf("got %d drain-ended warnings, want 1", n)
	}
	h.waitClosed(move, eventually, "G0 X1")
}

func TestAbortDrainMaxCountsFromLastWait(t *testing.T) {
	const drainMax = time.Second
	h := newJobHarness(t, bothFirmwares[1], fakemachine.Options{AbortDrain: testDrain, AbortDwell: spindleOffDwell},
		func(c *Config) { c.AbortDrainMax = drainMax })
	h.link.Priority(Origin{Client: 2}, "abort")
	h.waitFor(eventually, "abort accepted", func() bool { return h.logCount(abortAcceptedMessage) == 1 })
	move := h.link.Submit(1, "G0 X1")
	left := h.waitLeftState(waitState)
	h.waitFor(drainMax+time.Second, "G0 X1 written", func() bool { return h.wire.count(isA2("G0 X1")) == 1 })
	at, _ := h.wroteAt(isA2("G0 X1"))
	// The last Wait status came at most one poll before the fake left Wait.
	if d := at.Sub(left); d < drainMax-writtenAtOnce || d > drainMax+writtenAtOnce {
		t.Fatalf("G0 X1 written %v after the fake left Wait, want about %v", d, drainMax)
	}
	h.waitClosed(move, eventually, "G0 X1")
}

// bareCFWLink is a bare link that knows it talks to Community Firmware and
// last saw a job playing.
func bareCFWLink(t *testing.T) *Link {
	t.Helper()
	l, _ := newLoggedBareLink(t)
	routeStatus(l, cfwPlayingStatus)
	routeStatus(l, cfwPlayingStatus)
	l.conn = &conn{}
	return l
}

func routeText(l *Link, text string) {
	f := frame.Text(text)
	l.route(frame.Item{Frame: &f, Wire: frame.Encode(f)})
}

func TestAbortTakenOnlyWhenPlayingBefore(t *testing.T) {
	for _, c := range []struct {
		name        string
		isPlaying   bool
		wantTaken   bool
		wantResends int
	}{
		{"playing before", true, true, 0},
		{"not playing before", false, false, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := bareCFWLink(t)
			p := pendingAbort(l, 11, "Run")
			p.isPlayingBefore = c.isPlaying
			l.unanswered = &pollRecord{seq: 12, at: time.Now()}
			routeStatus(l, cfwStoppedStatus)
			if p.isDraining != c.wantTaken {
				t.Fatalf("draining = %v, want %v", p.isDraining, c.wantTaken)
			}
			if len(l.oob) != c.wantResends {
				t.Fatalf("%d frames queued, want %d", len(l.oob), c.wantResends)
			}
			if l.isDrainHeld(time.Now()) != c.wantTaken {
				t.Fatalf("drain hold = %v, want %v", !c.wantTaken, c.wantTaken)
			}
		})
	}
}

func TestAbortNotTakenByPlayingOnStock(t *testing.T) {
	l, _ := newLoggedBareLink(t)
	routeStatus(l, stockShapedStatus)
	routeStatus(l, stockShapedStatus)
	p := pendingAbort(l, 11, "Run")
	p.isPlayingBefore = true
	l.unanswered = &pollRecord{seq: 12, at: time.Now()}
	routeStatus(l, stockShapedStatus)
	if p.isDraining {
		t.Fatal("stock abort taken by a status without P:")
	}
}

func TestLeavingWaitEndsAbortDrainOnlyOnStock(t *testing.T) {
	for _, c := range []struct {
		name      string
		status    string
		wantEnded bool
	}{
		{"stock", stockShapedStatus, true},
		{"cfw", cfwShapedStatus, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			l, _ := newLoggedBareLink(t)
			routeStatus(l, c.status)
			routeStatus(l, c.status)
			p := pendingAbort(l, 11, "Run")
			p.isDraining, p.drainFrom = true, time.Now()
			l.unanswered = &pollRecord{seq: 12, at: time.Now()}
			routeStatus(l, c.status)
			if isEnded := l.pendingPriority == nil; isEnded != c.wantEnded {
				t.Fatalf("drain ended by a proof showing Idle: %v, want %v", isEnded, c.wantEnded)
			}
		})
	}
}

func TestAbortTakenAndDrainEndedWhileKindUnknown(t *testing.T) {
	l, log := newLoggedBareLink(t)
	p := pendingAbort(l, 11, "Run")
	p.isPlayingBefore = true
	l.unanswered = &pollRecord{seq: 12, at: time.Now()}
	routeStatus(l, cfwStoppedStatus)
	if l.firmware != proto.FirmwareUnknown {
		t.Fatalf("kind = %v, want unknown", l.firmware)
	}
	if !p.isDraining || !l.isDrainHeld(time.Now()) {
		t.Fatalf("draining %v, held %v; want the abort taken and lines held", p.isDraining, l.isDrainHeld(time.Now()))
	}
	end := p.drainFrom.Add(l.cfg.AbortDrainMax)
	l.expireAbortDrain(end.Add(-time.Millisecond))
	if l.pendingPriority != p {
		t.Fatal("drain ended before AbortDrainMax")
	}
	l.expireAbortDrain(end)
	if l.pendingPriority != nil || !strings.Contains(log.String(), abortDrainEndedMessage) {
		t.Fatal("drain not ended with a warning at AbortDrainMax")
	}
}

func TestAbortAlreadyPendingKeepsDrain(t *testing.T) {
	l := bareCFWLink(t)
	p := pendingAbort(l, 11, "Run")
	routeText(l, "Abort already pending\r\n")
	if l.pendingPriority != p || !p.isDraining {
		t.Fatalf("after Abort already pending: pending %v, draining %v; want the abort draining", l.pendingPriority == p, p.isDraining)
	}
	routeText(l, "Abort already pending\r\n")
	if l.pendingPriority != p {
		t.Fatal("a second Abort already pending ended the drain")
	}
	if !l.isDrainHeld(time.Now()) {
		t.Fatal("lines not held while the abort drains")
	}
	routeText(l, "Aborted playing or paused file. \r\n")
	if l.pendingPriority != nil {
		t.Fatal("abort text did not end the drain")
	}
}

func TestConfirmedHaltEndsAbortDrain(t *testing.T) {
	l := bareCFWLink(t)
	p := pendingAbort(l, 11, "Run")
	p.isPlayingBefore = true
	l.unanswered = &pollRecord{seq: 12, at: time.Now()}
	routeStatus(l, cfwStoppedStatus)
	if !p.isDraining {
		t.Fatal("abort not taken")
	}
	l.halt = &haltLoop{start: time.Now()}
	l.confirmHalt("test")
	if l.pendingPriority != nil || l.isDrainHeld(time.Now()) {
		t.Fatal("abort drain kept after a confirmed halt")
	}
}
