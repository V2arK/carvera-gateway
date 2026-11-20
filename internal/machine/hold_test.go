package machine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

// Tests for what the gate holds back after out-of-band frames, lost status
// replies and pending priority re-sends.

const haltText = "ALARM: Abort during cycle\r\n"

func isStatusFrame(f frame.Frame) bool { return f.Type == frame.TypeStatus }

// openWhenFree retries Open until the link lends it.
func (h *harness) openWhenFree(client uint64) *Session {
	h.t.Helper()
	var s *Session
	h.waitFor(eventually, "Open", func() bool {
		var err error
		s, err = h.link.Open(context.Background(), client)
		return err == nil
	})
	return s
}

func TestHaltTextBeforeHaltWrittenDoesNotConfirm(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	// The `?` stays unanswered, so the 0x18 waits for the gate; the fake
	// never acts on it, so only the text emitted below can confirm.
	h.dropInbound(isStatusFrame)
	h.m.DropNext(isA1(0x18), 1000)
	h.nextPoll()
	h.link.Realtime(testOrigin, 0x18)
	time.Sleep(20 * time.Millisecond)
	// Halt text from before the press (another client's, or a late one)
	// says nothing about this halt.
	h.m.Emit(frame.Text(haltText))
	h.waitFor(eventually, "0x18 written", func() bool { return h.wire.count(isA1(0x18)) >= 1 })
	if _, err := h.link.Open(context.Background(), 1); !errors.Is(err, ErrBusy) {
		t.Fatalf("Open with the halt not yet confirmed: %v, want ErrBusy", err)
	}
	h.dropInbound(nil)
	h.m.Emit(frame.Text(haltText))
	h.openWhenFree(1).Close(false)
}

func TestLineAfterBackToBackPriorityLines(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{Busy: map[string]time.Duration{"abort": 20 * time.Millisecond}})
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	const rounds = 12
	for i := range rounds {
		h.link.Priority(Origin{Client: 2}, "abort")
		h.link.Priority(Origin{Client: 2}, "abort")
		h.waitClosed(h.link.Submit(1, "get wcs"), time.Second, fmt.Sprintf("get wcs %d behind two aborts", i))
	}
	if n := h.received(hasA2Prefix("get wcs\n")); n != rounds {
		t.Fatalf("fake read get wcs %d times, want %d", n, rounds)
	}
	if n := h.sink.count(deliveredText(1, "[G54:")); n != rounds {
		t.Fatalf("client got %d WCS replies, want %d", n, rounds)
	}
	checkOneUnconsumed(t, h)
}

func TestB0AfterBackToBackPriorityLines(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{
		Busy:  map[string]time.Duration{"abort": 20 * time.Millisecond},
		Files: map[string][]byte{"/sd/a.nc": []byte("G0 X1\n")},
	})
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	const rounds = 6
	for i := range rounds {
		h.link.Priority(Origin{Client: 2}, "abort")
		h.link.Priority(Origin{Client: 2}, "abort")
		s := h.openWhenFree(1)
		if err := s.Send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("download /sd/a.nc\n")}); err != nil {
			t.Fatalf("round %d: Send B0: %v", i, err)
		}
		f, err := s.Recv(time.Second)
		if err != nil || f.Type != frame.TypeFileMD5 {
			t.Fatalf("round %d: Recv after B0: %x %v, want the machine B1", i, f.Type, err)
		}
		s.Close(true)
		// The firmware runs no console line until it prints the cancel
		// notice; the next round's aborts would otherwise wait behind it.
		h.waitFor(eventually, "cancel notice", func() bool {
			return h.sink.count(textIs("Info: Download canceled")) == i+1
		})
	}
}

func TestLinesWaitForStatusAfterExpiry(t *testing.T) {
	// Each config-set keeps the firmware deaf for longer than a `?` may stay
	// unanswered, so a second `?` stacks behind the first in its FIFO.
	const busy = 1300 * time.Millisecond
	h := newRealisticHarness(t, fakemachine.Options{Busy: map[string]time.Duration{"config-set": busy}})
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	var dones []<-chan struct{}
	for i := range 4 {
		dones = append(dones, h.link.Submit(1, fmt.Sprintf("config-set sd k%d v", i)))
	}
	version := h.link.Submit(1, "version")
	for i, d := range dones {
		// Well inside the 5 s transaction limit: each ends on its marker. The
		// budget covers the expiry, the resync and the firmware kind being told
		// again by two agreeing replies after the status loss.
		h.waitClosed(d, busy+2*time.Second, fmt.Sprintf("config-set %d", i))
		if n := h.sink.count(deliveredText(1, fmt.Sprintf("sd: k%d has been set", i))); n != 1 {
			t.Fatalf("config-set %d got %d replies, want 1", i, n)
		}
	}
	h.waitClosed(version, 2*time.Second, "version after the config-sets")
	if n := h.sink.count(deliveredText(1, "version = ")); n != 1 {
		t.Fatalf("version got %d replies, want 1", n)
	}
}

func TestOpenBusyWhilePriorityResendPending(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	isAbort := isA2("abort")
	h.m.DropNext(isAbort, 10)
	h.link.Priority(Origin{Client: 1}, "abort")
	h.waitFor(eventually, "first abort", func() bool { return h.wire.count(isAbort) == 1 })
	if _, err := h.link.Open(context.Background(), 2); !errors.Is(err, ErrBusy) {
		t.Fatalf("Open with an abort re-send pending: %v, want ErrBusy", err)
	}
	h.waitFor(eventually, "last abort re-send", func() bool { return h.wire.count(isAbort) == priorityMaxWrites })
	if _, err := h.link.Open(context.Background(), 2); !errors.Is(err, ErrBusy) {
		t.Fatalf("Open before the re-send loop ended: %v, want ErrBusy", err)
	}
	// The loop ends one interval after its last write.
	time.Sleep(testPriorityResend + 100*time.Millisecond)
	s, err := h.link.Open(context.Background(), 2)
	if err != nil {
		t.Fatalf("Open after the re-send loop ended: %v", err)
	}
	s.Close(false)
}

// Tests for the Community Firmware holds: a drain in Wait, a blocking line
// in flight, and what is never held (docs/design.md "Community Firmware
// support", "Holds").

const (
	// testDrain is how long the fake's abort or suspend drain lasts.
	testDrain = 2 * time.Second
	// writtenAtOnce bounds a line the gate must not hold: a poll may be
	// pending ahead of it.
	writtenAtOnce = 300 * time.Millisecond
)

// writeUntracked writes text as an A2 the link does not know of. It stands
// for a drain no client line asked for: an M600 in the job file or the
// machine's pause button runs suspend and sets Wait the same way
// (22/modules/utils/player/Player.cpp:500,1048,1223).
func (h *harness) writeUntracked(text string) {
	h.t.Helper()
	h.link.do(func() {
		if _, err := h.link.conn.port.Write(frame.Encode(frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte(text)})); err != nil {
			h.t.Errorf("write %q: %v", text, err)
		}
	})
}

// waitLeftState waits until the fake no longer reports state and returns
// when it saw that.
func (h *harness) waitLeftState(state string) time.Time {
	h.t.Helper()
	h.waitFor(eventually, "fake leaves "+state, func() bool { return h.m.State() != state })
	return time.Now()
}

func TestCFWHoldsLinesInWait(t *testing.T) {
	h := newJobHarness(t, bothFirmwares[1], fakemachine.Options{AbortDrain: testDrain})
	h.writeUntracked("abort")
	h.waitState(waitState)
	move := h.link.Submit(1, "G0 X1")
	h.link.Priority(Origin{Client: 2}, "resume")
	h.waitFor(100*time.Millisecond, "queued reply", func() bool {
		return h.sink.count(deliveredText(2, "resume queued until the machine leaves Wait")) == 1
	})
	left := h.waitLeftState(waitState)
	h.waitClosed(move, eventually, "G0 X1")
	h.waitFor(eventually, "resume written", func() bool { return h.wire.count(isA2("resume")) == 1 })
	for _, text := range []string{"G0 X1", "resume"} {
		if at, _ := h.wroteAt(isA2(text)); at.Before(left) {
			t.Fatalf("%s written %v before the fake left Wait", text, left.Sub(at))
		}
	}
	if f := h.m.Freezes(); len(f) != 0 {
		t.Fatalf("freezes %+v, want none", f)
	}
}

func TestCFWHoldsLinesBehindTrackedAbort(t *testing.T) {
	h := newJobHarness(t, bothFirmwares[1], fakemachine.Options{AbortDrain: testDrain})
	h.link.Priority(Origin{Client: 2}, "abort")
	// Queued before any status shows the drain.
	move := h.link.Submit(1, "G0 X1")
	h.waitFor(eventually, "abort written", func() bool { return h.wire.count(isA2("abort")) == 1 })
	left := h.waitLeftState(waitState)
	h.waitClosed(move, eventually, "G0 X1")
	if at, _ := h.wroteAt(isA2("G0 X1")); at.Before(left) {
		t.Fatalf("G0 X1 written %v before the abort drain ended", left.Sub(at))
	}
	if f := h.m.Freezes(); len(f) != 0 {
		t.Fatalf("freezes %+v, want none", f)
	}
}

func TestHeldPriorityNotWrittenIntoSuspendDrain(t *testing.T) {
	h := newJobHarness(t, bothFirmwares[1], fakemachine.Options{AbortDrain: testDrain})
	h.link.Priority(Origin{Client: 2}, "suspend")
	h.link.Priority(Origin{Client: 3}, "resume")
	h.waitFor(100*time.Millisecond, "resume queued", func() bool { return h.sink.count(deliveredText(3, "resume queued until")) == 1 })
	// The suspend's reply comes before its drain shows in status.
	h.waitFor(eventually, "suspend reply", func() bool { return h.sink.count(broadcastText("Suspending")) == 1 })
	left := h.waitLeftState(waitState)
	h.waitFor(eventually, "resume reply", func() bool { return h.sink.count(broadcastText("Playing file resumed")) == 1 })
	if at, _ := h.wroteAt(isA2("resume")); at.Before(left) {
		t.Fatalf("resume written %v before the suspend drain ended", left.Sub(at))
	}
	if f := h.m.Freezes(); len(f) != 0 {
		t.Fatalf("freezes %+v, want none", f)
	}
}

func TestCFWHoldsPriorityBehindBlockingLine(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": okReply(testDrain)}}))
	h.waitKind(proto.FirmwareCommunity)
	homing := h.link.Submit(1, "$H")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	h.link.Priority(Origin{Client: 2}, "suspend")
	homed := h.closedAt(homing, eventually, "$H")
	h.waitFor(eventually, "suspend written", func() bool { return h.wire.count(isA2("suspend")) == 1 })
	if at, _ := h.wroteAt(isA2("suspend")); at.Before(homed.Add(-gateSlack)) {
		t.Fatalf("suspend written %v before $H ended", homed.Sub(at))
	}
	if f := h.m.Freezes(); len(f) != 0 {
		t.Fatalf("freezes %+v, want none", f)
	}
}

// lineWrittenAtOnce submits text and fails unless the link writes it
// within writtenAtOnce; on stock it may carry the end marker.
func lineWrittenAtOnce(t *testing.T, h *harness, text string) <-chan struct{} {
	t.Helper()
	isLine := func(f frame.Frame) bool { return isA2(text)(f) || hasA2Prefix(text+"\n")(f) }
	n := h.wire.count(isLine)
	sent := time.Now()
	done := h.link.Submit(1, text)
	h.waitFor(eventually, text+" written", func() bool { return h.wire.count(isLine) > n })
	if at, _ := h.writeTime(isLine, n); at.Sub(sent) > writtenAtOnce {
		t.Fatalf("%s written %v after it was sent, want within %v", text, at.Sub(sent), writtenAtOnce)
	}
	return done
}

func TestLimitRecoveryThroughGateway(t *testing.T) {
	for _, fw := range bothFirmwares {
		t.Run(fw.name, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Firmware: fw.fw})
			h.waitKind(fw.kind)
			trip := func() {
				t.Helper()
				h.m.TripLimit('X')
				h.waitState(alarmState)
				h.waitClosed(h.link.Submit(1, "$X"), eventually, "$X")
				h.waitState("Home")
			}
			trip()
			h.waitClosed(lineWrittenAtOnce(t, h, "$J X-1 F100"), eventually, "$J")
			h.waitState(idleState)
			trip()
			replies := h.sink.count(deliveredText(1, "ok"))
			h.waitClosed(lineWrittenAtOnce(t, h, "$H"), eventually, "$H")
			if n := h.sink.count(deliveredText(1, "ok")); n != replies+1 {
				t.Fatalf("$H got %d ok replies, want 1", n-replies)
			}
			h.waitState(idleState)
			trip()
			h.waitClosed(h.link.Submit(2, "$J -c X-1"), eventually, "$J -c")
			wantBusyThenJogEnd(t, h, 2)
			if n := h.wire.count(isA2("$J -c X-1")); n != 0 {
				t.Fatalf("link wrote $J -c %d times while Home, want 0", n)
			}
		})
	}
}

func TestCFWDoesNotHoldInTool(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{}))
	h.waitKind(proto.FirmwareCommunity)
	h.m.SetState("Tool")
	h.waitState("Tool")
	h.waitClosed(lineWrittenAtOnce(t, h, "M490.2"), eventually, "M490.2")
}

func TestStockDoesNotHoldInWait(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.waitKind(proto.FirmwareStock)
	h.m.SetState(waitState)
	h.waitState(waitState)
	h.waitClosed(lineWrittenAtOnce(t, h, "G0 X1"), eventually, "G0 X1")
}

func TestHeldLineRefusedAfterQueueLimit(t *testing.T) {
	const waitFor = 12 * time.Second
	queueLimit := DefaultConfig().QueueMaxWait
	h := newHarness(t, cfwOptions(fakemachine.Options{}))
	h.waitKind(proto.FirmwareCommunity)
	h.m.SetState(waitState)
	h.waitState(waitState)
	sent := time.Now()
	move := h.link.Submit(1, "G0 X1")
	h.link.Priority(Origin{Client: 2}, "resume")
	h.waitClosed(move, queueLimit+time.Second, "G0 X1")
	h.waitFor(time.Second, "resume refused", func() bool { return h.sink.count(deliveredText(2, BusyText)) == 1 })
	for _, c := range []uint64{1, 2} {
		at := h.firstAt(deliveredText(c, BusyText), "busy reply")
		if d := at.Sub(sent); d < queueLimit || d > queueLimit+writtenAtOnce {
			t.Fatalf("client %d refused %v after sending, want %v", c, d, queueLimit)
		}
	}
	time.Sleep(time.Until(sent.Add(waitFor)))
	h.m.SetState(idleState)
	h.waitState(idleState)
	time.Sleep(silence)
	for _, text := range []string{"G0 X1", "resume"} {
		if n := h.wire.count(isA2(text)); n != 0 {
			t.Fatalf("link wrote %s %d times, want 0", text, n)
		}
	}
}

func TestStaleReplyAfterStatusLossKeepsDrainHeld(t *testing.T) {
	l, _ := newLoggedBareLink(t)
	routeStatus(l, cfwShapedStatus)
	routeStatus(l, cfwShapedStatus)
	l.drainSeq = 20
	l.unanswered = &pollRecord{seq: 19, at: time.Now().Add(-l.cfg.StatusAnswerExpiry)}
	l.expireStatus(time.Now())
	// The first reply after the loss is matched to a `?` written after the
	// abort, but may answer the expired one.
	l.unanswered = &pollRecord{seq: 21, at: time.Now()}
	routeStatus(l, cfwShapedStatus)
	if !l.isDrainHeld(time.Now()) {
		t.Fatal("drain hold released by the first reply after a status loss")
	}
	// The first `?` written after that reply sets the floor (writePoll); its
	// reply counts.
	if !l.isProofFloorPending {
		t.Fatal("no proof floor pending after the first reply")
	}
	l.proofFloor, l.isProofFloorPending = 22, false
	l.unanswered = &pollRecord{seq: 22, at: time.Now()}
	routeStatus(l, cfwShapedStatus)
	if l.isDrainHeld(time.Now()) {
		t.Fatal("drain hold kept after a reply above the proof floor showing Idle")
	}
}

func TestBusyTextRestartsBlackoutHold(t *testing.T) {
	l, _ := newLoggedBareLink(t)
	ended := time.Now()
	l.startBlackout(ended)
	busyAt := ended.Add(200 * time.Millisecond)
	l.noteBlackoutText([]byte(blackoutBusyText+"\r\n"), busyAt)
	// Idle-loop text 750 ms after the busy text is not the closing text.
	l.noteBlackoutText([]byte("ok\r\n"), busyAt.Add(750*time.Millisecond))
	if !l.isBlackoutHeld(ended.Add(l.cfg.InputBlackout + 100*time.Millisecond)) {
		t.Fatal("hold not counted from the busy text")
	}
	if l.isBlackoutHeld(busyAt.Add(l.cfg.InputBlackout)) {
		t.Fatal("hold outlasts InputBlackout after the busy text")
	}
}
