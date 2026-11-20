package machine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

// Tests for abort acceptance, draining, duplicates and the one priority
// line at the firmware (docs/design.md "Realtime and priority").

const (
	// abortDrain stands for the motion queue an abort waits out; on
	// hardware about 12 s (hw-abort-report.md).
	abortDrain = 6 * time.Second
	// haltConfirmWithin is how soon a halt must be confirmed once the
	// firmware can read the 0x18.
	haltConfirmWithin = 300 * time.Millisecond
	testJobPath       = "/sd/gcodes/a.nc"
)

type firmwareCase struct {
	name string
	fw   fakemachine.Firmware
	kind proto.Firmware
}

var bothFirmwares = []firmwareCase{
	{"stock", fakemachine.Stock108, proto.FirmwareStock},
	{"cfw", fakemachine.Community220, proto.FirmwareCommunity},
}

// newJobHarness starts a fake of fw playing a job, with the kind known.
func newJobHarness(t *testing.T, fw firmwareCase, opts fakemachine.Options, tune ...func(*Config)) *harness {
	t.Helper()
	opts.Firmware = fw.fw
	h := newHarness(t, opts, tune...)
	h.waitKind(fw.kind)
	h.m.StartJob(testJobPath)
	h.waitState("Run")
	return h
}

func (h *harness) waitState(state string) {
	h.t.Helper()
	h.waitFor(eventually, "status "+state, func() bool { return h.cache.State() == state })
}

func (h *harness) isHaltRunning() bool {
	var isRunning bool
	h.link.do(func() { isRunning = h.link.halt != nil })
	return isRunning
}

// waitHaltConfirmed waits for the halt loop to end and returns when it did.
func (h *harness) waitHaltConfirmed() time.Time {
	h.t.Helper()
	h.waitFor(eventually, "halt confirmed", func() bool { return !h.isHaltRunning() })
	return time.Now()
}

func (h *harness) firstAt(match func(record) bool, what string) time.Time {
	h.t.Helper()
	recs := h.sink.all(match)
	if len(recs) == 0 {
		h.t.Fatalf("no %s", what)
	}
	return recs[0].at
}

// writeTimes returns when the link wrote each frame that matches.
func (h *harness) writeTimes(match func(frame.Frame) bool) []time.Time {
	frames, at := h.wire.since(0)
	var out []time.Time
	for i, f := range frames {
		if match(f) {
			out = append(out, at[i])
		}
	}
	return out
}

func inProgress(word string) string { return word + " already in progress" }

func TestAbortAcceptedByWaitStatus(t *testing.T) {
	for _, fw := range bothFirmwares {
		t.Run(fw.name, func(t *testing.T) {
			h := newJobHarness(t, fw, fakemachine.Options{AbortDrain: abortDrain})
			h.link.Priority(testOrigin, "abort")
			h.waitFor(eventually, "abort accepted", func() bool { return h.logCount(abortAcceptedMessage) == 1 })
			if _, err := h.link.Open(context.Background(), 2); !errors.Is(err, ErrBusy) {
				t.Fatalf("Open during the drain: %v, want ErrBusy", err)
			}
			h.waitFor(abortDrain+2*time.Second, "Aborted text", func() bool {
				return h.sink.count(broadcastText("Aborted playing")) == 1
			})
			if n := h.wire.count(isA2("abort")); n != 1 {
				t.Fatalf("link wrote abort %d times, want 1", n)
			}
			if n := h.warningCount(priorityNotConfirmedMessage); n != 0 {
				t.Fatalf("got %d not-confirmed warnings, want 0", n)
			}
		})
	}
}

func TestRepeatedAbortsNotWritten(t *testing.T) {
	for _, fw := range bothFirmwares {
		t.Run(fw.name, func(t *testing.T) {
			h := newJobHarness(t, fw, fakemachine.Options{AbortDrain: abortDrain})
			start := time.Now()
			for i := range 5 {
				h.link.Priority(Origin{Client: uint64(10 + i)}, "abort")
				time.Sleep(400 * time.Millisecond)
			}
			time.Sleep(time.Until(start.Add(3 * time.Second)))
			h.link.Realtime(testOrigin, haltByte)
			pressed := time.Now()
			if d := h.waitHaltConfirmed().Sub(pressed); d > haltConfirmWithin {
				t.Fatalf("halt confirmed %v after the press, want within %v", d, haltConfirmWithin)
			}
			if n := h.wire.count(isA2("abort")); n != 1 {
				t.Fatalf("link wrote abort %d times, want 1", n)
			}
			if n := h.sink.count(textIs(inProgress("abort"))); n != 4 {
				t.Fatalf("%d senders were told the abort is in progress, want 4", n)
			}
			if f := h.m.Freezes(); len(f) != 0 {
				t.Fatalf("freezes %+v, want none", f)
			}
		})
	}
}

func TestRepeatedSuspendNotWritten(t *testing.T) {
	for _, fw := range bothFirmwares {
		t.Run(fw.name, func(t *testing.T) {
			// The reply comes late on both: stock answers after 300 ms, and
			// CFW takes the line up only once the player's feed returns.
			opts := fakemachine.Options{Script: map[string]fakemachine.Reply{
				"suspend": {Delay: 300 * time.Millisecond, Frames: []frame.Frame{frame.Text("Suspending , waiting for queue to empty...\n")}},
			}}
			if fw.fw == fakemachine.Community220 {
				opts = fakemachine.Options{FeedBlock: 700 * time.Millisecond}
			}
			h := newJobHarness(t, fw, opts)
			h.link.Priority(Origin{Client: 2}, "suspend")
			time.Sleep(50 * time.Millisecond)
			h.link.Priority(Origin{Client: 3}, "suspend")
			h.waitFor(eventually, "suspend confirmation", func() bool { return h.sink.count(broadcastText("Suspending")) == 1 })
			time.Sleep(silence)
			if n := h.wire.count(isA2("suspend")); n != 1 {
				t.Fatalf("link wrote suspend %d times, want 1", n)
			}
			if n := h.sink.count(deliveredText(3, inProgress("suspend"))); n != 1 {
				t.Fatalf("second sender got %d in-progress replies, want 1", n)
			}
		})
	}
}

func TestSuspendDuringDrainingAbortKeepsDrain(t *testing.T) {
	for _, fw := range bothFirmwares {
		t.Run(fw.name, func(t *testing.T) {
			h := newJobHarness(t, fw, fakemachine.Options{AbortDrain: 3 * time.Second})
			h.link.Priority(Origin{Client: 2}, "abort")
			h.waitFor(eventually, "abort accepted", func() bool { return h.logCount(abortAcceptedMessage) == 1 })
			h.link.Priority(Origin{Client: 3}, "suspend")
			h.waitFor(eventually, "suspend refused", func() bool { return h.sink.count(deliveredText(3, inProgress("abort"))) == 1 })
			h.link.Priority(Origin{Client: 4}, "abort")
			h.waitFor(eventually, "second abort refused", func() bool { return h.sink.count(deliveredText(4, inProgress("abort"))) == 1 })
			if _, err := h.link.Open(context.Background(), 5); !errors.Is(err, ErrBusy) {
				t.Fatalf("Open during the drain: %v, want ErrBusy", err)
			}
			if n := h.wire.count(isA2("suspend")); n != 0 {
				t.Fatalf("link wrote suspend %d times during the drain, want 0", n)
			}
			if n := h.wire.count(isA2("abort")); n != 1 {
				t.Fatalf("link wrote abort %d times, want 1", n)
			}
		})
	}
}

func TestSecondPriorityLineHeldOnCFW(t *testing.T) {
	cfw := bothFirmwares[1]
	h := newJobHarness(t, cfw, fakemachine.Options{FeedBlock: 2 * time.Second, AbortDrain: 3 * time.Second})
	start := time.Now()
	h.link.Priority(Origin{Client: 2}, "suspend")
	time.Sleep(500 * time.Millisecond)
	h.link.Priority(Origin{Client: 3}, "abort")
	h.waitFor(100*time.Millisecond, "queued reply", func() bool {
		return h.sink.count(deliveredText(3, "abort queued until the previous suspend is taken up; halt stops at once\n")) == 1
	})
	time.Sleep(time.Until(start.Add(1500 * time.Millisecond)))
	if n := h.wire.count(isA2("abort")); n != 0 {
		t.Fatalf("link wrote abort %d times while the suspend was unconfirmed, want 0", n)
	}
	h.link.Realtime(testOrigin, haltByte)
	confirmed := h.waitHaltConfirmed()
	freezeEnd := h.firstAt(broadcastText("Suspending"), "suspend reply")
	if d := confirmed.Sub(freezeEnd); d > haltConfirmWithin {
		t.Fatalf("halt confirmed %v after the freeze ended, want within %v", d, haltConfirmWithin)
	}
	time.Sleep(silence)
	if n := h.wire.count(isA2("abort")); n != 0 {
		t.Fatalf("link wrote the held abort %d times after the halt, want 0", n)
	}
	for _, f := range h.m.Freezes() {
		if f.Cause != "suspend" {
			t.Fatalf("freeze caused by %q, want only suspend: %+v", f.Cause, h.m.Freezes())
		}
	}
	if n := h.warningCount(priorityNotConfirmedMessage); n != 0 {
		t.Fatalf("got %d not-confirmed warnings, want 0", n)
	}
}

func TestHeldPriorityWrittenAfterConfirm(t *testing.T) {
	h := newJobHarness(t, bothFirmwares[1], fakemachine.Options{FeedBlock: time.Second})
	h.link.Priority(Origin{Client: 2}, "suspend")
	time.Sleep(200 * time.Millisecond)
	h.link.Priority(Origin{Client: 3}, "resume")
	h.waitFor(100*time.Millisecond, "queued reply", func() bool {
		return h.sink.count(deliveredText(3, "resume queued until the previous suspend is taken up")) == 1
	})
	h.waitFor(eventually, "resume reply", func() bool { return h.sink.count(broadcastText("Playing file resumed")) == 1 })
	wrote, _ := h.wroteAt(isA2("resume"))
	if confirmed := h.firstAt(broadcastText("Suspending"), "suspend reply"); wrote.Before(confirmed) {
		t.Fatalf("resume written %v before the suspend was confirmed", confirmed.Sub(wrote))
	}
	if n := h.wire.count(isA2("resume")); n != 1 {
		t.Fatalf("link wrote resume %d times, want 1", n)
	}
}

func TestStaleReplyAfterStatusLossIsNoProof(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{}))
	h.waitKind(proto.FirmwareCommunity)
	// The firmware takes up the client line only after the hold; every `?`
	// written meanwhile waits behind it and expires.
	h.m.HoldConsole(2 * time.Second)
	h.link.Submit(1, "version")
	h.waitFor(eventually, "version at the fake", func() bool { return h.received(isA2("version")) == 1 })
	// The abort goes out behind a `?` that then expires; the next `?` is
	// written after the abort, and the reply to the expired one comes
	// while it is unanswered.
	time.Sleep(300 * time.Millisecond)
	h.link.Priority(testOrigin, "abort")
	h.waitFor(eventually, "status loss", func() bool { return h.firmware() == proto.FirmwareUnknown })
	if n := h.wire.count(isA2("abort")); n != 1 {
		t.Fatalf("abort written %d times before the status loss, want 1", n)
	}
	h.waitFor(eventually, "abort confirmation", func() bool { return h.sink.count(broadcastText("Not currently playing")) == 1 })
	time.Sleep(time.Second)
	if n := h.wire.count(isA2("abort")); n != 1 {
		t.Fatalf("link wrote abort %d times, want 1", n)
	}
}

func TestAbortWaitAfterSuspendNotAcceptance(t *testing.T) {
	// The longer re-send wait leaves time to show Run before the abort.
	h := newJobHarness(t, bothFirmwares[0], fakemachine.Options{}, func(c *Config) { c.PriorityResend = time.Second })
	h.link.Priority(testOrigin, "suspend")
	h.waitFor(eventually, "suspend reply", func() bool { return h.sink.count(broadcastText("Suspending")) == 1 })
	h.m.SetState("Run")
	h.waitState("Run")
	isAbort := isA2("abort")
	h.m.DropNext(isAbort, 10)
	h.link.Priority(testOrigin, "abort")
	h.waitFor(eventually, "abort written", func() bool { return h.wire.count(isAbort) == 1 })
	// The suspend's drain, which also shows Wait.
	h.m.SetState("Wait")
	h.waitFor(eventually, "abort re-sent", func() bool { return h.wire.count(isAbort) == 2 })
	if n := h.logCount(abortAcceptedMessage); n != 0 {
		t.Fatalf("abort accepted %d times by the suspend's Wait, want 0", n)
	}
}

// pendingAbort makes l's pending priority line an abort written once at
// write sequence seq, with state before showing before.
func pendingAbort(l *Link, seq uint64, before string) *priorityLine {
	l.wseq = seq
	p := &priorityLine{text: "abort", word: "abort", origin: testOrigin, writes: 1, firstSeq: seq, lastSeq: seq,
		lastAt: time.Now().Add(-time.Minute), stateBefore: before}
	l.pendingPriority = p
	return p
}

func withState(payload, state string) string {
	return "<" + state + payload[strings.IndexByte(payload, '|'):]
}

func TestAbortWaitFromEarlierPollNotAcceptance(t *testing.T) {
	l, log := newLoggedBareLink(t)
	routeStatus(l, stockShapedStatus)
	routeStatus(l, stockShapedStatus)
	l.unanswered = &pollRecord{seq: 10, at: time.Now()}
	p := pendingAbort(l, 11, "Run")
	routeStatus(l, withState(stockShapedStatus, "Wait"))
	if p.isDraining || strings.Contains(log.String(), abortAcceptedMessage) {
		t.Fatal("abort accepted by a Wait answering a `?` written before it")
	}
	// A `?` written after the abort shows the same Wait: now it is the abort's.
	l.unanswered = &pollRecord{seq: 12, at: time.Now()}
	routeStatus(l, withState(stockShapedStatus, "Wait"))
	if !p.isDraining {
		t.Fatal("abort not accepted by a Wait answering a later `?`")
	}
}

func TestNoResendIntoWait(t *testing.T) {
	l, _ := newLoggedBareLink(t)
	routeStatus(l, cfwShapedStatus)
	routeStatus(l, cfwShapedStatus)
	// A re-send is queued only while the port is up; nothing is written here.
	l.conn = &conn{}
	p := pendingAbort(l, 11, "Wait")
	l.unanswered = &pollRecord{seq: 12, at: time.Now()}
	routeStatus(l, withState(cfwShapedStatus, "Wait"))
	if p.isDraining || len(l.oob) != 0 {
		t.Fatalf("abort after a Wait: draining %v, %d frames queued; want neither", p.isDraining, len(l.oob))
	}
	// The same proof showing Idle re-sends it.
	l.unanswered = &pollRecord{seq: 13, at: time.Now()}
	routeStatus(l, cfwShapedStatus)
	if len(l.oob) != 1 {
		t.Fatalf("%d frames queued after a proof showing Idle, want the re-send", len(l.oob))
	}
}

func TestAbortNeverEscalatesToHalt(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.waitKind(proto.FirmwareStock)
	isAbort := isA2("abort")
	h.m.DropNext(isAbort, priorityMaxWrites)
	h.link.Priority(testOrigin, "abort")
	h.waitFor(eventually, "not-confirmed warning", func() bool { return h.warningCount(priorityNotConfirmedMessage) == 1 })
	time.Sleep(silence)
	if n := h.wire.count(isA1(haltByte)); n != 0 {
		t.Fatalf("link wrote 0x18 %d times for an unconfirmed abort, want 0", n)
	}
	if n := h.wire.count(isAbort); n != priorityMaxWrites {
		t.Fatalf("link wrote abort %d times, want %d", n, priorityMaxWrites)
	}
}

func TestPriorityResentOnStatusProofOnCFW(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{}), func(c *Config) { c.PriorityResend = 100 * time.Millisecond })
	h.waitKind(proto.FirmwareCommunity)
	h.m.SetState("Pause")
	h.waitState("Pause")
	isResume := isA2("resume")
	h.m.DropNext(isResume, 1)
	// No status reaches the link, so nothing proves the resume was lost.
	h.dropInbound(isStatusFrame)
	h.link.Priority(testOrigin, "resume")
	h.waitFor(eventually, "first resume", func() bool { return h.wire.count(isResume) == 1 })
	time.Sleep(600 * time.Millisecond)
	if n := h.wire.count(isResume); n != 1 {
		t.Fatalf("link wrote resume %d times without a status, want 1", n)
	}
	h.dropInbound(nil)
	h.waitFor(eventually, "resume re-sent", func() bool { return h.wire.count(isResume) == 2 })
	h.waitFor(eventually, "resume reply", func() bool { return h.sink.count(broadcastText("Playing file resumed")) == 1 })
	second := h.writeTimes(isResume)[1]
	isAfterStatus := slices.ContainsFunc(h.statusTimes(), func(s time.Time) bool {
		return !s.After(second) && second.Sub(s) < 50*time.Millisecond
	})
	if !isAfterStatus {
		t.Fatal("re-send did not follow a status reply")
	}
	time.Sleep(silence)
	if n := h.wire.count(isResume); n != 2 {
		t.Fatalf("link wrote resume %d times, want 2", n)
	}
}

func TestPriorityNotResentWhileHeldOnCFW(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{}))
	h.waitKind(proto.FirmwareCommunity)
	h.m.HoldConsole(3 * time.Second)
	h.link.Priority(testOrigin, "suspend")
	h.waitFor(eventually, "suspend reply", func() bool { return h.sink.count(broadcastText("Can not suspend")) == 1 })
	time.Sleep(silence)
	if n := h.wire.count(isA2("suspend")); n != 1 {
		t.Fatalf("link wrote suspend %d times, want 1", n)
	}
}

func TestPriorityUnknownKindOnStockNotRapid(t *testing.T) {
	h := newHarness(t, fakemachine.Options{AbortDrain: abortDrain}, func(c *Config) { c.PriorityResend = DefaultConfig().PriorityResend })
	h.m.StartJob(testJobPath)
	// A bad-CRC status between every two good ones keeps the kind unknown.
	stop := make(chan struct{})
	injected := make(chan struct{})
	go func() {
		defer close(injected)
		tick := time.NewTicker(30 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				h.m.InjectStatus([]byte(withState(stockShapedStatus, h.m.State())), true)
			}
		}
	}()
	defer func() { close(stop); <-injected }()
	h.waitState("Run")
	h.link.Priority(testOrigin, "abort")
	h.waitFor(eventually, "abort accepted", func() bool { return h.logCount(abortAcceptedMessage) == 1 })
	time.Sleep(DefaultConfig().PriorityResend + silence)
	if n := h.wire.count(isA2("abort")); n != 1 {
		t.Fatalf("link wrote abort %d times, want 1", n)
	}
	if n := h.warningCount(priorityNotConfirmedMessage); n != 0 {
		t.Fatalf("got %d not-confirmed warnings, want 0", n)
	}
	if k := h.firmware(); k != proto.FirmwareUnknown {
		t.Fatalf("kind %v, want unknown for the whole test", k)
	}
}

func TestHaltClearsPendingPriority(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{}))
	h.waitKind(proto.FirmwareCommunity)
	isSuspend := isA2("suspend")
	h.m.DropNext(isSuspend, 10)
	// No status proves the suspend lost before the halt.
	h.dropInbound(isStatusFrame)
	h.link.Priority(testOrigin, "suspend")
	h.waitFor(eventually, "suspend written", func() bool { return h.wire.count(isSuspend) == 1 })
	h.link.Realtime(testOrigin, haltByte)
	h.waitHaltConfirmed()
	h.dropInbound(nil)
	time.Sleep(time.Second)
	if n := h.wire.count(isSuspend); n != 1 {
		t.Fatalf("link wrote suspend %d times, want 1", n)
	}
	if n := h.warningCount(priorityNotConfirmedMessage); n != 0 {
		t.Fatalf("got %d not-confirmed warnings, want 0", n)
	}
}

func TestPriorityRefusedWhileHalted(t *testing.T) {
	for _, fw := range bothFirmwares {
		t.Run(fw.name, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Firmware: fw.fw})
			h.waitKind(fw.kind)
			h.m.SetState(alarmState)
			h.waitState(alarmState)
			h.link.Priority(Origin{Client: 5}, "resume")
			h.waitFor(eventually, "refusal", func() bool {
				return h.sink.count(deliveredText(5, "resume not sent: the machine is halted; unlock with $X first\n")) == 1
			})
			time.Sleep(silence)
			if n := h.wire.count(isA2("resume")); n != 0 {
				t.Fatalf("link wrote resume %d times while halted, want 0", n)
			}
		})
	}
}

// homingCFW starts a CFW fake with a 1 s `$H` in flight.
func homingCFW(t *testing.T) (*harness, <-chan struct{}) {
	t.Helper()
	h := newHarness(t, cfwOptions(fakemachine.Options{Script: map[string]fakemachine.Reply{"$H": okReply(time.Second)}}))
	h.waitKind(proto.FirmwareCommunity)
	homing := h.link.Submit(1, "$H")
	h.waitFor(eventually, "$H at the fake", func() bool { return h.received(isA2("$H")) == 1 })
	return h, homing
}

func TestHeldPriorityDroppedByPlay(t *testing.T) {
	h, homing := homingCFW(t)
	h.link.Priority(Origin{Client: 2}, "abort")
	h.waitFor(100*time.Millisecond, "queued reply", func() bool { return h.sink.count(deliveredText(2, "abort queued until")) == 1 })
	play := h.link.Submit(3, "play "+testJobPath)
	h.waitClosed(homing, eventually, "$H")
	h.waitClosed(play, eventually, "play")
	time.Sleep(silence)
	if n := h.wire.count(isA2("abort")); n != 0 {
		t.Fatalf("link wrote the held abort %d times after play, want 0", n)
	}
	if n := h.sink.count(deliveredText(2, "abort not sent: a new job was started; halt stops at once")); n != 1 {
		t.Fatalf("abort sender told %d times that play dropped it, want 1", n)
	}
}

func TestHeldAbortDroppedAfterLimitTellsSender(t *testing.T) {
	l, log := newLoggedBareLink(t)
	l.heldPriority = &priorityLine{text: "abort", word: abortWord, origin: Origin{Client: 3}, heldAt: time.Now().Add(-proto.LongLimit)}
	l.expireHeldPriority(time.Now())
	if l.heldPriority != nil || !strings.Contains(log.String(), heldPriorityDroppedMessage) {
		t.Fatal("held abort not dropped with a warning after its limit")
	}
	if n := l.sink.(*recSink).count(deliveredText(3, "abort not sent: the machine did not become ready; halt stops at once")); n != 1 {
		t.Fatalf("abort sender told %d times, want 1", n)
	}
}

func TestForgetDropsHeldResume(t *testing.T) {
	h, homing := homingCFW(t)
	h.link.Priority(Origin{Client: 2}, "resume")
	h.waitFor(100*time.Millisecond, "queued reply", func() bool { return h.sink.count(deliveredText(2, "resume queued until")) == 1 })
	h.link.Forget(2)
	h.waitClosed(homing, eventually, "$H")
	time.Sleep(silence)
	if n := h.wire.count(isA2("resume")); n != 0 {
		t.Fatalf("link wrote a departed client's held resume %d times, want 0", n)
	}
}

func TestForgetKeepsHeldSuspendSilently(t *testing.T) {
	h, homing := homingCFW(t)
	h.link.Priority(Origin{Client: 2}, "suspend")
	h.waitFor(100*time.Millisecond, "queued reply", func() bool { return h.sink.count(deliveredText(2, "suspend queued until")) == 1 })
	h.link.Forget(2)
	h.waitClosed(homing, eventually, "$H")
	h.waitFor(eventually, "held suspend written", func() bool { return h.wire.count(isA2("suspend")) == 1 })

	h, homing = homingCFW(t)
	h.link.Priority(Origin{Client: 2}, "suspend")
	h.waitFor(100*time.Millisecond, "queued reply", func() bool { return h.sink.count(deliveredText(2, "suspend queued until")) == 1 })
	h.link.Forget(2)
	// Replacing the held line would otherwise tell its sender.
	h.link.Priority(Origin{Client: 3}, "resume")
	h.waitFor(100*time.Millisecond, "replacement held", func() bool { return h.sink.count(deliveredText(3, "resume queued until")) == 1 })
	if n := h.sink.count(func(r record) bool { return !r.broadcast && r.client == 2 && textIs("suspend not sent")(r) }); n != 0 {
		t.Fatalf("departed client told %d times, want 0", n)
	}
	h.waitClosed(homing, eventually, "$H")
}

func TestReleasedPriorityGoesBeforeQueuedLines(t *testing.T) {
	h, homing := homingCFW(t)
	h.link.Priority(Origin{Client: 2}, "suspend")
	h.waitFor(100*time.Millisecond, "queued reply", func() bool { return h.sink.count(deliveredText(2, "suspend queued until")) == 1 })
	move := h.link.Submit(1, "G0 X1")
	h.waitClosed(homing, eventually, "$H")
	h.waitClosed(move, eventually, "G0 X1")
	suspendAt, ok := h.wroteAt(isA2("suspend"))
	moveAt, _ := h.wroteAt(isA2("G0 X1"))
	if !ok || !suspendAt.Before(moveAt) {
		t.Fatalf("suspend written at %v (%v), G0 X1 at %v; want the suspend first", suspendAt, ok, moveAt)
	}
	if f := h.m.Freezes(); len(f) != 0 {
		t.Fatalf("freezes %+v, want none", f)
	}
}

func TestHaltConfirmedByCFWText(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{}))
	h.waitKind(proto.FirmwareCommunity)
	// Only the text can confirm: no status reaches the link.
	h.dropInbound(isStatusFrame)
	h.link.Realtime(testOrigin, haltByte)
	h.waitHaltConfirmed()
	if n := h.sink.count(broadcastText("ERROR: Abort during cycle")); n != 1 {
		t.Fatalf("halt text broadcast %d times, want 1", n)
	}
	if n := h.wire.count(isA1(haltByte)); n != 1 {
		t.Fatalf("link wrote 0x18 %d times, want 1", n)
	}
}

func TestQueuedResendDroppedWhenAbortAccepted(t *testing.T) {
	l, _ := newLoggedBareLink(t)
	routeStatus(l, cfwShapedStatus)
	routeStatus(l, cfwShapedStatus)
	l.conn = &conn{}
	p := pendingAbort(l, 11, "Run")
	// A re-send waits for the gate when a status accepts the abort.
	l.queuePriority(p)
	l.unanswered = &pollRecord{seq: 12, at: time.Now()}
	routeStatus(l, withState(cfwShapedStatus, "Wait"))
	if !p.isDraining {
		t.Fatal("abort not accepted")
	}
	l.dropStaleOOB()
	if len(l.oob) != 0 {
		t.Fatalf("%d frames still queued after acceptance, want the re-send dropped", len(l.oob))
	}
}

func TestHeldAbortNeverReplaced(t *testing.T) {
	h := newJobHarness(t, bothFirmwares[1], fakemachine.Options{FeedBlock: time.Second})
	h.link.Priority(Origin{Client: 2}, "suspend")
	time.Sleep(100 * time.Millisecond)
	h.link.Priority(Origin{Client: 3}, "abort")
	h.waitFor(100*time.Millisecond, "abort queued", func() bool { return h.sink.count(deliveredText(3, "abort queued until")) == 1 })
	h.link.Priority(Origin{Client: 4}, "resume")
	h.link.Priority(Origin{Client: 5}, "abort")
	for _, c := range []uint64{4, 5} {
		h.waitFor(eventually, "refusal", func() bool { return h.sink.count(deliveredText(c, inProgress("abort"))) == 1 })
	}
	h.waitFor(eventually, "held abort written", func() bool { return h.wire.count(isA2("abort")) == 1 })
	time.Sleep(silence)
	if n := h.wire.count(isA2("resume")); n != 0 {
		t.Fatalf("link wrote resume %d times, want 0", n)
	}
	if n := h.wire.count(isA2("abort")); n != 1 {
		t.Fatalf("link wrote abort %d times, want 1", n)
	}
}

func TestReplacedHeldLineSenderTold(t *testing.T) {
	h := newJobHarness(t, bothFirmwares[1], fakemachine.Options{FeedBlock: time.Second})
	h.link.Priority(Origin{Client: 2}, "suspend")
	time.Sleep(100 * time.Millisecond)
	h.link.Priority(Origin{Client: 3}, "resume")
	h.link.Priority(Origin{Client: 4}, "resume")
	h.waitFor(eventually, "replaced reply", func() bool {
		return h.sink.count(deliveredText(3, "resume not sent: replaced by a later resume; halt stops at once\n")) == 1
	})
	h.waitFor(eventually, "resume reply", func() bool { return h.sink.count(broadcastText("Playing file resumed")) == 1 })
	time.Sleep(silence)
	if n := h.wire.count(isA2("resume")); n != 1 {
		t.Fatalf("link wrote resume %d times, want 1", n)
	}
}

func TestUnlockClearsHeldPriority(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{}))
	h.waitKind(proto.FirmwareCommunity)
	// The suspend and every later frame wait behind the hold, so the halt
	// stays unconfirmed until the operator unlocks.
	h.m.HoldConsole(2 * time.Second)
	h.link.Priority(Origin{Client: 2}, "suspend")
	h.waitFor(eventually, "suspend written", func() bool { return h.wire.count(isA2("suspend")) == 1 })
	h.link.Priority(Origin{Client: 3}, "resume")
	h.waitFor(100*time.Millisecond, "resume queued", func() bool { return h.sink.count(deliveredText(3, "resume queued until")) == 1 })
	h.link.Realtime(testOrigin, haltByte)
	h.waitFor(eventually, "0x18 written", func() bool { return h.wire.count(isA1(haltByte)) >= 1 })
	h.link.Submit(1, "$X")
	h.waitFor(eventually, "halt loop ended", func() bool { return !h.isHaltRunning() })
	h.waitFor(eventually, "suspend reply", func() bool { return h.sink.count(broadcastText("Can not suspend")) == 1 })
	time.Sleep(time.Second)
	if n := h.wire.count(isA2("resume")); n != 0 {
		t.Fatalf("link wrote the held resume %d times after the unlock, want 0", n)
	}
}

func TestReleasedPriorityRefusedWhileHalted(t *testing.T) {
	l, _ := newLoggedBareLink(t)
	routeStatus(l, cfwShapedStatus)
	routeStatus(l, cfwShapedStatus)
	l.conn = &conn{}
	l.heldPriority = &priorityLine{text: "resume", word: "resume", origin: Origin{Client: 3}}
	routeStatus(l, withState(cfwShapedStatus, alarmState))
	l.releaseHeldPriority()
	if l.heldPriority != nil || l.pendingPriority != nil || len(l.oob) != 0 {
		t.Fatal("held resume written to a halted firmware")
	}
	if n := l.sink.(*recSink).count(deliveredText(3, "resume not sent: the machine is halted")); n != 1 {
		t.Fatalf("sender got %d halted replies, want 1", n)
	}
}
