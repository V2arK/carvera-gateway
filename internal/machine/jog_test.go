package machine

import (
	"slices"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

const contJog = "$J -c X1"

var (
	jogOwner = Origin{Client: 1, Remote: "192.0.2.1:50000"}
	jogOther = Origin{Client: 2, Remote: "192.0.2.2:50000"}
)

// cfwJogHarness is a CFW link that knows the kind and has a fresh Idle
// status, so a continuous jog can be written.
func cfwJogHarness(t *testing.T, opts fakemachine.Options) *harness {
	t.Helper()
	h := newHarness(t, cfwOptions(opts))
	h.waitKind(proto.FirmwareCommunity)
	waitIdleStatus(h)
	return h
}

// keepAlive sends 0x1A from o every 100 ms until stop is closed and
// reports how many it sent.
func keepAlive(h *harness, o Origin, stop <-chan struct{}) <-chan int {
	sent := make(chan int, 1)
	go func() {
		n := 0
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				sent <- n
				return
			case <-tick.C:
				h.link.Realtime(o, keepalive)
				n++
			}
		}
	}()
	return sent
}

// wantBusyThenJogEnd checks that client got exactly the gateway's refusal of
// a continuous jog: it waited in the queue past its moment.
func wantBusyThenJogEnd(t *testing.T, h *harness, client uint64) {
	t.Helper()
	if got := h.sink.texts(client); !slices.Equal(got, []string{busyReply("queue wait"), jogEndText}) {
		t.Fatalf("client %d got %q, want the busy text then ^Y", client, got)
	}
}

func TestContinuousJogOnCFW(t *testing.T) {
	h := cfwJogHarness(t, fakemachine.Options{})
	jog := h.link.Submit(jogOwner.Client, "$J -c X1 F1000")
	h.waitFor(eventually, "jog at the fake", func() bool { return h.received(isA2("$J -c X1 F1000")) == 1 })
	stop := make(chan struct{})
	sent := keepAlive(h, jogOwner, stop)
	time.Sleep(400 * time.Millisecond)
	version := h.link.Submit(3, "version")
	time.Sleep(400 * time.Millisecond)
	close(stop)
	<-sent
	if isClosed(jog) {
		t.Fatal("jog transaction ended while the keepalive ran")
	}
	h.link.Realtime(jogOwner, jogStop)
	h.waitClosed(jog, eventually, "jog")
	h.waitClosed(version, eventually, "version")
	if how, _ := h.m.LastJogEnd(); how != "stop" {
		t.Fatalf("jog ended by %q, want stop", how)
	}
	if got := h.sink.texts(jogOwner.Client); !slices.Equal(got, []string{jogEndText}) {
		t.Fatalf("owner got %q, want only the firmware's ^Y", got)
	}
	got := h.m.Received()
	stopAt := slices.IndexFunc(got, isA1(jogStop))
	versionAt := slices.IndexFunc(got, isA2("version"))
	if stopAt < 0 || versionAt < stopAt {
		t.Fatalf("version at %d, stop byte at %d: version went into the jog", versionAt, stopAt)
	}
	if f := h.m.Freezes(); len(f) != 0 {
		t.Fatalf("freezes %+v", f)
	}
}

func TestContinuousJogOnStock(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.waitKind(proto.FirmwareStock)
	waitIdleStatus(h)
	h.waitClosed(h.link.Submit(1, contJog), 300*time.Millisecond, "jog")
	if got := h.sink.texts(1); !slices.Equal(got, []string{"error:bad axis -\n", jogEndText}) {
		t.Fatalf("requester got %q, want the firmware's error then ^Y", got)
	}
	if n := h.received(func(f frame.Frame) bool { return f.Type == frame.TypeCtrlMulti }); n != 1 || h.received(isA2(contJog)) != 1 {
		t.Fatalf("fake got %q, want the jog line alone", h.m.Received())
	}
}

func TestStopBeforeOwnJogPress(t *testing.T) {
	h := cfwJogHarness(t, fakemachine.Options{})
	h.link.Realtime(jogOwner, jogStop)
	stopped := time.Now()
	h.waitClosed(h.link.Submit(jogOwner.Client, contJog), eventually, "refused jog")
	wantBusyThenJogEnd(t, h, jogOwner.Client)
	time.Sleep(silence)
	if n := h.wire.count(isA1(jogStop)); n != 0 {
		t.Fatalf("stop byte written %d times with no jog running", n)
	}
	if n := h.received(isA2(contJog)); n != 0 {
		t.Fatal("the refused jog reached the fake")
	}
	if n := h.sink.count(func(r record) bool { return r.broadcast || r.client != jogOwner.Client }); n != 0 {
		t.Fatalf("%d records went to someone other than the requester", n)
	}
	time.Sleep(time.Until(stopped.Add(1100 * time.Millisecond)))
	waitIdleStatus(h)
	h.link.Submit(jogOwner.Client, contJog)
	h.waitFor(eventually, "later jog at the fake", func() bool { return h.received(isA2(contJog)) == 1 })
}

func TestQueuedJogRemovedByStop(t *testing.T) {
	h := cfwJogHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"G4 S1": okReply(time.Second)}})
	h.link.Submit(9, "G4 S1")
	h.waitFor(eventually, "dwell at the fake", func() bool { return h.received(isA2("G4 S1")) == 1 })
	jog := h.link.Submit(jogOwner.Client, contJog)
	h.link.do(func() {})
	h.link.Realtime(jogOwner, jogStop)
	h.waitClosed(jog, eventually, "removed jog")
	wantBusyThenJogEnd(t, h, jogOwner.Client)
	time.Sleep(1500 * time.Millisecond)
	if n := h.received(isA2(contJog)); n != 0 || h.m.Jogs() != 0 {
		t.Fatalf("removed jog reached the fake (%d lines, %d jogs)", n, h.m.Jogs())
	}
}

// A quick tap right after a jog: its stop byte removes its own queued press
// and must not reach the firmware, where it would make the next press
// within 500 ms print ok and not move. Another client's short dwell keeps
// the tap queued; the press comes after it.
func TestQuickTapAfterJogKeepsNextPress(t *testing.T) {
	const dwell = "G4 P300"
	h := cfwJogHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{dwell: okReply(300 * time.Millisecond)}})
	first := h.link.Submit(jogOwner.Client, contJog)
	h.waitFor(eventually, "jog at the fake", func() bool { return h.received(isA2(contJog)) == 1 })
	h.link.Realtime(jogOwner, jogStop)
	h.waitClosed(first, eventually, "first jog")
	dwelling := h.link.Submit(9, dwell)
	h.waitFor(eventually, "dwell at the fake", func() bool { return h.received(isA2(dwell)) == 1 })
	tap := h.link.Submit(jogOwner.Client, contJog)
	h.link.do(func() {})
	h.link.Realtime(jogOwner, jogStop)
	h.waitClosed(tap, eventually, "removed tap")
	h.waitClosed(dwelling, eventually, "dwell")
	press := h.link.Submit(jogOwner.Client, contJog)
	h.waitFor(eventually, "press at the fake", func() bool { return h.received(isA2(contJog)) == 2 })
	stop := make(chan struct{})
	sent := keepAlive(h, jogOwner, stop)
	time.Sleep(silence)
	close(stop)
	<-sent
	if n := h.wire.count(isA1(jogStop)); n != 1 {
		t.Fatalf("stop byte written %d times, want only the first jog's release", n)
	}
	if how, _ := h.m.LastJogEnd(); how == "skipped" || h.m.Jogs() != 2 {
		t.Fatalf("press after the tap: %d jogs, last end %q; want it to move", h.m.Jogs(), how)
	}
	h.link.Realtime(jogOwner, jogStop)
	h.waitClosed(press, eventually, "press")
}

func TestQueuedJogExpires(t *testing.T) {
	h := cfwJogHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"G4 S1": okReply(time.Second)}})
	h.link.Submit(9, "G4 S1")
	h.waitFor(eventually, "dwell at the fake", func() bool { return h.received(isA2("G4 S1")) == 1 })
	queued := time.Now()
	jog := h.link.Submit(jogOwner.Client, contJog)
	h.waitClosed(jog, eventually, "expired jog")
	if d := time.Since(queued); d < h.link.cfg.JogQueueMax || d > h.link.cfg.JogQueueMax+150*time.Millisecond {
		t.Fatalf("jog refused after %v, want about %v", d, h.link.cfg.JogQueueMax)
	}
	wantBusyThenJogEnd(t, h, jogOwner.Client)
	time.Sleep(1500 * time.Millisecond)
	if n := h.received(isA2(contJog)); n != 0 {
		t.Fatal("expired jog reached the fake")
	}
}

func TestJogEndedWithoutCaretYGetsOne(t *testing.T) {
	t.Run("community skipped", func(t *testing.T) {
		h := cfwJogHarness(t, fakemachine.Options{})
		jog := h.link.Submit(jogOwner.Client, contJog)
		h.waitFor(eventually, "jog at the fake", func() bool { return h.received(isA2(contJog)) == 1 })
		h.link.Realtime(jogOwner, jogStop)
		h.waitClosed(jog, eventually, "first jog")
		// Within 1 s of the jog's end the stop byte is still forwarded; with
		// no jog running it sets the firmware's stop flag, so the next $J
		// within 500 ms prints ok and does not move.
		h.link.Realtime(jogOwner, jogStop)
		h.waitFor(eventually, "second stop byte written", func() bool { return h.wire.count(isA1(jogStop)) == 2 })
		waitIdleStatus(h)
		h.waitClosed(h.link.Submit(jogOther.Client, contJog), eventually, "skipped jog")
		if how, _ := h.m.LastJogEnd(); how != "skipped" {
			t.Fatalf("second jog ended by %q, want skipped", how)
		}
		if got := h.sink.texts(jogOther.Client); !slices.Equal(got, []string{"ok\n", jogEndText}) {
			t.Fatalf("requester got %q, want ok then the gateway's ^Y", got)
		}
	})
	t.Run("stock", func(t *testing.T) {
		h := newHarness(t, fakemachine.Options{})
		h.waitKind(proto.FirmwareStock)
		waitIdleStatus(h)
		h.waitClosed(h.link.Submit(1, contJog), eventually, "jog")
		if got := h.sink.texts(1); !slices.Equal(got, []string{"error:bad axis -\n", jogEndText}) {
			t.Fatalf("requester got %q, want the error then ^Y", got)
		}
	})
}

func TestStopByteNotForwardedWithoutJog(t *testing.T) {
	h := cfwJogHarness(t, fakemachine.Options{})
	h.link.Realtime(jogOwner, jogStop)
	time.Sleep(100 * time.Millisecond)
	h.waitClosed(h.link.Submit(jogOther.Client, "$J X1"), eventually, "step jog")
	if h.m.Jogs() != 1 {
		t.Fatalf("step jog did not move (%d jogs): the stop byte reached the fake", h.m.Jogs())
	}
	if n := h.wire.count(isA1(jogStop)); n != 0 {
		t.Fatalf("stop byte written %d times with no jog", n)
	}
	waitIdleStatus(h)
	jog := h.link.Submit(3, contJog)
	h.waitFor(eventually, "continuous jog at the fake", func() bool { return h.received(isA2(contJog)) == 1 })
	h.link.Realtime(Origin{Client: 3}, jogStop)
	h.waitClosed(jog, eventually, "continuous jog")
	h.link.Realtime(Origin{Client: 3}, jogStop)
	h.waitFor(eventually, "stop byte after the jog ended", func() bool { return h.wire.count(isA1(jogStop)) == 2 })
}

func TestJogWrittenOnlyAtIdle(t *testing.T) {
	h := cfwJogHarness(t, fakemachine.Options{})
	h.m.SetState("Run")
	h.waitFor(eventually, "fresh Run status", func() bool { return h.cache.State() == "Run" })
	queued := time.Now()
	h.waitClosed(h.link.Submit(jogOwner.Client, contJog), eventually, "jog")
	if d := time.Since(queued); d < h.link.cfg.JogQueueMax {
		t.Fatalf("jog refused after %v, before its queue limit", d)
	}
	wantBusyThenJogEnd(t, h, jogOwner.Client)
	if n := h.received(isA2(contJog)); n != 0 {
		t.Fatal("jog written while the machine showed Run")
	}
}

func TestJogKeepaliveOnlyFromOwner(t *testing.T) {
	h := cfwJogHarness(t, fakemachine.Options{})
	jog := h.link.Submit(jogOwner.Client, contJog)
	h.waitFor(eventually, "jog at the fake", func() bool { return h.received(isA2(contJog)) == 1 })
	stopOwner, stopOther := make(chan struct{}), make(chan struct{})
	ownerSent := keepAlive(h, jogOwner, stopOwner)
	otherSent := keepAlive(h, jogOther, stopOther)
	time.Sleep(500 * time.Millisecond)
	close(stopOwner)
	owner := <-ownerSent
	released := time.Now()
	h.waitClosed(jog, eventually, "jog")
	if d := time.Since(released); d > 500*time.Millisecond {
		t.Fatalf("jog ended %v after its owner's last keepalive, want within 500 ms", d)
	}
	if how, _ := h.m.LastJogEnd(); how != "keepalive" {
		t.Fatalf("jog ended by %q, want keepalive", how)
	}
	close(stopOther)
	if other := <-otherSent; other == 0 {
		t.Fatal("the other client sent no keepalive; the test proves nothing")
	}
	if n := h.wire.count(isA1(keepalive)); n != owner {
		t.Fatalf("link wrote %d keepalives, want only the owner's %d", n, owner)
	}
}

func TestOtherClientLineDuringLongJogExpires(t *testing.T) {
	h := cfwJogHarness(t, fakemachine.Options{})
	jog := h.link.Submit(jogOwner.Client, contJog)
	h.waitFor(eventually, "jog at the fake", func() bool { return h.received(isA2(contJog)) == 1 })
	stop := make(chan struct{})
	sent := keepAlive(h, jogOwner, stop)
	time.Sleep(time.Second)
	queued := time.Now()
	step := h.link.Submit(jogOther.Client, "$J X1")
	h.waitClosed(step, 12*time.Second, "other client's step jog")
	if d := time.Since(queued); d < h.link.cfg.QueueMaxWait || d > h.link.cfg.QueueMaxWait+500*time.Millisecond {
		t.Fatalf("step jog refused after %v, want about %v", d, h.link.cfg.QueueMaxWait)
	}
	if got := h.sink.texts(jogOther.Client); !slices.Equal(got, []string{busyReply("queue wait")}) {
		t.Fatalf("other client got %q, want the queue-wait refusal", got)
	}
	if isClosed(jog) {
		t.Fatal("jog ended while its owner held it")
	}
	close(stop)
	<-sent
	h.link.Realtime(jogOwner, jogStop)
	h.waitClosed(jog, eventually, "jog")
	time.Sleep(silence)
	if n := h.received(isA2("$J X1")); n != 0 {
		t.Fatal("the other client's step jog ran after the continuous jog")
	}
}

func TestStopByteIsUrgent(t *testing.T) {
	h := cfwJogHarness(t, fakemachine.Options{})
	jog := h.link.Submit(jogOwner.Client, contJog)
	h.waitFor(eventually, "jog at the fake", func() bool { return h.received(isA2(contJog)) == 1 })
	// A deferred poll is due together with the stop byte: the poll goes
	// first only for frames that are not urgent.
	mark := 0
	h.waitFor(eventually, "stop byte queued with a due deferred poll", func() bool {
		isSet := false
		h.link.do(func() {
			l := h.link
			if l.unanswered != nil || l.poll.isPending {
				return
			}
			mark = h.wire.len()
			l.poll = pollState{isPending: true, isDeferred: true, deadline: time.Now()}
			l.realtime(jogOwner, jogStop)
			isSet = true
		})
		return isSet
	})
	h.waitClosed(jog, eventually, "jog")
	frames, _ := h.wire.since(mark)
	if len(frames) < 2 || !isA1(jogStop)(frames[0]) || !isA1('?')(frames[1]) {
		t.Fatalf("wire after the stop byte was queued: %q, want 0x19 before the due `?`", frames)
	}
}

func TestQueuedJogGetsEndLineOnLinkLoss(t *testing.T) {
	h := cfwJogHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"G4 S1": okReply(time.Second)}})
	h.link.Submit(9, "G4 S1")
	h.waitFor(eventually, "dwell at the fake", func() bool { return h.received(isA2("G4 S1")) == 1 })
	jog := h.link.Submit(jogOwner.Client, contJog)
	h.link.do(func() {})
	h.unplug()
	h.waitClosed(jog, eventually, "queued jog")
	if got := h.sink.texts(jogOwner.Client); !slices.Equal(got, []string{jogEndText}) {
		t.Fatalf("requester got %q, want ^Y after the link-loss broadcast", got)
	}
	if n := h.sink.count(broadcastText(lostLinkText)); n != 1 {
		t.Fatalf("link-loss text broadcast %d times, want 1", n)
	}
}

func TestJogWaitsForStatusAfterPreviousLine(t *testing.T) {
	const move = "G1 X10 F100"
	h := cfwJogHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{move: okReply(0)}})
	// The move answers ok at once but runs on; the cached Idle predates it.
	h.m.SetState("Run")
	submitted := time.Now()
	h.link.Submit(5, move)
	jog := h.link.Submit(jogOwner.Client, contJog)
	time.AfterFunc(150*time.Millisecond, func() { h.m.SetState("Idle") })
	h.waitFor(eventually, "jog at the fake", func() bool { return h.received(isA2(contJog)) == 1 })
	at, _ := h.wroteAt(isA2(contJog))
	if d := at.Sub(submitted); d < 150*time.Millisecond {
		t.Fatalf("jog written %v after submit, while the move still ran", d)
	}
	frames, _ := h.wire.since(0)
	moveAt := slices.IndexFunc(frames, isA2(move))
	jogAt := slices.IndexFunc(frames, isA2(contJog))
	if moveAt < 0 || !slices.ContainsFunc(frames[moveAt:jogAt], isA1('?')) {
		t.Fatalf("no `?` between the move and the jog: %q", frames[moveAt:])
	}
	h.waitClosed(jog, eventually, "jog")
}
