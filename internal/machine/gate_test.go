package machine

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
)

// Gate timings from docs/design.md "Serial writes", stated here so the tests
// check the design rather than whatever the config holds.
const (
	designStatusExpiry = time.Second
	designPollAfterOOB = 40 * time.Millisecond
	designOOBWaitMax   = 100 * time.Millisecond
	designSessionGap   = 50 * time.Millisecond
	// gateSlack absorbs scheduling between a gate opening and the write,
	// generous for a loaded machine under -race.
	gateSlack = 25 * time.Millisecond
)

// newRealisticHarness runs the link against the fake's firmware receive
// model, which loses frames the way the hardware does.
func newRealisticHarness(t *testing.T, opts fakemachine.Options, tune ...func(*Config)) *harness {
	t.Helper()
	opts.RealisticRx = true
	return newHarness(t, opts, tune...)
}

func isPoll(f frame.Frame) bool { return isA1('?')(f) }

func isPriorityLine(f frame.Frame) bool {
	if f.Type != frame.TypeCtrlMulti {
		return false
	}
	switch string(f.Payload) {
	case "abort", "suspend", "resume":
		return true
	default:
		return false
	}
}

func isOutOfBand(f frame.Frame) bool {
	return (f.Type == frame.TypeCtrlSingle && !isPoll(f)) || isCancel(f) || isPriorityLine(f)
}

func isGatedLine(f frame.Frame) bool {
	return (f.Type == frame.TypeCtrlMulti && !isPriorityLine(f)) || f.Type == frame.TypeFileStart
}

// checkOneUnconsumed fails if the link wrote anything while a `?` was
// unanswered, other than an out-of-band frame that had waited the maximum
// since it was queued (the link logs that wait; the queue time is not on
// the wire).
func checkOneUnconsumed(t *testing.T, h *harness) {
	t.Helper()
	frames, at := h.wire.since(0)
	status := h.statusTimes()
	waits := h.outOfBandWaits()
	for _, w := range waits {
		if w < designOOBWaitMax || w > designOOBWaitMax+gateSlack {
			t.Fatalf("out-of-band frame written past an unanswered `?` after waiting %v, want %v (+%v)", w, designOOBWaitMax, gateSlack)
		}
	}
	held := 0
	for i, f := range frames {
		if !isPoll(f) {
			continue
		}
		q := at[i]
		end := q.Add(designStatusExpiry)
		if j := slices.IndexFunc(status, func(s time.Time) bool { return s.After(q) }); j >= 0 && status[j].Before(end) {
			end = status[j]
		}
		for k := i + 1; k < len(frames) && at[k].Before(end); k++ {
			g, d := frames[k], at[k].Sub(q)
			switch {
			case isPoll(g):
				t.Fatalf("second `?` written %v after an unanswered one", d)
			case isGatedLine(g):
				t.Fatalf("%x %q written %v after an unanswered `?`", g.Type, g.Payload, d)
			case isOutOfBand(g):
				held++
			}
		}
	}
	// The link sees each reply after the test does, so it counts at least
	// the out-of-band frames the test saw inside an unanswered window.
	if held > len(waits) {
		t.Fatalf("%d out-of-band frames written past an unanswered `?`, only %d waited for the limit", held, len(waits))
	}
}

// writeTime returns when the n-th (0-based) frame matching match was written.
func (h *harness) writeTime(match func(frame.Frame) bool, n int) (time.Time, bool) {
	frames, at := h.wire.since(0)
	for i, f := range frames {
		if match(f) {
			if n == 0 {
				return at[i], true
			}
			n--
		}
	}
	return time.Time{}, false
}

// nextPoll waits for the link to write a new `?` and returns when it did.
func (h *harness) nextPoll() time.Time {
	h.t.Helper()
	n := h.wire.count(isPoll)
	h.waitFor(eventually, "next poll", func() bool { return h.wire.count(isPoll) > n })
	at, _ := h.writeTime(isPoll, n)
	return at
}

// maxStatusGap is the longest time between status replies (and the window
// edges) from from to to: how stale the cache got.
func (h *harness) maxStatusGap(from, to time.Time) time.Duration {
	last, worst := from, time.Duration(0)
	for _, s := range h.statusTimes() {
		if s.Before(from) || s.After(to) {
			continue
		}
		worst = max(worst, s.Sub(last))
		last = s
	}
	return max(worst, to.Sub(last))
}

func (h *harness) countWritten(mark int, match func(frame.Frame) bool) int {
	frames, _ := h.wire.since(mark)
	n := 0
	for _, f := range frames {
		if match(f) {
			n++
		}
	}
	return n
}

func TestLinkNoFrameAfterUnansweredPoll(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	const rounds = 5
	for i := range rounds {
		h.nextPoll()
		h.waitClosed(h.link.Submit(1, "get wcs"), time.Second, fmt.Sprintf("get wcs %d right after a poll", i))
	}
	if n := h.sink.count(deliveredText(1, "[G54:")); n != rounds {
		t.Fatalf("client got %d WCS replies, want %d", n, rounds)
	}
	checkOneUnconsumed(t, h)
}

func TestPollSkippedWhileStatusUnanswered(t *testing.T) {
	// config-set keeps the firmware deaf for longer than several poll ticks.
	h := newRealisticHarness(t, fakemachine.Options{Busy: map[string]time.Duration{"config-set": 300 * time.Millisecond}},
		func(c *Config) { c.Poll = 50 * time.Millisecond })
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	set := h.link.Submit(1, "config-set sd a b")
	after := h.link.Submit(1, "version")
	h.waitClosed(set, 2*time.Second, "config-set")
	h.waitClosed(after, time.Second, "line after the config-set marker")
	if n := h.sink.count(deliveredText(1, "version = ")); n != 1 {
		t.Fatalf("line after the marker got %d replies, want 1", n)
	}
	checkOneUnconsumed(t, h)
}

func TestRealtimeWaitsForPendingStatus(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	q := h.nextPoll()
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(eventually, "halt text", func() bool { return h.sink.count(broadcastText("ALARM: Abort during cycle")) >= 1 })
	w, _ := h.writeTime(isA1(0x18), 0)
	status := h.statusTimes()
	j := slices.IndexFunc(status, func(s time.Time) bool { return s.After(q) })
	if j < 0 {
		t.Fatal("the poll before the halt was never answered")
	}
	// Well under the out-of-band wait: the reply, not the wait, released it.
	if d := w.Sub(status[j]); d < 0 || d > designOOBWaitMax/2 {
		t.Fatalf("0x18 written %v after the pending status arrived, want right after it", d)
	}
	time.Sleep(haltResend + 100*time.Millisecond)
	if n := h.wire.count(isA1(0x18)); n != 1 {
		t.Fatalf("link wrote 0x18 %d times, want 1 (confirmed at once)", n)
	}
	if s := h.m.State(); s != "Alarm" {
		t.Fatalf("fake state %q, want Alarm", s)
	}
}

// pollsRightAfterHalt counts `?` written less than PollAfterOutOfBand after
// a 0x18 that no B5 shortly preceded (after a B5 the 0x18 follows 50 ms
// later and may fall inside a poll's 40 ms deferral, which is capped).
func pollsRightAfterHalt(h *harness) int {
	frames, at := h.wire.since(0)
	n := 0
	lastHalt, lastB5 := -1, -1
	for i, f := range frames {
		switch {
		case isA1(0x18)(f):
			lastHalt = i
		case isCancel(f):
			lastB5 = i
		case isPoll(f) && lastHalt >= 0:
			afterB5 := lastB5 >= 0 && at[lastHalt].Sub(at[lastB5]) < 2*cancelGap
			if !afterB5 && at[i].Sub(at[lastHalt]) < designPollAfterOOB-2*time.Millisecond {
				n++
			}
		}
	}
	return n
}

func TestPollDeferredNotSkippedAfterOutOfBand(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	// The halt is never confirmed, so its loop keeps writing every 200 ms.
	h.m.DropNext(isA1(0x18), 1000)
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	// Start the halt just before a poll tick, so both tick in phase.
	q := h.nextPoll()
	time.Sleep(time.Until(q.Add(DefaultConfig().Poll - 20*time.Millisecond)))
	polls := h.wire.count(isPoll)
	start := time.Now()
	h.link.Realtime(testOrigin, 0x18)
	const window = 2 * time.Second
	time.Sleep(window)
	if n := h.wire.count(isPoll) - polls; n < 8 {
		t.Fatalf("link wrote %d polls in %v during the halt loop, want at least 8", n, window)
	}
	if gap := h.maxStatusGap(start, time.Now()); gap > 500*time.Millisecond {
		t.Fatalf("status went %v without an update during the halt loop", gap)
	}
	if n := pollsRightAfterHalt(h); n != 0 {
		t.Fatalf("%d polls written within %v of a 0x18", n, designPollAfterOOB)
	}
	checkOneUnconsumed(t, h)
}

func TestHaltConfirmedByStatusWhenHaltTextLost(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	h.dropInbound(textIs0x90("ALARM: Abort during cycle"))
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	q := h.nextPoll()
	time.Sleep(time.Until(q.Add(DefaultConfig().Poll - 20*time.Millisecond)))
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(eventually, "fake in Alarm", func() bool { return h.m.State() == "Alarm" })
	h.waitFor(time.Second, "halt confirmed by status", func() bool {
		s, err := h.link.Open(context.Background(), 1)
		if err != nil {
			return false
		}
		s.Close(false)
		return true
	})
	if n := h.wire.count(isA1(0x18)); n > 2 {
		t.Fatalf("link wrote 0x18 %d times before the Alarm status confirmed it", n)
	}
	checkOneUnconsumed(t, h)
}

func textIs0x90(prefix string) func(frame.Frame) bool {
	return func(f frame.Frame) bool { return textIs(prefix)(record{f: f}) }
}

func TestPollsContinueUnderKeepaliveStream(t *testing.T) {
	const keepalive = 0x1A
	h := newRealisticHarness(t, fakemachine.Options{})
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	polls := h.wire.count(isPoll)
	start := time.Now()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(30 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				h.link.Realtime(testOrigin, keepalive)
			}
		}
	}()
	const window = 2 * time.Second
	time.Sleep(window)
	close(stop)
	wg.Wait()
	if n := h.wire.count(isPoll) - polls; n < 8 {
		t.Fatalf("link wrote %d polls in %v under the keepalive stream, want at least 8", n, window)
	}
	if gap := h.maxStatusGap(start, time.Now()); gap > 500*time.Millisecond {
		t.Fatalf("status went %v without an update under the keepalive stream", gap)
	}
	time.Sleep(silence)
	if w, r := h.wire.count(isA1(keepalive)), h.received(isA1(keepalive)); w != r {
		t.Fatalf("link wrote %d keepalives, fake read %d", w, r)
	}
	checkOneUnconsumed(t, h)
}

func TestB5GatedLikeRealtime(t *testing.T) {
	// A busy handler keeps the `?` written during it unanswered across the
	// halt loop's first tick, whose B5 must then wait like any out-of-band
	// frame.
	h := newRealisticHarness(t, fakemachine.Options{Busy: map[string]time.Duration{"config-set": 600 * time.Millisecond}},
		func(c *Config) { c.Poll = 50 * time.Millisecond })
	h.m.DropNext(isA1(0x18), 1000)
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	h.link.Submit(1, "config-set sd a b")
	h.waitFor(eventually, "config-set at the fake", func() bool { return h.received(hasA2Prefix("config-set")) == 1 })
	mark := h.wire.len()
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(eventually, "two halt-loop B5", func() bool { return h.countWritten(mark, isCancel) >= 2 })
	time.Sleep(2 * cancelGap)
	frames, at := h.wire.since(mark)
	checkB5Spacing(t, frames, at)
	checkOneUnconsumed(t, h)
}

func TestHaltNotStarvedWhenStatusNeverAnswered(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	// As during a transfer nobody tracks: `?` and 0x18 are never answered.
	h.m.DropNext(isPoll, 1000)
	h.m.DropNext(isA1(0x18), 1000)
	h.nextPoll()
	start := time.Now()
	h.link.Realtime(testOrigin, 0x18)
	limit := designOOBWaitMax + DefaultConfig().Pace + 3*gateSlack
	h.waitFor(eventually, "first 0x18", func() bool { return h.wire.count(isA1(0x18)) >= 1 })
	if w, _ := h.writeTime(isA1(0x18), 0); w.Sub(start) > limit {
		t.Fatalf("0x18 written %v after the halt, want within %v", w.Sub(start), limit)
	}
	// The link-up B5 came first; the loop's first tick writes the next.
	h.waitFor(eventually, "halt-loop B5", func() bool { return h.wire.count(isCancel) >= 2 })
	b5, _ := h.writeTime(isCancel, 1)
	if d := b5.Sub(start); d < haltResend-gateSlack || d > haltResend+limit {
		t.Fatalf("halt-loop B5 written %v after the halt, want within %v of its %v tick", d, limit, haltResend)
	}
	h.waitFor(eventually, "0x18 after the B5", func() bool {
		w, ok := h.writeTime(isA1(0x18), 1)
		return ok && w.After(b5)
	})
	frames, at := h.wire.since(0)
	for i, f := range frames {
		if !at[i].After(b5) || !isA1(0x18)(f) {
			continue
		}
		if d := at[i].Sub(b5); d < cancelGap || d > cancelGap+limit {
			t.Fatalf("0x18 written %v after the halt-loop B5, want %v to %v", d, cancelGap, cancelGap+limit)
		}
		break
	}
}

func TestA2WaitsAfterSessionEnds(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	// Past the link-up B5's gap, which would hold any write anyway.
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	s, err := h.link.Open(context.Background(), 1)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	s.Close(false)
	ended := time.Now()
	h.waitClosed(h.link.Submit(1, "version"), eventually, "version after the session")
	w, ok := h.writeTime(isA2("version"), 0)
	if !ok {
		t.Fatal("version never written")
	}
	if d := w.Sub(ended); d < designSessionGap-5*time.Millisecond {
		t.Fatalf("version written %v after the session ended, want >= %v", d, designSessionGap)
	}
}

func TestHaltDuringBusyHandlerConfirmedWithinOneResend(t *testing.T) {
	const busy = 300 * time.Millisecond
	h := newRealisticHarness(t, fakemachine.Options{Busy: map[string]time.Duration{"config-set": busy}})
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	h.nextPoll()
	n := len(h.statusTimes())
	h.waitFor(eventually, "status for that poll", func() bool { return len(h.statusTimes()) > n })
	set := h.link.Submit(1, "config-set sd a b")
	h.waitFor(eventually, "config-set at the fake", func() bool { return h.received(hasA2Prefix("config-set")) == 1 })
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(eventually, "halt confirmed", func() bool {
		s, err := h.link.Open(context.Background(), 1)
		if err != nil {
			return false
		}
		s.Close(false)
		return true
	})
	if n := h.wire.count(isA1(0x18)); n > 2 {
		t.Fatalf("link wrote 0x18 %d times, want at most one re-send", n)
	}
	h.waitClosed(set, eventually, "config-set")
	checkOneUnconsumed(t, h)
}

func TestLongOutputWithPollsLosesNothing(t *testing.T) {
	// A get wcs-like reply: 15 frames keep the firmware transmitting for
	// several poll ticks.
	var wcs []frame.Frame
	for i := range 15 {
		wcs = append(wcs, frame.Text(fmt.Sprintf("[G%d:0.0000,0.0000,0.0000,0.0000,0.0000]\n", 54+i)))
	}
	h := newRealisticHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{"get wcs": {Frames: wcs}}},
		func(c *Config) { c.Poll = 50 * time.Millisecond })
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	const rounds = 10
	for i := range rounds {
		h.waitClosed(h.link.Submit(1, "get wcs"), time.Second, fmt.Sprintf("get wcs %d", i))
	}
	if n := h.sink.count(func(r record) bool { return r.client == 1 && r.f.Type == frame.TypeText }); n != rounds*len(wcs) {
		t.Fatalf("client got %d output frames, want %d", n, rounds*len(wcs))
	}
	checkOneUnconsumed(t, h)
}

func TestLineWaitsAfterPriorityLine(t *testing.T) {
	// abort's handler and reply keep the firmware from reading for a while;
	// a line written right behind it would be truncated in the FIFO.
	h := newRealisticHarness(t, fakemachine.Options{Busy: map[string]time.Duration{"abort": 20 * time.Millisecond}})
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	h.nextPoll()
	n := len(h.statusTimes())
	h.waitFor(eventually, "status for that poll", func() bool { return len(h.statusTimes()) > n })
	h.link.Priority(Origin{Client: 2}, "abort")
	h.waitClosed(h.link.Submit(1, "get wcs"), time.Second, "get wcs behind abort")
	if n := h.received(hasA2Prefix("get wcs\n")); n != 1 {
		t.Fatalf("fake read the line %d times, want 1", n)
	}
	if n := h.sink.count(deliveredText(1, "[G54:")); n != 1 {
		t.Fatalf("client got %d WCS replies, want 1 (ended on its marker)", n)
	}
	a, _ := h.writeTime(isA2("abort"), 0)
	g, _ := h.writeTime(hasA2Prefix("get wcs\n"), 0)
	if d := g.Sub(a); d < designPollAfterOOB {
		t.Fatalf("line written %v after abort, want >= %v", d, designPollAfterOOB)
	}
	checkOneUnconsumed(t, h)
}

func TestHaltBehindQueuedStatusDuringBusyHandler(t *testing.T) {
	// The `?` reaches the busy firmware's FIFO first, so the 0x18 written
	// after the out-of-band wait overruns it; re-sends must still get
	// through once the handler returns.
	const busy = 300 * time.Millisecond
	h := newRealisticHarness(t, fakemachine.Options{Busy: map[string]time.Duration{"config-set": busy}})
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	h.nextPoll()
	n := len(h.statusTimes())
	h.waitFor(eventually, "status for that poll", func() bool { return len(h.statusTimes()) > n })
	set := h.link.Submit(1, "config-set sd a b")
	h.waitFor(eventually, "config-set at the fake", func() bool { return h.received(hasA2Prefix("config-set")) == 1 })
	h.nextPoll()
	start := time.Now()
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(busy+600*time.Millisecond, "halt confirmed", func() bool {
		return h.sink.count(broadcastText("ALARM: Abort during cycle")) >= 1
	})
	took := time.Since(start)
	t.Logf("halt confirmed %v after the press, %d writes of 0x18", took, h.wire.count(isA1(0x18)))
	if n := h.wire.count(isA1(0x18)); n > 3 {
		t.Fatalf("link wrote 0x18 %d times in %v, want at most 3", n, took)
	}
	h.waitClosed(set, eventually, "config-set")
	checkOneUnconsumed(t, h)
}

func TestLinesNotStarvedByKeepaliveStream(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	h.waitFor(eventually, "first status", func() bool { return h.cache.State() != "" })
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(30 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				h.link.Realtime(testOrigin, 0x1A)
			}
		}
	}()
	defer func() {
		close(stop)
		wg.Wait()
	}()
	time.Sleep(100 * time.Millisecond)
	// Besides the 40 ms hold the line may meet one status reply (gated) and
	// the pacing gap.
	const statusReply = 50 * time.Millisecond
	limit := designPollAfterOOB + statusReply + DefaultConfig().Pace + gateSlack
	start := time.Now()
	h.waitClosed(h.link.Submit(1, "version"), eventually, "version under the keepalive stream")
	w, ok := h.writeTime(isA2("version"), 0)
	if !ok {
		t.Fatal("version never written")
	}
	if d := w.Sub(start); d > limit {
		t.Fatalf("version written %v after Submit under the keepalive stream, want within %v", d, limit)
	}
	if n := h.sink.count(deliveredText(1, "version = ")); n != 1 {
		t.Fatalf("version got %d replies, want 1", n)
	}
	checkOneUnconsumed(t, h)
}
