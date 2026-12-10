package machine

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
	"github.com/V2arK/carvera-gateway/internal/trace"
)

// Diagnose timings from docs/design.md "Switch state (diagnose)".
const (
	designDiagFresh   = 400 * time.Millisecond
	designPushWithin  = time.Second
	designPollDiag    = 500 * time.Millisecond
	designDwell       = 30 * time.Second
	designRequestWait = 2 * time.Second
	// testRefresh shortens the 10 s slow refresh for the refresh tests.
	testRefresh = 300 * time.Millisecond
)

func syncClients(c *Config) { c.SyncClients = true }

func refreshEvery(d time.Duration) func(*Config) {
	return func(c *Config) { c.DiagRefresh = d }
}

var isDiagWrite = isA2("diagnose")

// diagTo matches an 82 frame delivered to client whose payload contains part.
func diagTo(client uint64, part string) func(record) bool {
	return func(r record) bool {
		return !r.broadcast && r.client == client && r.f.Type == frame.TypeDiag &&
			strings.Contains(string(r.f.Payload), part)
	}
}

func anyDiag(r record) bool { return r.f.Type == frame.TypeDiag }

// diagnose asks for client's diagnose reply and waits for its n-th one.
func (h *harness) diagnose(client uint64, n int) {
	h.t.Helper()
	h.link.Diagnose(client)
	h.waitFor(eventually, "diagnose reply", func() bool { return h.sink.count(diagTo(client, "")) >= n })
}

// pollDiagnose asks for client's diagnose every interval until the test ends,
// as an app does while its diagnose popup is open.
func (h *harness) pollDiagnose(client uint64, interval time.Duration) {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		tick := time.NewTicker(interval)
		defer tick.Stop()
		for {
			h.link.Diagnose(client)
			select {
			case <-tick.C:
			case <-stop:
				return
			}
		}
	})
	h.t.Cleanup(func() {
		close(stop)
		wg.Wait()
	})
}

func TestDiagSyncPushesSwitchChangeToOtherClient(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{}, syncClients)
	h.link.Join(1)
	h.link.Join(2)
	h.waitFor(eventually, "first push", func() bool { return h.sink.count(diagTo(2, "|L:0,")) == 1 })
	time.Sleep(silence)
	mark := h.wire.len()
	start := time.Now()
	h.waitClosed(h.link.Submit(1, "M821"), eventually, "M821")
	h.waitFor(eventually, "push with the light on", func() bool { return h.sink.count(diagTo(2, "|L:1,")) == 1 })
	if el := time.Since(start); el > designPushWithin {
		t.Fatalf("other client saw the light %v after M821 was sent, want within %v", el, designPushWithin)
	}
	time.Sleep(silence)
	if n := h.countWritten(mark, isDiagWrite); n != 1 {
		t.Fatalf("gateway wrote %d diagnose reads, want 1", n)
	}
	if n := h.sink.count(diagTo(1, "|L:1,")); n != 1 {
		t.Fatalf("sender got %d pushes with the light on, want 1", n)
	}
}

func TestDiagSyncOffNoPushOrTriggeredRead(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	h.link.Join(1)
	h.link.Join(2)
	h.waitClosed(h.link.Submit(1, "M821"), eventually, "M821")
	time.Sleep(time.Second)
	if n := h.wire.count(isDiagWrite); n != 0 {
		t.Fatalf("gateway wrote %d diagnose reads without -sync-clients, want 0", n)
	}
	if n := h.sink.count(anyDiag); n != 0 {
		t.Fatalf("clients got %d unsolicited 82 frames, want 0", n)
	}
	// A client joining once a frame is cached does not get it either.
	h.diagnose(1, 1)
	h.link.Join(3)
	time.Sleep(silence)
	if n := h.sink.count(diagTo(3, "")); n != 0 {
		t.Fatalf("joining client got %d cached 82 frames without -sync-clients, want 0", n)
	}
}

func TestDiagConcurrentRequestsShareOneRead(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	for c := uint64(1); c <= 3; c++ {
		h.link.Diagnose(c)
	}
	for c := uint64(1); c <= 3; c++ {
		h.waitFor(eventually, "reply", func() bool { return h.sink.count(diagTo(c, "")) == 1 })
	}
	time.Sleep(silence)
	if n := h.wire.count(isDiagWrite); n != 1 {
		t.Fatalf("gateway wrote %d diagnose reads for three requests, want 1", n)
	}
	for c := uint64(1); c <= 3; c++ {
		if n := h.sink.count(diagTo(c, "")); n != 1 {
			t.Fatalf("client %d got %d replies, want 1", c, n)
		}
	}
}

func TestDiagDuplicatePendingRequestDropped(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{Busy: map[string]time.Duration{"diagnose": 200 * time.Millisecond}})
	h.link.Diagnose(1)
	h.link.Diagnose(1)
	h.waitFor(eventually, "reply", func() bool { return h.sink.count(diagTo(1, "")) == 1 })
	time.Sleep(designRequestWait)
	if n := h.sink.count(diagTo(1, "")); n != 1 {
		t.Fatalf("client got %d replies to a request and its duplicate, want 1", n)
	}
	if n := h.wire.count(isDiagWrite); n != 1 {
		t.Fatalf("gateway wrote %d diagnose reads, want 1", n)
	}
}

func TestDiagReplyIncludesClientsOwnSwitchChange(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{Busy: map[string]time.Duration{"M821": 250 * time.Millisecond}})
	h.diagnose(1, 1)
	// The cache is clean and fresh, but the client's own M821 is still in
	// flight when it asks.
	h.link.Submit(1, "M821")
	h.link.Diagnose(1)
	h.waitFor(eventually, "second reply", func() bool { return h.sink.count(diagTo(1, "")) == 2 })
	if n := h.sink.count(diagTo(1, "|L:1,")); n != 1 {
		t.Fatalf("reply after the client's own M821 does not show the light on")
	}
}

func TestDiagFreshCleanCacheServedWithoutWrite(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	h.diagnose(1, 1)
	answered := time.Now()
	mark := h.wire.len()
	h.diagnose(2, 1)
	if el := time.Since(answered); el >= designDiagFresh {
		t.Fatalf("second request answered %v after the first, past the %v freshness", el, designDiagFresh)
	}
	time.Sleep(silence)
	if n := h.countWritten(mark, isDiagWrite); n != 0 {
		t.Fatalf("gateway wrote %d diagnose reads for a fresh clean cache, want 0", n)
	}
}

func TestDiagSpontaneousEndstopSeenByPollingClient(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	h.pollDiagnose(1, designPollDiag)
	h.waitFor(eventually, "first reply", func() bool { return h.sink.count(diagTo(1, "")) >= 1 })
	time.Sleep(designPollDiag)
	h.m.SetDiag("E", "1,0,0,0,0,0,0,0")
	start := time.Now()
	h.waitFor(eventually, "endstop", func() bool { return h.sink.count(diagTo(1, "|E:1,")) >= 1 })
	if el := time.Since(start); el > time.Second {
		t.Fatalf("endstop change seen after %v, want within 1s", el)
	}
}

func TestDiagDuringTransferServedFromCache(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	h.diagnose(1, 1)
	// Stale, so only the session keeps the gateway from reading.
	time.Sleep(designDiagFresh + 100*time.Millisecond)
	s := h.openWhenFree(9)
	defer s.Close(false)
	mark := h.wire.len()
	start := time.Now()
	h.diagnose(1, 2)
	if el := time.Since(start); el > designRequestWait/2 {
		t.Fatalf("request during a transfer answered after %v, want at once from the cache", el)
	}
	time.Sleep(silence)
	if n := h.countWritten(mark, isDiagWrite); n != 0 {
		t.Fatalf("gateway wrote %d diagnose reads during a transfer, want 0", n)
	}
}

func TestDiagDwellKeepsOneOutstandingReadAndAbort(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	h.diagnose(1, 1)
	time.Sleep(designDiagFresh)
	mark := h.wire.len()
	replies := h.sink.count(diagTo(1, ""))
	h.m.HoldConsole(designDwell)
	start := time.Now()
	h.pollDiagnose(1, designPollDiag)
	// Late in the dwell, when stacked reads would long have filled the ring.
	time.Sleep(2 * designDwell / 3)
	h.link.Priority(testOrigin, "abort")
	time.Sleep(time.Until(start.Add(designDwell - silence)))
	if n := h.countWritten(mark, isDiagWrite); n != 1 {
		t.Fatalf("gateway wrote %d diagnose lines during a %v dwell, want 1", n, designDwell)
	}
	// Requests are still answered, from the cache, 2 s after each.
	if n := h.sink.count(diagTo(1, "")) - replies; n < int(designDwell/designRequestWait)/2 {
		t.Fatalf("polling client got %d replies during the dwell, want them answered from the cache", n)
	}
	h.waitFor(eventually, "abort run after the dwell", func() bool {
		return h.sink.count(broadcastText("Not currently playing")) >= 1
	})
	if n := h.m.ConsoleDropped(); n != 0 {
		t.Fatalf("console ring dropped %d lines", n)
	}
}

func TestDiagLateReplyOnlyUpdatesCache(t *testing.T) {
	const late = "{S:0,0|L:1,0|V:0,0|F:0,0|G:0,0,0,0,0|T:0|C:0|E:0,0,0,0,0,0,0,0|P:0,0|I:0|RSSI:-60}\n"
	h := newRealisticHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{
		"diagnose": {Delay: time.Second, Frames: []frame.Frame{{Type: frame.TypeDiag, Payload: []byte(late)}}},
	}})
	h.link.Join(2)
	h.link.Diagnose(1)
	h.waitFor(eventually, "read written", func() bool { return h.received(isDiagWrite) == 1 })
	// The read ends as a transaction after 500 ms; the next line goes and is
	// still in flight when the late 82 arrives, because its reply follows.
	time.Sleep(600 * time.Millisecond)
	h.waitClosed(h.link.Submit(2, "version"), eventually, "version")
	if n := h.sink.count(deliveredText(2, "version = ")); n != 1 {
		t.Fatalf("version reply delivered %d times to its client, want 1", n)
	}
	if n := h.sink.count(func(r record) bool { return r.f.Type == frame.TypeDiag && r.client != 1 }); n != 0 {
		t.Fatalf("late 82 went to %d records other than the requester", n)
	}
	h.waitFor(eventually, "requester's reply", func() bool { return h.sink.count(diagTo(1, "|L:1,")) == 1 })
	// The cache holds the late frame: a new request is answered from it.
	mark := h.wire.len()
	h.diagnose(3, 1)
	if n := h.sink.count(diagTo(3, "|L:1,")); n != 1 || h.countWritten(mark, isDiagWrite) != 0 {
		t.Fatalf("late 82 not served from the cache")
	}
}

func TestDiagRSSIOnlyChangeNotPushed(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{}, syncClients, refreshEvery(testRefresh))
	h.link.Join(1)
	h.link.Join(2)
	h.waitFor(eventually, "first pushes", func() bool { return h.sink.count(anyDiag) == 2 })
	reads := h.m.Diagnoses()
	h.m.SetDiag("RSSI", "-42")
	h.waitFor(eventually, "two refresh reads", func() bool { return h.m.Diagnoses() >= reads+2 })
	time.Sleep(silence)
	if n := h.sink.count(anyDiag); n != 2 {
		t.Fatalf("clients got %d 82 frames after an RSSI-only change, want only the 2 first pushes", n)
	}
}

func TestDiagRefreshCatchesSpontaneousFanChange(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{}, syncClients, refreshEvery(testRefresh))
	h.link.Join(1)
	h.link.Join(2)
	h.waitFor(eventually, "first pushes", func() bool { return h.sink.count(anyDiag) == 2 })
	h.m.SetDiag("F", "1,80")
	for c := uint64(1); c <= 2; c++ {
		h.waitFor(eventually, "fan push", func() bool { return h.sink.count(diagTo(c, "|F:1,80|")) == 1 })
	}
}

func TestDiagWhilePlayingOnlyRequestsRead(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{}, syncClients)
	h.m.SetPlaying(true)
	h.waitFor(eventually, "playing status", func() bool {
		p, ok := h.cache.Last()
		return ok && strings.Contains(string(p), "|P:")
	})
	h.link.Join(1)
	h.diagnose(1, 1)
	mark := h.wire.len()
	h.waitClosed(h.link.Submit(1, "M821"), eventually, "M821")
	time.Sleep(time.Second)
	if n := h.countWritten(mark, isDiagWrite); n != 0 {
		t.Fatalf("gateway wrote %d triggered reads while a job plays, want 0", n)
	}
	h.diagnose(1, 2)
	if n := h.countWritten(mark, isDiagWrite); n != 1 {
		t.Fatalf("gateway wrote %d reads for a client request while a job plays, want 1", n)
	}
	if n := h.sink.count(diagTo(1, "|L:1,")); n != 1 {
		t.Fatal("request reply does not show the light on")
	}
}

// Tests for stock diagnose reads during a job (docs/design.md "Switch state
// (diagnose)").

// stockJobRefreshWait spans several test refresh periods.
const stockJobRefreshWait = 5 * testRefresh

func TestStockDiagRefreshPausedWhileJobPlays(t *testing.T) {
	h := newJobHarness(t, bothFirmwares[0], fakemachine.Options{}, syncClients, refreshEvery(testRefresh))
	h.link.Join(1)
	time.Sleep(stockJobRefreshWait)
	if n := h.wire.count(isDiagWrite); n != 0 {
		t.Fatalf("gateway wrote %d slow-refresh reads while a job plays, want 0", n)
	}
	h.m.StopJob()
	h.waitState("Idle")
	h.waitFor(eventually, "read after the job", func() bool { return h.wire.count(isDiagWrite) >= 1 })
	h.waitFor(eventually, "push after the job", func() bool { return h.sink.count(diagTo(1, "")) == 1 })
}

func TestStockDiagRequestReadsWhileJobPlays(t *testing.T) {
	h := newJobHarness(t, bothFirmwares[0], fakemachine.Options{}, syncClients, refreshEvery(testRefresh))
	h.link.Join(1)
	h.diagnose(1, 1)
	if n := h.wire.count(isDiagWrite); n != 1 {
		t.Fatalf("gateway wrote %d reads for a client request while a job plays, want 1", n)
	}
	time.Sleep(stockJobRefreshWait)
	if n := h.wire.count(isDiagWrite); n != 1 {
		t.Fatalf("gateway wrote %d reads after the request while a job plays, want only its 1", n)
	}
}

func TestDiagJoinDuringJobGetsCachedFrameWithoutRead(t *testing.T) {
	for _, fw := range bothFirmwares {
		t.Run(fw.name, func(t *testing.T) {
			h := newJobHarness(t, fw, fakemachine.Options{}, syncClients)
			h.link.Join(1)
			h.diagnose(1, 1)
			isRead := func(f frame.Frame) bool { return isStarWrite(f) || isDiagWrite(f) }
			mark := h.wire.len()
			h.link.Join(2)
			h.waitFor(designPushWithin, "cached frame for the joining client", func() bool { return h.sink.count(diagTo(2, "")) == 1 })
			time.Sleep(silence)
			if n := h.countWritten(mark, isRead); n != 0 {
				t.Fatalf("gateway wrote %d diagnose reads for a client joining mid-job, want 0", n)
			}
		})
	}
}

func TestStockDiagExpiryWhileJobPlaysNotReissued(t *testing.T) {
	// Past the request's wait, so no request is pending at the expiry.
	const expiry = designRequestWait + 500*time.Millisecond
	h := newJobHarness(t, bothFirmwares[0], fakemachine.Options{}, syncClients, refreshEvery(testRefresh),
		func(c *Config) { c.DiagReadExpiry = expiry })
	h.link.Join(1)
	h.m.DropNext(isDiagWrite, 1)
	h.link.Diagnose(1)
	h.waitFor(eventually, "lost read written", func() bool { return h.wire.count(isDiagWrite) == 1 })
	h.waitFor(eventually, "expiry logged", func() bool { return h.logCount(diagExpiredPlayingMessage) == 1 })
	if n := h.warningCount(diagExpiredMessage); n != 0 {
		t.Fatalf("got %d expiry warnings while a job plays, want 0", n)
	}
	if attrs := h.logAttrs(diagExpiredPlayingMessage); !strings.Contains(attrs[0], "status=P:") {
		t.Fatalf("expiry log %q does not carry the P: field", attrs[0])
	}
	time.Sleep(stockJobRefreshWait)
	if n := h.wire.count(isDiagWrite); n != 1 {
		t.Fatalf("gateway wrote %d reads after the expiry with no request, want 0", n-1)
	}
	// The next client request reads again.
	h.diagnose(2, 1)
	if n := h.wire.count(isDiagWrite); n != 2 {
		t.Fatalf("gateway wrote %d reads after a request following the expiry, want 2", n)
	}
}

func TestStockDiagExpiryWhenIdleStillWarns(t *testing.T) {
	const expiry = time.Second
	h := newHarness(t, fakemachine.Options{}, func(c *Config) { c.DiagReadExpiry = expiry })
	h.waitKind(proto.FirmwareStock)
	h.m.DropNext(isDiagWrite, 1)
	h.link.Diagnose(1)
	h.waitFor(eventually, "expiry warning", func() bool { return h.warningCount(diagExpiredMessage) == 1 })
	if n := h.logCount(diagExpiredPlayingMessage); n != 0 {
		t.Fatalf("got %d in-job expiry logs with no job, want 0", n)
	}
}

func TestDiagNoReadsWithoutClients(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{}, syncClients, refreshEvery(100*time.Millisecond))
	h.waitClosed(h.link.Submit(1, "M821"), eventually, "M821")
	time.Sleep(time.Second)
	if n := h.wire.count(isDiagWrite); n != 0 {
		t.Fatalf("gateway wrote %d diagnose reads with no client connected, want 0", n)
	}
	// One joining client is enough to start reading.
	h.link.Join(1)
	h.waitFor(eventually, "read once a client joined", func() bool { return h.wire.count(isDiagWrite) >= 1 })
	h.link.Forget(1)
	time.Sleep(silence)
	n := h.wire.count(isDiagWrite)
	time.Sleep(time.Second)
	if m := h.wire.count(isDiagWrite); m != n {
		t.Fatalf("gateway wrote %d reads after the last client left, want 0", m-n)
	}
}

func TestDiagReadTracedAsGateway(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.log")
	tr, err := trace.Open(path, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, fakemachine.Options{}, func(c *Config) { c.Tracer = tr })
	h.diagnose(7, 1)
	h.stop()
	tr.Close()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var reads int
	for l := range strings.SplitSeq(string(data), "\n") {
		if f := strings.Fields(l); len(f) > 3 && f[1] == ">" && f[3] == "A2" && strings.Contains(l, "diagnose") {
			if f[2] != trace.OriginGateway {
				t.Fatalf("diagnose read traced with origin %q, want %q: %q", f[2], trace.OriginGateway, l)
			}
			reads++
		}
	}
	if reads != 1 {
		t.Fatalf("trace has %d diagnose writes, want 1:\n%s", reads, data)
	}
}

func TestDiagSubmittedDiagnoseUsesCacheWithoutStallingQueue(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	h.waitClosed(h.link.Submit(1, "diagnose"), time.Second, "submitted diagnose")
	h.waitFor(eventually, "reply", func() bool { return h.sink.count(diagTo(1, "")) == 1 })
	h.waitClosed(h.link.Submit(1, "version"), time.Second, "version after diagnose")
	if n := h.wire.count(isDiagWrite); n != 1 {
		t.Fatalf("gateway wrote %d diagnose reads, want 1", n)
	}
}

// outstandingRead leaves one gateway read unanswered behind a console hold.
func (h *harness) outstandingRead() {
	h.t.Helper()
	h.m.HoldConsole(time.Hour)
	h.link.Diagnose(1)
	h.waitFor(eventually, "held read written", func() bool { return h.wire.count(isDiagWrite) == 1 })
	time.Sleep(silence)
	h.link.Diagnose(2)
	time.Sleep(silence)
	if n := h.wire.count(isDiagWrite); n != 1 {
		h.t.Fatalf("gateway wrote %d reads with one outstanding, want 1", n)
	}
}

func TestDiagHaltReleasesOutstandingRead(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	h.outstandingRead()
	h.link.Realtime(testOrigin, 0x18)
	h.waitFor(eventually, "read after the halt", func() bool { return h.wire.count(isDiagWrite) == 2 })
}

func TestDiagReopenReleasesOutstandingRead(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	h.outstandingRead()
	h.unplug()
	h.waitFor(eventually, "link down", func() bool { return !h.link.Up() })
	h.replug()
	h.waitFor(eventually, "link up", h.link.Up)
	h.link.Diagnose(3)
	h.waitFor(eventually, "read after the reopen", func() bool { return h.wire.count(isDiagWrite) == 2 })
}

func TestDiagReadExpiryReleasesOutstandingRead(t *testing.T) {
	const expiry = 1500 * time.Millisecond
	h := newRealisticHarness(t, fakemachine.Options{}, func(c *Config) { c.DiagReadExpiry = expiry })
	h.m.HoldConsole(time.Hour)
	h.link.Diagnose(1)
	h.waitFor(eventually, "held read written", func() bool { return h.wire.count(isDiagWrite) == 1 })
	first, _ := h.writeTime(isDiagWrite, 0)
	time.Sleep(designPollDiag)
	h.link.Diagnose(2)
	h.waitFor(eventually, "read after the expiry", func() bool { return h.wire.count(isDiagWrite) == 2 })
	second, _ := h.writeTime(isDiagWrite, 1)
	if d := second.Sub(first); d < expiry {
		t.Fatalf("second read written %v after the first, before the %v expiry", d, expiry)
	}
}

func TestDiagZeroRefreshDoesNotLoop(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{}, syncClients, refreshEvery(0))
	h.link.Join(1)
	h.waitFor(eventually, "first push", func() bool { return h.sink.count(diagTo(1, "")) == 1 })
	time.Sleep(silence)
	n := h.wire.count(isDiagWrite)
	time.Sleep(time.Second)
	if m := h.wire.count(isDiagWrite); m != n {
		t.Fatalf("gateway wrote %d reads with the refresh off and nothing changing, want 0", m-n)
	}
}

func TestDiagReplyAfterOwnPriorityLineNotStale(t *testing.T) {
	h := newRealisticHarness(t, fakemachine.Options{})
	h.diagnose(1, 1)
	h.m.SetDiag("E", "1,0,0,0,0,0,0,0")
	h.link.Priority(Origin{Client: 1}, "abort")
	h.link.Diagnose(1)
	h.waitFor(eventually, "second reply", func() bool { return h.sink.count(diagTo(1, "")) == 2 })
	if n := h.sink.count(diagTo(1, "|E:1,")); n != 1 {
		t.Fatal("reply after the client's abort is the frame cached before it")
	}
}

func TestDiagFrameDuringSessionPushedAfterIt(t *testing.T) {
	const hold = 1500 * time.Millisecond
	h := newRealisticHarness(t, fakemachine.Options{}, syncClients)
	h.link.Join(1)
	h.link.Join(2)
	h.waitFor(eventually, "first pushes", func() bool { return h.sink.count(anyDiag) == 2 })
	time.Sleep(designDiagFresh + 100*time.Millisecond)
	h.m.HoldConsole(hold)
	held := time.Now()
	h.link.Diagnose(3)
	h.waitFor(eventually, "held read written", func() bool { return h.wire.count(isDiagWrite) == 2 })
	h.m.SetDiag("L", "1,0")
	s := h.openWhenFree(9)
	// The held read's 82 arrives while the session runs.
	time.Sleep(time.Until(held.Add(hold + 2*silence)))
	for c := uint64(1); c <= 2; c++ {
		if n := h.sink.count(diagTo(c, "|L:1,")); n != 0 {
			t.Fatalf("client %d got a push during a transfer session", c)
		}
	}
	s.Close(false)
	for c := uint64(1); c <= 2; c++ {
		h.waitFor(eventually, "push after the session", func() bool { return h.sink.count(diagTo(c, "|L:1,")) == 1 })
	}
}

// Tests for diagnose reads by the A1 byte `*` on Community Firmware
// (docs/design.md "Community Firmware support", rule 4).

const (
	// designStarReadExpiry is how long an unanswered `*` blocks the next read.
	designStarReadExpiry = time.Second
	// starAnswerWithin bounds a request answered by a `*` read: no line to
	// wait for, only the out-of-band gate and the fake's reply.
	starAnswerWithin = 200 * time.Millisecond
)

var isStarWrite = isA1('*')

func TestCFWDiagnoseReadIsStar(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{}))
	h.waitKind(proto.FirmwareCommunity)
	start := time.Now()
	h.diagnose(1, 1)
	if el := time.Since(start); el > starAnswerWithin {
		t.Fatalf("diagnose answered %v after the request, want within %v", el, starAnswerWithin)
	}
	if n := h.received(isStarWrite); n != 1 {
		t.Fatalf("fake received %d `*`, want 1", n)
	}
	if n := h.wire.count(isDiagWrite); n != 0 {
		t.Fatalf("gateway wrote %d A2 diagnose reads on Community Firmware, want 0", n)
	}
}

func TestCFWDiagnoseDuringJob(t *testing.T) {
	h := newJobHarness(t, bothFirmwares[1], fakemachine.Options{FeedBlock: time.Second},
		syncClients, refreshEvery(200*time.Millisecond))
	h.link.Join(1)
	h.waitFor(eventually, "first push", func() bool { return h.sink.count(diagTo(1, "")) == 1 })
	reads := h.wire.count(isStarWrite)
	h.m.SetDiag("F", "1,80")
	h.waitFor(eventually, "fan push", func() bool { return h.sink.count(diagTo(1, "|F:1,80|")) == 1 })
	if n := h.wire.count(isStarWrite); n <= reads {
		t.Fatalf("gateway wrote no `*` read while the job played")
	}
	if n := h.wire.count(isDiagWrite); n != 0 {
		t.Fatalf("gateway wrote %d A2 diagnose reads during the job, want 0", n)
	}
	if f := h.m.Freezes(); len(f) != 0 {
		t.Fatalf("freezes %+v, want none", f)
	}
}

func TestCFWLostStarDuringJobStillWarns(t *testing.T) {
	h := newJobHarness(t, bothFirmwares[1], fakemachine.Options{})
	h.m.DropNext(isStarWrite, 1)
	h.link.Diagnose(1)
	h.waitFor(eventually, "second `*`", func() bool { return h.wire.count(isStarWrite) == 2 })
	if n := h.warningCount(diagExpiredMessage); n != 1 {
		t.Fatalf("got %d expiry warnings for a `*` lost during a job, want 1", n)
	}
	if n := h.logCount(diagExpiredPlayingMessage); n != 0 {
		t.Fatalf("got %d stock in-job expiry logs on Community Firmware, want 0", n)
	}
}

func TestCFWLostStarRetriedAfterOneSecond(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{}))
	h.waitKind(proto.FirmwareCommunity)
	h.m.DropNext(isStarWrite, 1)
	h.link.Diagnose(1)
	h.waitFor(eventually, "second `*`", func() bool { return h.wire.count(isStarWrite) == 2 })
	first, _ := h.writeTime(isStarWrite, 0)
	second, _ := h.writeTime(isStarWrite, 1)
	if d := second.Sub(first); d < designStarReadExpiry || d > designStarReadExpiry+writtenAtOnce {
		t.Fatalf("second `*` written %v after the lost one, want %v", d, designStarReadExpiry)
	}
	h.waitFor(designRequestWait, "reply from the second read", func() bool { return h.sink.count(diagTo(1, "")) == 1 })
}

func TestNoDiagnoseWhileKindUnknown(t *testing.T) {
	const statusDelay = 500 * time.Millisecond
	for _, fw := range bothFirmwares {
		t.Run(fw.name, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Firmware: fw.fw, StatusDelay: statusDelay}, syncClients)
			h.link.Join(1)
			h.link.Diagnose(1)
			isRead := func(f frame.Frame) bool { return isStarWrite(f) || isDiagWrite(f) }
			time.Sleep(statusDelay - 100*time.Millisecond)
			if h.firmware() != proto.FirmwareUnknown {
				t.Fatal("kind known before the fake answered any status")
			}
			if n := h.wire.count(isRead); n != 0 {
				t.Fatalf("gateway wrote %d diagnose reads while the kind was unknown, want 0", n)
			}
			h.waitKind(fw.kind)
			h.waitFor(eventually, "read once the kind is known", func() bool { return h.wire.count(isRead) >= 1 })
		})
	}
}

func TestStockDiagnoseUnchanged(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.diagnose(1, 1)
	if n := h.wire.count(isDiagWrite); n != 1 {
		t.Fatalf("gateway wrote %d A2 diagnose reads on stock, want 1", n)
	}
	if n := h.wire.count(isStarWrite); n != 0 {
		t.Fatalf("gateway wrote %d `*` on stock, want 0", n)
	}
}

func TestCFWStarReadNotHeldByBlackout(t *testing.T) {
	h := newJobHarness(t, bothFirmwares[1], fakemachine.Options{Blackout: fakeBlackout}, designBlackout)
	ended := refusedDownload(h)
	time.Sleep(time.Until(ended.Add(100 * time.Millisecond)))
	asked := time.Now()
	h.link.Diagnose(1)
	checkWrittenWithin(t, h, '*', 0, asked, realtimeWithin)
	// The fake drops that `*` in its blackout; the read after the expiry
	// answers the request.
	h.waitFor(designRequestWait, "reply", func() bool { return h.sink.count(diagTo(1, "")) == 1 })
}

func TestStockReadOutstandingDroppedOnReflashToCFW(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.waitKind(proto.FirmwareStock)
	// The A2 read is lost, so only the 60 s expiry or a reset ends it.
	h.m.DropNext(isDiagWrite, 1)
	h.link.Diagnose(1)
	h.waitFor(eventually, "lost read written", func() bool { return h.wire.count(isDiagWrite) == 1 })
	h.m.Reflash(fakemachine.Community220, 1200*time.Millisecond)
	h.waitKind(proto.FirmwareCommunity)
	known := time.Now()
	h.link.Diagnose(3)
	h.waitFor(eventually, "`*` after the reflash", func() bool { return h.wire.count(isStarWrite) == 1 })
	if at, _ := h.writeTime(isStarWrite, 0); at.Sub(known) > writtenAtOnce {
		t.Fatalf("`*` written %v after the kind became known, want the stock read no longer blocking", at.Sub(known))
	}
}

func TestCFWStarNeverWrittenInsideSession(t *testing.T) {
	h := newHarness(t, cfwOptions(fakemachine.Options{}), syncClients, refreshEvery(50*time.Millisecond))
	h.waitKind(proto.FirmwareCommunity)
	h.link.Join(1)
	h.pollDiagnose(1, 30*time.Millisecond)
	h.waitFor(eventually, "first `*`", func() bool { return h.wire.count(isStarWrite) >= 1 })
	for range 5 {
		s := h.openWhenFree(9)
		granted := time.Now()
		time.Sleep(200 * time.Millisecond)
		closing := time.Now()
		s.Close(false)
		for _, at := range h.writeTimes(isStarWrite) {
			if at.After(granted) && at.Before(closing) {
				t.Fatalf("`*` written %v into a session", at.Sub(granted))
			}
		}
	}
}
