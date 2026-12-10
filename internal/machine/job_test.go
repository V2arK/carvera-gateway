package machine

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
	"github.com/V2arK/carvera-gateway/internal/status"
)

const (
	testPlayLine = "play /sd/gcodes/job.nc"
	testPlaying  = "Playing /sd/gcodes/job.nc\r\n"
	idleStatus   = "<Idle|MPos:0,0,0|WPos:0,0,0|F:0,0>"
	// slowJobLine holds the transaction queue while a test changes the
	// machine's state behind it.
	slowJobLine  = "G1 X2 F1"
	slowJobDelay = 1500 * time.Millisecond
)

func isB0(f frame.Frame) bool { return f.Type == frame.TypeFileStart }

func waitIdleStatus(h *harness) {
	h.t.Helper()
	h.waitFor(eventually, "fresh Idle status", func() bool {
		_, ok := h.cache.Get(time.Now(), h.link.cfg.StatusMaxAge)
		return ok && h.cache.State() == idleState
	})
}

func TestOpenIdleRefusedRightAfterPlayLineWritten(t *testing.T) {
	// The firmware prints nothing for play when not homed (protocol.md), and
	// its first status after play can still read Idle without P:.
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{testPlayLine: {}}})
	waitIdleStatus(h)
	// No status read after the play line reaches the link, so only the line
	// itself can say a job may be starting. No `?` is unanswered when a line
	// is written, so every earlier reply has been read by then.
	isPlayWritten := func(f frame.Frame) bool {
		return f.Type == frame.TypeCtrlMulti && strings.HasPrefix(string(f.Payload), testPlayLine)
	}
	h.dropInbound(func(f frame.Frame) bool { return f.Type == frame.TypeStatus && h.received(isPlayWritten) != 0 })
	h.waitClosed(h.link.Submit(1, testPlayLine), eventually, "play line")
	start := time.Now()
	s, err := h.link.OpenIdle(context.Background(), 2)
	if s != nil {
		s.Close(false)
	}
	if !errors.Is(err, ErrJobActive) {
		t.Fatalf("OpenIdle after play = %v, want ErrJobActive", err)
	}
	if d := time.Since(start); d > silence {
		t.Fatalf("refusal took %v, want at once", d)
	}
	if n := h.received(isB0); n != 0 {
		t.Fatalf("machine got %d B0", n)
	}
}

func TestOpenIdleRefusedAtGrantWhenJobStartsMeanwhile(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{slowJobLine: okReply(slowJobDelay)}})
	waitIdleStatus(h)
	line := h.link.Submit(1, slowJobLine)
	h.waitFor(eventually, "slow line at the fake", func() bool { return h.received(isA2(slowJobLine)) == 1 })
	type result struct {
		s   *Session
		err error
	}
	opened := make(chan result, 1)
	go func() {
		s, err := h.link.OpenIdle(context.Background(), 2)
		opened <- result{s, err}
	}()
	// The request passed the check at request time and waits behind the line.
	time.Sleep(50 * time.Millisecond)
	h.m.SetState("Run")
	h.waitFor(eventually, "Run status", func() bool { return h.cache.State() == "Run" })
	if isClosed(line) {
		t.Fatal("slow line ended before the state changed; the test proves nothing")
	}
	select {
	case r := <-opened:
		if r.s != nil {
			r.s.Close(false)
		}
		if !errors.Is(r.err, ErrJobActive) {
			t.Fatalf("OpenIdle = %v, want ErrJobActive at grant", r.err)
		}
	case <-time.After(eventually):
		t.Fatal("OpenIdle did not return")
	}
	if n := h.received(isB0); n != 0 {
		t.Fatalf("machine got %d B0", n)
	}
}

// newBareLink builds a Link whose state the test drives directly, without
// Run, a port or polling.
func newBareLink(t *testing.T) (*Link, *recSink) {
	t.Helper()
	sink := &recSink{}
	return New(nil, DefaultConfig(), &status.Cache{}, sink, slog.New(slog.DiscardHandler)), sink
}

// answerStatus delivers an 81 as the reply to the `?` written last.
func answerStatus(l *Link, payload string) {
	now := time.Now()
	l.unanswered = &pollRecord{seq: l.wseq, at: now}
	l.cache.Set([]byte(payload), now)
	l.noteJobStatus([]byte(payload), now)
	l.unanswered = nil
}

func TestJobMarkSurvivesReplyToEarlierQuery(t *testing.T) {
	l, _ := newBareLink(t)
	now := time.Now()
	// A `?` is written and still unanswered when Playing arrives.
	l.wseq = 10
	l.unanswered = &pollRecord{seq: l.wseq, at: now}
	l.noteJobText([]byte(testPlaying), frame.Encode(frame.Text(testPlaying)), now)
	l.cache.Set([]byte(idleStatus), now)
	l.noteJobStatus([]byte(idleStatus), now)
	l.unanswered = nil
	if !l.jobMayBeActive(time.Now()) {
		t.Fatal("job mark cleared by the reply to a `?` written before Playing")
	}
	// The next `?` is written after the mark; its Idle reply ends the job.
	l.wseq++
	answerStatus(l, idleStatus)
	if l.jobMayBeActive(time.Now()) {
		t.Fatal("job mark kept after Idle without P: answering a later `?`")
	}
}

func TestAnnouncementDroppedWhenLinkLost(t *testing.T) {
	h := newHarness(t, fakemachine.Options{}, func(c *Config) { c.SyncClients = true })
	h.m.SetPlaying(true)
	h.waitFor(eventually, "P: in status", func() bool {
		p, ok := h.cache.Last()
		return ok && proto.StatusPlaying(p)
	})
	h.m.Emit(frame.Text(testPlaying))
	h.waitFor(eventually, "Playing broadcast", func() bool { return h.sink.count(broadcastText("Playing /")) == 1 })
	h.link.Join(4)
	h.waitFor(eventually, "announcement to a joining client", func() bool {
		return h.sink.count(deliveredText(4, "Playing /")) == 1
	})
	h.unplug()
	h.waitFor(eventually, "link down", func() bool { return !h.link.Up() })
	h.link.Join(5)
	time.Sleep(silence)
	if n := h.sink.count(deliveredText(5, "Playing /")); n != 0 {
		t.Fatalf("client joining while the link is down got %d stale Playing frames", n)
	}
}

// cfwLastProgress is the P: field CFW keeps after a job ends
// (22/modules/utils/player/Player.cpp:1142-1185).
const cfwLastProgress = "|P:10,100,3,0,10|"

func waitCFWJobOver(h *harness) {
	h.t.Helper()
	h.waitFor(eventually, "Idle status with the last progress", func() bool {
		p, ok := h.cache.Get(time.Now(), h.link.cfg.StatusMaxAge)
		return ok && h.cache.State() == idleState && strings.Contains(string(p), cfwLastProgress)
	})
}

func TestJobOverWhenCFWStatusKeepsLastProgress(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Firmware: fakemachine.Community220})
	h.m.StartJob("/sd/gcodes/a.nc")
	h.waitFor(eventually, "Run status", func() bool { return h.cache.State() == "Run" })
	h.m.StopJob()
	waitCFWJobOver(h)
	s, err := h.link.OpenIdle(context.Background(), 2)
	if err != nil {
		t.Fatalf("OpenIdle after the job ended = %v", err)
	}
	defer s.Close(false)
	if err := s.Send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("download /sd/config.txt\n")}); err != nil {
		t.Fatalf("Send B0: %v", err)
	}
	h.waitFor(eventually, "download B0 at the machine", func() bool { return h.received(isB0) == 1 })
}

func TestAnnouncementDroppedWhenCFWJobEnds(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Firmware: fakemachine.Community220}, func(c *Config) { c.SyncClients = true })
	h.m.Emit(frame.Text("Playing /sd/gcodes/a.nc\r\n"))
	h.m.StartJob("/sd/gcodes/a.nc")
	h.waitFor(eventually, "Playing broadcast", func() bool { return h.sink.count(broadcastText("Playing /")) == 1 })
	h.link.Join(4)
	h.waitFor(eventually, "announcement to a joining client", func() bool {
		return h.sink.count(deliveredText(4, "Playing /")) == 1
	})
	h.m.StopJob()
	waitCFWJobOver(h)
	h.waitFor(eventually, "announcement dropped", func() bool {
		var isKept bool
		h.link.do(func() { isKept = h.link.job.announce != nil })
		return !isKept
	})
	h.link.Join(5)
	time.Sleep(silence)
	if n := h.sink.count(deliveredText(5, "Playing /")); n != 0 {
		t.Fatalf("client joining after the job ended got %d Playing frames", n)
	}
}

// staleDecompress outlasts StatusMaxAge, so the status is stale when the
// decompression ends: no `?` goes out while it runs.
var staleDecompress = fakemachine.Options{DecompressTime: 2500 * time.Millisecond}

// wantOpenIdleBusy checks that OpenIdle is refused at once with reason.
func wantOpenIdleBusy(t *testing.T, l *Link, client uint64, reason string) {
	t.Helper()
	start := time.Now()
	s, err := l.OpenIdle(context.Background(), client)
	if s != nil {
		s.Close(false)
	}
	var b *BusyError
	if !errors.As(err, &b) || b.Reason != reason {
		t.Fatalf("OpenIdle = %v, want ErrBusy with reason %q", err, reason)
	}
	if d := time.Since(start); d > silence {
		t.Fatalf("refusal took %v, want at once", d)
	}
}

// waitStatusStale waits until the cached status is older than StatusMaxAge.
func waitStatusStale(h *harness) {
	h.t.Helper()
	h.waitFor(eventually, "stale status", func() bool {
		_, ok := h.cache.Get(time.Now(), h.link.cfg.StatusMaxAge)
		return !ok
	})
}

func TestOpenIdleDuringStaleDecompressionNamesIt(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		h := newDecompressHarness(t, fw, staleDecompress)
		s := h.uploadToB4(1, testLZPath)
		s.Close(false)
		waitStatusStale(h)
		if !h.link.Decompressing() {
			t.Fatal("decompression over before the status went stale; the test proves nothing")
		}
		wantOpenIdleBusy(t, h.link, 2, decompressReason)
	})
}

func TestOpenIdleDuringStaleTransferNamesIt(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	waitIdleStatus(h)
	s := h.openWhenFree(1)
	defer s.Close(false)
	waitStatusStale(h)
	wantOpenIdleBusy(t, h.link, 2, transferRunningReason)
}

func TestOpenIdleWaitsForStatusAfterDecompression(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		h := newDecompressHarness(t, fw, staleDecompress)
		s := h.uploadToB4(1, testLZPath)
		s.Close(false)
		h.waitDecompressEnd(eventually)
		if _, ok := h.cache.Get(time.Now(), h.link.cfg.StatusMaxAge); ok {
			t.Fatal("status fresh when the decompression ended; the test proves nothing")
		}
		s2, err := h.link.OpenIdle(context.Background(), 2)
		if err != nil {
			t.Fatalf("OpenIdle right after the decompression = %v, want a session", err)
		}
		s2.Close(false)
	})
}

func TestOpenIdleRefusedWhenStatusAfterDecompressionShowsJob(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		h := newDecompressHarness(t, fw, staleDecompress)
		s := h.uploadToB4(1, testLZPath)
		s.Close(false)
		h.waitDecompressEnd(eventually)
		// A job started on the machine's screen shows only in the next status.
		h.m.SetState("Run")
		start := time.Now()
		s2, err := h.link.OpenIdle(context.Background(), 2)
		if s2 != nil {
			s2.Close(false)
		}
		if !errors.Is(err, ErrJobActive) {
			t.Fatalf("OpenIdle = %v, want ErrJobActive", err)
		}
		if d := time.Since(start); d > time.Second {
			t.Fatalf("refusal took %v, want with the first fresh status", d)
		}
		if n := h.received(isB0); n != 1 {
			t.Fatalf("machine got %d B0, want only the upload's", n)
		}
	})
}
