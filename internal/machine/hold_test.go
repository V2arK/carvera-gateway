package machine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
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
		// Well inside the 5 s transaction limit: each ends on its marker.
		h.waitClosed(d, busy+time.Second+500*time.Millisecond, fmt.Sprintf("config-set %d", i))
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
