package machine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

const (
	// testDecompressTime outlasts StatusAnswerExpiry, so a `?` written into
	// the decompression would expire.
	testDecompressTime = 1500 * time.Millisecond
	testDecompressPoll = 100 * time.Millisecond
	testLZPath         = "/sd/gcodes/a.nc.lz"
	successPrefix      = "Info: upload success: "
	progressPrefix     = "#Info: decompart"
	failedText         = "error: error in decompressing file!"
	haltGiveUpMessage  = "halt not confirmed; giving up"
	// decompressStartMessage is logged each time the state comes on.
	decompressStartMessage = "machine decompressing an upload; refusing lines"
)

// slowDecompress makes the fake decompress .lz uploads for
// testDecompressTime.
var slowDecompress = fakemachine.Options{DecompressTime: testDecompressTime}

// newDecompressHarness starts a fake of fw with progress every
// testDecompressPoll (unless opts sets another) while it decompresses, with
// the kind known.
func newDecompressHarness(t *testing.T, fw firmwareCase, opts fakemachine.Options, tune ...func(*Config)) *harness {
	t.Helper()
	opts.Firmware = fw.fw
	opts.RetryIdle = time.Minute
	if opts.DecompressPoll == 0 {
		opts.DecompressPoll = testDecompressPoll
	}
	h := newHarness(t, opts, tune...)
	h.waitKind(fw.kind)
	return h
}

// uploadThrough uploads a short file to path through s up to the machine's
// B4, and leaves s open, as the relay holds it for the closing text.
func (h *harness) uploadThrough(s *Session, path string) {
	h.t.Helper()
	data := []byte("not really QuickLZ")
	steps := []struct {
		send frame.Frame
		want byte
	}{
		{frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload " + path + "\n")}, 0},
		{frame.Frame{Type: frame.TypeFileMD5, Payload: []byte("0123456789abcdef0123456789abcdef")}, frame.TypeFileView},
		{frame.Frame{Type: frame.TypeFileView, Payload: []byte{0, 0, 0, 1, 0, 128}}, frame.TypeFileData},
		{frame.Frame{Type: frame.TypeFileData, Payload: append([]byte{0, 0, 0, 1}, data...)}, frame.TypeFileEnd},
	}
	for _, st := range steps {
		if err := s.Send(st.send); err != nil {
			h.t.Fatalf("Send %x: %v", st.send.Type, err)
		}
		for st.want != 0 {
			f, err := s.Recv(eventually)
			if err != nil {
				h.t.Fatalf("Recv waiting for %x: %v", st.want, err)
			}
			if f.Type == st.want {
				break
			}
		}
	}
}

// uploadToB4 opens a session for client and uploads to path through it up
// to the machine's B4.
func (h *harness) uploadToB4(client uint64, path string) *Session {
	h.t.Helper()
	s := h.openWhenFree(client)
	h.uploadThrough(s, path)
	return s
}

// wantRefused submits line for client and checks it is refused busy with
// reason.
func (h *harness) wantRefused(client uint64, line, reason string) {
	h.t.Helper()
	before := h.sink.count(deliveredText(client, busyReply(reason)))
	h.waitClosed(h.link.Submit(client, line), eventually, line)
	if n := h.sink.count(deliveredText(client, busyReply(reason))) - before; n != 1 {
		h.t.Fatalf("%s got %d busy refusals (%s), want 1; client texts %q", line, n, reason, h.sink.texts(client))
	}
}

// waitDecompressEnd waits until the link has left the decompress state.
func (h *harness) waitDecompressEnd(within time.Duration) time.Time {
	h.t.Helper()
	h.waitFor(within, "decompress state over", func() bool { return !h.link.Decompressing() })
	return time.Now()
}

func forBothFirmwares(t *testing.T, test func(t *testing.T, fw firmwareCase)) {
	for _, fw := range bothFirmwares {
		t.Run(fw.name, func(t *testing.T) { test(t, fw) })
	}
}

func TestDecompressRefusesLines(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		h := newDecompressHarness(t, fw, slowDecompress)
		s := h.uploadToB4(1, testLZPath)
		if !h.link.Decompressing() {
			t.Fatal("not decompressing after the .lz upload's B4")
		}
		h.wantRefused(2, "M851", decompressReason)
		h.wantRefused(2, "$X", decompressReason)
		h.wantRefused(2, "M999", decompressReason)
		h.wantRefused(1, "ls -e -s /sd/gcodes", decompressReason)
		h.link.Priority(Origin{Client: 3}, "abort")
		h.waitFor(eventually, "abort refused", func() bool {
			return h.sink.count(deliveredText(3, busyReply(decompressReason))) == 1
		})
		s.Close(false)
		h.waitFor(eventually, "success text", func() bool { return h.sink.count(textIs(successPrefix)) == 1 })
		h.waitDecompressEnd(eventually)
		h.waitClosed(h.link.Submit(2, "M851"), eventually, "M851 after the decompression")
		if n := h.sink.count(deliveredText(2, "ok")); n != 1 {
			t.Fatalf("M851 after the decompression got %d ok, want 1; texts %q", n, h.sink.texts(2))
		}
		time.Sleep(silence)
		for _, line := range []string{"M851", "$X", "M999", "abort", "ls -e -s /sd/gcodes"} {
			want := 0
			if line == "M851" {
				want = 1
			}
			if n := h.received(isA2(line)); n != want {
				t.Fatalf("fake received %q %d times, want %d", line, n, want)
			}
		}
	})
}

func TestDecompressRefusesLineQueuedBeforeGrant(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		// A reply ended by its text keeps the link busy on both firmwares.
		h := newDecompressHarness(t, fw, fakemachine.Options{Script: slowVersionScript(), DecompressTime: testDecompressTime})
		h.link.Submit(1, "version")
		h.waitFor(eventually, "slow line at the fake", func() bool { return h.received(isA2("version")) == 1 })
		opened := make(chan *Session, 1)
		go func() {
			s, err := h.link.Open(context.Background(), 2)
			if err != nil {
				t.Errorf("Open: %v", err)
			}
			opened <- s
		}()
		h.waitFor(eventually, "open request waiting", func() bool {
			var isWaiting bool
			h.link.do(func() { isWaiting = h.link.pendingOpen != nil })
			return isWaiting
		})
		queued := h.link.Submit(3, "M851")
		s := <-opened
		if s == nil {
			t.FailNow()
		}
		if isClosed(queued) {
			t.Fatal("line queued before the grant ended before the upload")
		}
		h.uploadThrough(s, testLZPath)
		h.waitClosed(queued, eventually, "line queued before the grant")
		if n := h.sink.count(deliveredText(3, busyReply(decompressReason))); n != 1 {
			t.Fatalf("queued line got %d refusals (%s), want 1; texts %q", n, decompressReason, h.sink.texts(3))
		}
		s.Close(false)
		h.waitDecompressEnd(eventually)
		time.Sleep(silence)
		if n := h.received(isA2("M851")); n != 0 {
			t.Fatalf("fake received the queued M851 %d times, want 0", n)
		}
	})
}

func TestDecompressEndsOnTerminalText(t *testing.T) {
	for _, c := range []struct {
		name     string
		opts     fakemachine.Options
		terminal string
	}{
		{"success", slowDecompress, successPrefix},
		{"failure", fakemachine.Options{DecompressFail: true}, failedText},
	} {
		t.Run(c.name, func(t *testing.T) {
			forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
				// The quiet bound is far away, so only the text can end it.
				h := newDecompressHarness(t, fw, c.opts, designBlackout)
				s := h.uploadToB4(1, testLZPath)
				s.Close(false)
				if !h.link.Decompressing() {
					t.Fatal("not decompressing after the .lz upload's B4")
				}
				h.wantRefused(2, "G0 X1", decompressReason)
				h.waitFor(2*eventually, "terminal text", func() bool { return h.sink.count(textIs(c.terminal)) == 1 })
				terminal := h.firstAt(textIs(c.terminal), "terminal text")
				if ended := h.waitDecompressEnd(eventually); ended.Sub(terminal) > silence {
					t.Fatalf("state ended %v after the terminal text", ended.Sub(terminal))
				}
				h.waitClosed(h.link.Submit(2, "G0 X1"), eventually, "G0 X1 after the end")
				if n := h.received(isA2("G0 X1")); n != 1 {
					t.Fatalf("fake received G0 X1 %d times, want the one after the end", n)
				}
			})
		})
	}
}

func TestDecompressQuietEndsAndProgressExtends(t *testing.T) {
	const quiet = 600 * time.Millisecond
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		h := newDecompressHarness(t, fw, slowDecompress, func(c *Config) { c.DecompressQuiet = quiet })
		h.m.Emit(frame.Text("#Info: decompart = 11\r\n"))
		h.waitFor(eventually, "state started by text", h.link.Decompressing)
		time.Sleep(quiet / 2)
		h.m.Emit(frame.Text("#Info: decompart = 22\r\n"))
		h.waitFor(eventually, "second progress text", func() bool { return h.sink.count(textIs("#Info: decompart = 22")) == 1 })
		extended := h.firstAt(textIs("#Info: decompart = 22"), "second progress text")
		time.Sleep(time.Until(extended.Add(quiet * 3 / 4)))
		if !h.link.Decompressing() {
			t.Fatal("state ended before DecompressQuiet after the last progress text")
		}
		h.wantRefused(2, "G0 X1", decompressReason)
		ended := h.waitDecompressEnd(eventually)
		if d := ended.Sub(extended); d < quiet-gateSlack || d > quiet+silence {
			t.Fatalf("state ended %v after the last progress text, want after %v", d, quiet)
		}
		// A terminal text after the expiry is not a decompress start.
		h.m.Emit(frame.Text("Info: upload success: /sd/gcodes/a.nc.\r\n"))
		h.waitFor(eventually, "late success text", func() bool { return h.sink.count(textIs(successPrefix)) == 1 })
		if h.link.Decompressing() {
			t.Fatal("late success text started the state")
		}
		h.waitClosed(h.link.Submit(2, "G0 X1"), eventually, "G0 X1 after the expiry")
		if n := h.received(isA2("G0 X1")); n != 1 {
			t.Fatalf("fake received G0 X1 %d times, want 1", n)
		}
	})
}

func TestDecompressStartsOnLzInsidePath(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		h := newDecompressHarness(t, fw, slowDecompress)
		s := h.uploadToB4(1, "/sd/gcodes/a.lz.nc")
		defer s.Close(false)
		if !h.link.Decompressing() {
			t.Fatal("not decompressing after an upload with .lz inside its path")
		}
		h.wantRefused(2, "G0 X1", decompressReason)
	})
}

func TestPlainUploadStartsNoDecompress(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		h := newDecompressHarness(t, fw, slowDecompress)
		s := h.uploadToB4(1, "/sd/gcodes/a.nc")
		next := h.link.Submit(1, "version")
		time.Sleep(silence)
		if h.link.Decompressing() || isClosed(next) {
			t.Fatalf("plain upload: decompressing %v, line ended %v; want neither", h.link.Decompressing(), isClosed(next))
		}
		s.Close(false)
		h.waitClosed(next, eventually, "line after the plain upload")
		if n := h.sink.count(deliveredText(1, "version = ")); n != 1 {
			t.Fatalf("line after the plain upload got %d replies, want 1", n)
		}
	})
}

func TestDecompressStartedByTextAndAfterReopen(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		h := newDecompressHarness(t, fw, slowDecompress)
		h.m.Emit(frame.Text("#Info: decompart = 11\r\n"))
		h.waitFor(eventually, "state started by text", h.link.Decompressing)
		h.waitFor(eventually, "progress broadcast", func() bool { return h.sink.count(broadcastText(progressPrefix)) == 1 })
		h.wantRefused(2, "G0 X1", decompressReason)
		wantOpenBusy(t, h.link, 2, decompressReason)

		h.unplug()
		h.waitFor(eventually, "link down", func() bool { return !h.link.Up() })
		if h.link.Decompressing() {
			t.Fatal("decompress state survived the link loss")
		}
		h.replug()
		h.waitFor(eventually, "link up", h.link.Up)
		h.waitKind(fw.kind)
		h.m.Emit(frame.Text("Error: decompress file sum check error."))
		h.waitFor(eventually, "state started by an error text after the reopen", h.link.Decompressing)
		h.wantRefused(2, "G0 X1", decompressReason)
		if n := h.sink.count(broadcastText("Error: decompress file")); n != 1 {
			t.Fatalf("error text broadcast %d times, want 1", n)
		}
		time.Sleep(silence)
		if n := h.received(isA2("G0 X1")); n != 0 {
			t.Fatalf("fake received G0 X1 %d times, want 0", n)
		}
	})
}

func TestDecompressStartedByTextRefusesWaitingOpenAndQueue(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		const quiet = time.Second
		h := newDecompressHarness(t, fw, fakemachine.Options{Script: slowVersionScript(), DecompressTime: testDecompressTime},
			func(c *Config) { c.DecompressQuiet = quiet })
		h.link.Submit(1, "version")
		h.waitFor(eventually, "slow line at the fake", func() bool { return h.received(isA2("version")) == 1 })
		openErr := make(chan error, 1)
		go func() {
			_, err := h.link.Open(context.Background(), 2)
			openErr <- err
		}()
		h.waitFor(eventually, "open request waiting", func() bool {
			var isWaiting bool
			h.link.do(func() { isWaiting = h.link.pendingOpen != nil })
			return isWaiting
		})
		queued := h.link.Submit(3, "M851")
		h.m.Emit(frame.Text("#Info: decompart = 11\r\n"))
		var b *BusyError
		if err := <-openErr; !errors.As(err, &b) || b.Reason != decompressReason {
			t.Fatalf("waiting Open = %v, want ErrBusy with reason %q", err, decompressReason)
		}
		h.waitClosed(queued, eventually, "queued line")
		if n := h.sink.count(deliveredText(3, busyReply(decompressReason))); n != 1 {
			t.Fatalf("queued line got %d refusals (%s), want 1; texts %q", n, decompressReason, h.sink.texts(3))
		}
		h.waitDecompressEnd(quiet + eventually)
		time.Sleep(silence)
		if n := h.received(isA2("M851")); n != 0 {
			t.Fatalf("fake received the queued M851 %d times, want 0", n)
		}
	})
}

func TestDecompressWritesNoPollAndKeepsKind(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		h := newDecompressHarness(t, fw, slowDecompress)
		s := h.uploadToB4(1, testLZPath)
		b4 := time.Now()
		s.Close(false)
		lastStatus, _ := h.cache.Last()
		isUnknownSeen := make(chan bool, 1)
		go func() {
			seen := false
			for h.link.Decompressing() {
				seen = seen || h.firmware() == proto.FirmwareUnknown
				time.Sleep(2 * time.Millisecond)
			}
			isUnknownSeen <- seen
		}()
		h.waitFor(2*eventually, "success text", func() bool { return h.sink.count(textIs(successPrefix)) == 1 })
		success := h.firstAt(textIs(successPrefix), "success text")
		if <-isUnknownSeen || h.firmware() != fw.kind {
			t.Fatalf("firmware kind lost during the decompression (now %v)", h.firmware())
		}
		for _, at := range h.writeTimes(isPoll) {
			if at.After(b4) && at.Before(success) {
				t.Fatalf("`?` written %v after the B4, before the success text", at.Sub(b4))
			}
		}
		if got, ok := h.cache.Last(); !ok || string(got) != string(lastStatus) {
			t.Fatalf("cached status changed during the decompression: %q", got)
		}
		h.waitFor(eventually, "polls again", func() bool {
			for _, at := range h.writeTimes(isPoll) {
				if at.After(success) {
					return true
				}
			}
			return false
		})
	})
}

func TestHaltDuringDecompress(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		// Stock acts on the 0x18 at its first progress text, so that comes
		// only after the checks below.
		h := newDecompressHarness(t, fw, fakemachine.Options{DecompressTime: testDecompressTime, DecompressPoll: time.Second})
		s := h.uploadToB4(1, testLZPath)
		s.Close(false)
		pressed := time.Now()
		h.link.Realtime(testOrigin, haltByte)
		checkWrittenWithin(t, h, haltByte, 0, pressed, realtimeWithin)
		h.wantRefused(2, "$X", decompressReason)
		var isLoopRunning bool
		h.link.do(func() {
			isLoopRunning = h.link.halt != nil
			if isLoopRunning {
				// Within a second of giving up, were the decompression counted.
				h.link.halt.start = h.link.halt.start.Add(-(haltLimit - time.Second))
			}
		})
		if !isLoopRunning {
			t.Fatal("halt loop ended before the decompression did")
		}
		h.waitFor(2*eventually, "success text", func() bool { return h.sink.count(textIs(successPrefix)) == 1 })
		success := h.firstAt(textIs(successPrefix), "success text")
		if n := h.warningCount(haltGiveUpMessage); n != 0 {
			t.Fatalf("halt loop gave up %d times during the decompression", n)
		}
		confirmed := h.waitHaltConfirmed()
		if fw.fw == fakemachine.Community220 && confirmed.Before(success) {
			t.Fatalf("CFW halt confirmed %v before the success text, while its receive was off", success.Sub(confirmed))
		}
		if n := h.warningCount(haltGiveUpMessage); n != 0 {
			t.Fatalf("halt loop gave up %d times", n)
		}
	})
}

func TestHaltBeforeDecompressGivesUpAfterIt(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		const (
			// left is the give-up budget remaining when the state starts.
			left = 2 * time.Second
			// on outlasts left, so the give-up is due at the end were the
			// decompression counted.
			on = left + 500*time.Millisecond
		)
		h := newDecompressHarness(t, fw, fakemachine.Options{})
		// The machine never takes the 0x18, so the halt stays unconfirmed.
		h.m.DropNext(isA1(haltByte), 1000)
		pressed := time.Now()
		h.link.Realtime(testOrigin, haltByte)
		checkWrittenWithin(t, h, haltByte, 0, pressed, realtimeWithin)
		h.m.Emit(frame.Text("#Info: decompart = 11\r\n"))
		h.waitFor(eventually, "state started by text", h.link.Decompressing)
		var isLoopRunning bool
		h.link.do(func() {
			isLoopRunning = h.link.halt != nil
			if isLoopRunning {
				h.link.halt.start = h.link.halt.start.Add(-(haltLimit - left))
			}
		})
		if !isLoopRunning {
			t.Fatal("halt loop ended before the decompression started")
		}
		time.Sleep(on)
		h.m.Emit(frame.Text(successPrefix + "/sd/gcodes/a.nc.\r\n"))
		ended := h.waitDecompressEnd(eventually)
		time.Sleep(left / 2)
		if n := h.warningCount(haltGiveUpMessage); n != 0 {
			t.Fatalf("halt loop gave up within %v of the decompression's end", time.Since(ended))
		}
		h.waitFor(left+eventually, "halt give-up after the decompression", func() bool {
			return h.warningCount(haltGiveUpMessage) == 1
		})
	})
}

func TestDecompressEndsInsideSessionTail(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		// No DecompressTime: the success text follows the B4 at once.
		h := newDecompressHarness(t, fw, fakemachine.Options{})
		s := h.uploadToB4(1, testLZPath)
		defer s.Close(false)
		for {
			f, err := s.Recv(eventually)
			if err != nil {
				t.Fatalf("Recv waiting for the success text: %v", err)
			}
			if f.Type == frame.TypeText && strings.HasPrefix(string(f.Payload), successPrefix) {
				break
			}
		}
		h.waitDecompressEnd(eventually)
		if !h.link.SessionActive() {
			t.Fatal("session ended before the check")
		}
		if n := h.logCount(decompressStartMessage); n != 1 {
			t.Fatalf("decompress state started %d times, want 1", n)
		}
	})
}

func TestOpenRefusedDuringDecompress(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		h := newDecompressHarness(t, fw, slowDecompress)
		s := h.uploadToB4(1, testLZPath)
		s.Close(false)
		start := time.Now()
		wantOpenBusy(t, h.link, 2, decompressReason)
		if took := time.Since(start); took > time.Second {
			t.Fatalf("Open took %v to refuse", took)
		}
	})
}

func TestDecompressTextsGoToOwnerUntilItLeaves(t *testing.T) {
	forBothFirmwares(t, func(t *testing.T, fw firmwareCase) {
		h := newDecompressHarness(t, fw, slowDecompress)
		s := h.uploadToB4(1, testLZPath)
		s.Close(false)
		h.waitFor(eventually, "progress to the owner", func() bool { return h.sink.count(deliveredText(1, progressPrefix)) >= 2 })
		if n := h.sink.count(broadcastText(progressPrefix)); n != 0 {
			t.Fatalf("progress broadcast %d times while the owner is connected", n)
		}
		h.link.Forget(1)
		h.waitFor(2*eventually, "success broadcast", func() bool { return h.sink.count(broadcastText(successPrefix)) == 1 })
		if n := h.sink.count(broadcastText(progressPrefix)); n == 0 {
			t.Fatal("no progress broadcast after the owner left")
		}
	})
}
