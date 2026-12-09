package machine

import (
	"context"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

// Tests for replies that come after their transaction timed out.

// lateQueries are the text-prefix queries a late record covers, with the
// reply each gets.
var lateQueries = []struct{ line, reply string }{
	{"version", "version = 1.0.8\r\n"},
	{"time", "time = 1765300000\r\n"},
}

// silentScript makes the fake answer none of lines, so each times out and
// the test emits its reply when it chooses.
func silentScript(lines ...string) map[string]fakemachine.Reply {
	s := make(map[string]fakemachine.Reply, len(lines))
	for _, line := range lines {
		s[line] = fakemachine.Reply{}
	}
	return s
}

// firmwareCases are the firmwares a late-reply test runs on.
var firmwareCases = []struct {
	name string
	opts func(fakemachine.Options) fakemachine.Options
	fw   proto.Firmware
}{
	{"stock", func(o fakemachine.Options) fakemachine.Options { return o }, proto.FirmwareStock},
	{"CFW", cfwOptions, proto.FirmwareCommunity},
}

// timeOut submits line for client, waits for it to reach the fake as the
// n-th such line and for its transaction to time out.
func (h *harness) timeOut(client uint64, line string, n int) {
	h.t.Helper()
	done := h.link.Submit(client, line)
	h.waitFor(eventually, line+" at the fake", func() bool { return h.received(isA2(line)) == n })
	h.waitClosed(done, eventually, line)
}

func TestLateReplyReachesRequester(t *testing.T) {
	for _, fc := range firmwareCases {
		for _, q := range lateQueries {
			t.Run(fc.name+"/"+q.line, func(t *testing.T) {
				h := newHarness(t, fc.opts(fakemachine.Options{Script: silentScript(q.line)}), tuneLimits)
				h.waitKind(fc.fw)
				h.timeOut(1, q.line, 1)
				h.m.Emit(frame.Text(q.reply))
				h.waitFor(eventually, "late reply at its requester", func() bool {
					return h.sink.count(deliveredText(1, q.reply)) == 1
				})
				time.Sleep(silence)
				if n := h.sink.count(textIs(q.reply)); n != 1 {
					t.Fatalf("late reply reached the sink %d times, want once (to its requester)", n)
				}
			})
		}
	}
}

func TestLateReplyTakenOnceByLaterSameQuery(t *testing.T) {
	for _, fc := range firmwareCases {
		t.Run(fc.name, func(t *testing.T) {
			const reply = "version = 1.0.8\r\n"
			h := newHarness(t, fc.opts(fakemachine.Options{Script: silentScript("version")}), tuneLimits)
			h.waitKind(fc.fw)
			h.timeOut(1, "version", 1)

			// Another client asks the same while the first reply is owed:
			// it takes whichever reply comes first, and the second is dropped.
			second := h.link.Submit(2, "version")
			h.waitFor(eventually, "second version at the fake", func() bool { return h.received(isA2("version")) == 2 })
			h.m.Emit(frame.Text(reply))
			h.waitClosed(second, eventually, "second version")
			h.m.Emit(frame.Text(reply))
			time.Sleep(silence)
			if n := h.sink.count(deliveredText(2, reply)); n != 1 {
				t.Fatalf("second client got %d replies, want 1", n)
			}
			if n := h.sink.count(textIs(reply)); n != 1 {
				t.Fatalf("version reply reached the sink %d times, want 1 (the other dropped)", n)
			}

			// No cascade: each later query gets exactly its own reply.
			for i := range 3 {
				client := uint64(3 + i)
				next := h.link.Submit(client, "version")
				h.waitFor(eventually, "later version at the fake", func() bool { return h.received(isA2("version")) == 3+i })
				h.m.Emit(frame.Text(reply))
				h.waitClosed(next, eventually, "later version")
				time.Sleep(silence)
				if n := h.sink.count(deliveredText(client, reply)); n != 1 {
					t.Fatalf("query %d got %d replies, want 1", i+1, n)
				}
			}
			if n := h.sink.count(textIs(reply)); n != 4 {
				t.Fatalf("version reply reached the sink %d times, want 4", n)
			}
			if n := h.sink.count(deliveredText(1, reply)); n != 0 {
				t.Fatalf("timed-out requester got %d replies after the same query started, want 0", n)
			}
			if n := h.sink.count(broadcastText(reply)); n != 0 {
				t.Fatalf("version reply broadcast %d times", n)
			}
			if n := h.warningCount("transaction timed out"); n != 1 {
				t.Fatalf("%d transactions timed out, want only the first", n)
			}
		})
	}
}

func TestLateDropPerSupersededRecord(t *testing.T) {
	const reply = "version = 1.0.8\r\n"
	h := newHarness(t, fakemachine.Options{Script: silentScript("version")}, tuneLimits)
	h.waitKind(proto.FirmwareStock)
	// Two queries time out in turn, so three replies are owed once a third
	// starts; it takes the first and the other two are duplicates.
	h.timeOut(1, "version", 1)
	h.timeOut(2, "version", 2)
	third := h.link.Submit(3, "version")
	h.waitFor(eventually, "third version at the fake", func() bool { return h.received(isA2("version")) == 3 })
	for range 3 {
		h.m.Emit(frame.Text(reply))
	}
	h.waitClosed(third, eventually, "third version")
	time.Sleep(silence)
	if n := h.sink.count(deliveredText(3, reply)); n != 1 {
		t.Fatalf("third client got %d replies, want 1", n)
	}
	if n := h.sink.count(textIs(reply)); n != 1 {
		t.Fatalf("version reply reached the sink %d times, want 1 (two dropped)", n)
	}
}

func TestLateReplyDoesNotTakeOtherPrefixReply(t *testing.T) {
	const (
		versionReply = "version = 1.0.8\r\n"
		modelReply   = "model = CA1, C1, 0, 0\r\n"
	)
	h := newHarness(t, fakemachine.Options{Script: silentScript("version", "model")}, tuneLimits)
	h.waitKind(proto.FirmwareStock)
	h.timeOut(1, "version", 1)
	model := h.link.Submit(2, "model")
	h.waitFor(eventually, "model at the fake", func() bool { return h.received(isA2("model")) == 1 })
	h.m.Emit(frame.Text(versionReply))
	h.waitFor(eventually, "late version at its requester", func() bool {
		return h.sink.count(deliveredText(1, versionReply)) == 1
	})
	if isClosed(model) {
		t.Fatal("the late version reply ended the model transaction")
	}
	h.m.Emit(frame.Text(modelReply))
	h.waitClosed(model, eventually, "model")
	if got := h.sink.texts(2); len(got) != 1 || got[0] != modelReply {
		t.Fatalf("model requester got %q, want only its reply", got)
	}
}

func TestLateReplyOfDepartedClientDropped(t *testing.T) {
	const reply = "version = 1.0.8\r\n"
	for _, c := range []struct {
		name string
		run  func(h *harness)
	}{
		{"left before the timeout", func(h *harness) {
			done := h.link.Submit(1, "version")
			h.waitFor(eventually, "version at the fake", func() bool { return h.received(isA2("version")) == 1 })
			h.link.Forget(1)
			h.waitClosed(done, eventually, "version")
		}},
		{"left after the timeout", func(h *harness) {
			h.timeOut(1, "version", 1)
			h.link.Forget(1)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Script: silentScript("version")}, tuneLimits)
			h.waitKind(proto.FirmwareStock)
			c.run(h)
			before := h.sink.count(deliveredText(1, ""))
			h.m.Emit(frame.Text(reply))
			time.Sleep(silence)
			if n := h.sink.count(textIs(reply)); n != 0 {
				t.Fatalf("departed client's late reply reached the sink %d times", n)
			}
			if n := h.sink.count(deliveredText(1, "")) - before; n != 0 {
				t.Fatalf("departed client got %d frames after Forget", n)
			}
		})
	}
}

func TestTimeoutWithoutTextPrefixLeavesNoRecord(t *testing.T) {
	for _, c := range []struct {
		name, line, late string
		opts             fakemachine.Options
		fw               proto.Firmware
		wantBroadcast    bool
	}{
		{"marked stock", "config-get sd a", "sd: a is b\r\n", fakemachine.Options{}, proto.FirmwareStock, true},
		{"ok stock", "G0 X1", "ok\r\n", fakemachine.Options{}, proto.FirmwareStock, false},
		{"ok CFW", "G0 X1", "ok\r\n", cfwOptions(fakemachine.Options{}), proto.FirmwareCommunity, false},
		{"ls stock", "ls /sd/gcodes", "a.nc 12\r\n", fakemachine.Options{}, proto.FirmwareStock, true},
		{"ls CFW", "ls /sd/gcodes", "a.nc 12\r\n", cfwOptions(fakemachine.Options{}), proto.FirmwareCommunity, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.opts.Script = silentScript(c.line)
			h := newHarness(t, c.opts, tuneLimits)
			h.waitKind(c.fw)
			// The marker's echo would end the marked line.
			h.dropInbound(func(f frame.Frame) bool { return f.Type == frame.TypeText && proto.IsStaleMarker(f.Payload) })
			done := h.link.Submit(1, c.line)
			h.waitFor(eventually, "line at the fake", func() bool { return h.received(hasA2Prefix(c.line)) == 1 })
			h.waitClosed(done, eventually, c.line)
			if n := h.warningCount("transaction timed out"); n != 1 {
				t.Fatalf("%d transactions timed out, want 1", n)
			}
			h.m.Emit(frame.Text(c.late))
			time.Sleep(silence)
			if n := h.sink.count(deliveredText(1, c.late)); n != 0 {
				t.Fatalf("late output went to the requester %d times; want today's routing", n)
			}
			want := 0
			if c.wantBroadcast {
				want = 1
			}
			if n := h.sink.count(broadcastText(c.late)); n != want {
				t.Fatalf("late output broadcast %d times, want %d", n, want)
			}
		})
	}
}

func TestLateRecordCleared(t *testing.T) {
	const reply = "version = 1.0.8\r\n"
	for _, c := range []struct {
		name  string
		clear func(h *harness)
	}{
		{"by a confirmed halt", func(h *harness) {
			h.link.Realtime(testOrigin, 0x18)
			h.waitFor(eventually, "halt confirmed", func() bool {
				var isHalting bool
				h.link.do(func() { isHalting = h.link.halt != nil })
				return !isHalting && h.cache.State() == "Alarm"
			})
		}},
		{"by link loss", func(h *harness) {
			h.unplug()
			h.waitFor(eventually, "link down", func() bool { return !h.link.Up() })
			h.replug()
			h.waitFor(eventually, "link up", h.link.Up)
			h.waitKind(proto.FirmwareStock)
		}},
		{"after LongLimit", func(h *harness) {
			// Move the record's expiry to now rather than wait 120 s.
			h.link.do(func() {
				for p, r := range h.link.late.records {
					r.until = time.Now()
					h.link.late.records[p] = r
				}
			})
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Script: silentScript("version")}, tuneLimits)
			h.waitKind(proto.FirmwareStock)
			h.timeOut(1, "version", 1)
			c.clear(h)
			h.m.Emit(frame.Text(reply))
			h.waitFor(eventually, "late reply broadcast", func() bool { return h.sink.count(broadcastText(reply)) == 1 })
			if n := h.sink.count(deliveredText(1, reply)); n != 0 {
				t.Fatalf("requester got the reply %d times after its record was cleared", n)
			}
		})
	}
}

func TestLateDropExpiresAfterLongLimit(t *testing.T) {
	const reply = "version = 1.0.8\r\n"
	h := newHarness(t, fakemachine.Options{Script: silentScript("version")}, tuneLimits)
	h.waitKind(proto.FirmwareStock)
	h.timeOut(1, "version", 1)
	second := h.link.Submit(2, "version")
	h.waitFor(eventually, "second version at the fake", func() bool { return h.received(isA2("version")) == 2 })
	h.m.Emit(frame.Text(reply))
	h.waitClosed(second, eventually, "second version")
	h.link.do(func() {
		for p, d := range h.link.late.drops {
			d.until = time.Now()
			h.link.late.drops[p] = d
		}
	})
	h.m.Emit(frame.Text(reply))
	h.waitFor(eventually, "reply after the drop expired broadcast", func() bool { return h.sink.count(broadcastText(reply)) == 1 })
}

func TestLateReplyInsideFollowUpGoesToRequester(t *testing.T) {
	const reply = "version = 1.0.8\r\n"
	h := newHarness(t, fakemachine.Options{Script: silentScript("version")}, tuneLimits)
	h.waitKind(proto.FirmwareStock)
	h.timeOut(1, "version", 1)
	s, err := h.link.Open(context.Background(), 4)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	s.Close(false)
	h.link.FollowUp(4, time.Second)
	h.m.Emit(frame.Text(reply))
	h.m.Emit(frame.Text("Info: upload success: /sd/a.nc.\r\n"))
	h.waitFor(eventually, "follow-up text at the transfer's client", func() bool {
		return h.sink.count(deliveredText(4, "Info: upload success")) == 1
	})
	if n := h.sink.count(deliveredText(1, reply)); n != 1 {
		t.Fatalf("requester got the late reply %d times, want 1", n)
	}
	if n := h.sink.count(textIs(reply)); n != 1 {
		t.Fatalf("late reply reached the sink %d times, want once", n)
	}
}
