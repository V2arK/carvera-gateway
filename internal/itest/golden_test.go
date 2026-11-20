package itest_test

import (
	"bytes"
	"context"
	"flag"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/gateway"
	"github.com/V2arK/carvera-gateway/internal/machine"
	"github.com/V2arK/carvera-gateway/internal/trace"
)

var update = flag.Bool("update", false, "rewrite testdata/stock-session.golden")

const (
	goldenPath = "testdata/stock-session.golden"
	// goldenUploadSize fits in one B3 packet.
	goldenUploadSize = 300
	// traceFields is the column count of a trace line: time, direction,
	// origin, type, length, payload.
	traceFields = 6
	// goldenClient names every client-caused frame in the golden file; the
	// trace names the client by a connection counter.
	goldenClient = "client"
	haltByte     = 0x18
)

// goldenSession runs gateway.Run against the stock fake and returns the
// serial trace written when the gateway has stopped.
func goldenSession(t *testing.T, session func(h *harness)) string {
	t.Helper()
	config := bytes.Repeat([]byte("sd.config_line 1\n"), configSize/len("sd.config_line 1\n"))
	m := fakemachine.New(fakemachine.Options{Files: map[string][]byte{configPath: config}})
	defer m.Close()
	cfg := machine.DefaultConfig()
	cfg.Pace = time.Millisecond
	cfg.Reopen = 100 * time.Millisecond
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	tracePath := filepath.Join(t.TempDir(), "serial.trace")
	open := func() (io.ReadWriteCloser, error) { return m.Port(), nil }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- gateway.Run(ctx, gateway.Config{Name: "test", Port: 2222, StateDir: t.TempDir(), TracePath: tracePath, Link: cfg}, open, ln, slog.New(slog.DiscardHandler))
	}()
	h := &harness{m: m, addr: ln.Addr().String()}
	h.waitFor(t, "machine polls", func() bool { return h.received(isA1('?')) >= 2 })
	session(h)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("gateway.Run: %v", err)
		}
	case <-time.After(eventually):
		t.Fatal("gateway.Run did not return after cancel")
	}
	raw, err := os.ReadFile(tracePath)
	if err != nil {
		t.Fatalf("read trace: %v", err)
	}
	return string(raw)
}

// goldenLines keeps the frames written to the machine as
// "<origin> <type> <payload>" and drops what depends on timing: the status
// poll, the halt loop's re-sent 0x18 and B5, and the gateway's own
// diagnose reads. Consecutive identical priority-class lines (A1 bytes,
// abort, suspend, resume) collapse into one, which absorbs timer re-sends;
// any other line written twice stays visible. It also returns how many
// client 0x18 and how many gateway diagnose reads it saw.
func goldenLines(traceText string) (lines []string, clientHalts, diagnoseReads int) {
	var out []string
	// isHalted is never reset: the session has a single halt and everything
	// after it is the halt loop's.
	isHalted := false
	for _, line := range strings.Split(traceText, "\n") {
		fields := strings.SplitN(line, " ", traceFields)
		if len(fields) < traceFields || fields[1] != string(rune(trace.DirWrite)) {
			continue
		}
		origin, typ, payload := fields[2], fields[3], fields[5]
		isGateway := origin == trace.OriginGateway
		if origin != trace.OriginGateway {
			origin = goldenClient
		}
		switch {
		case typ == "A1" && payload == `"?"`:
			continue
		case typ == "A1" && payload == `"\x18"`:
			if isGateway {
				continue
			}
			isHalted = true
			clientHalts++
		case typ == "B5" && isGateway && isHalted:
			continue
		case typ == "A2" && isGateway && strings.HasPrefix(payload, `"diagnose`):
			diagnoseReads++
			continue
		}
		entry := origin + " " + typ + " " + payload
		isPriority := typ == "A1" || (typ == "A2" && (payload == `"abort"` || payload == `"suspend"` || payload == `"resume"`))
		if isPriority && len(out) != 0 && out[len(out)-1] == entry {
			continue
		}
		out = append(out, entry)
	}
	return out, clientHalts, diagnoseReads
}

func TestStockGoldenSession(t *testing.T) {
	traceText := goldenSession(t, func(h *harness) {
		c := dialProbed(t, h.addr)
		// sent waits until the machine has been written a frame starting
		// with prefix: the gateway writes a client's next line only after
		// the previous one ended, so a following step proves the end of
		// the one before it.
		sent := func(f frame.Frame, typ byte, prefix string) {
			t.Helper()
			c.Send(f)
			h.waitFor(t, "the machine to receive "+prefix, func() bool {
				return h.received(func(r frame.Frame) bool { return r.Type == typ && strings.HasPrefix(string(r.Payload), prefix) }) != 0
			})
		}
		line := func(text string, reply func(frame.Frame) bool) {
			t.Helper()
			c.Send(a2(text))
			if reply != nil {
				c.Expect(t, reply, eventually)
			}
		}
		line("model", textPrefix("model = "))
		line("version", textPrefix("version = "))
		if _, err := c.Download(configPath); err != nil {
			t.Fatalf("download: %v", err)
		}
		line("time", textPrefix("time = "))
		line("ftype", textPrefix("ftype = "))
		line("diagnose", isType(frame.TypeDiag))
		line("get wcs", textPrefix("[G54:"))
		sent(a2("$J X1 F100"), frame.TypeCtrlMulti, "$J X1 F100")
		sent(a2("$X"), frame.TypeCtrlMulti, "$X")
		sent(a2("config-set sd a b"), frame.TypeCtrlMulti, "config-set sd a b")
		line("G0 X1", textPrefix("ok"))
		line("$H", textPrefix("ok"))
		const uploadPath = "/sd/gcodes/a.nc"
		if err := c.Upload(uploadPath, bytes.Repeat([]byte("G1 X1\n"), goldenUploadSize/len("G1 X1\n"))); err != nil {
			t.Fatalf("upload: %v", err)
		}
		c.Expect(t, textPrefix("Info: upload success: "+uploadPath), eventually)
		line("play /sd/gcodes/a.nc", textPrefix("Playing "))
		line("suspend", textPrefix("Suspending"))
		line("resume", textPrefix("Playing file resumed"))
		sent(a2("abort"), frame.TypeCtrlMulti, "abort")
		sent(a1(haltByte), frame.TypeCtrlSingle, "\x18")
		c.Expect(t, textPrefix("ALARM:"), eventually)
		line("$X", textPrefix("[Caution: Unlocked]"))
	})

	lines, clientHalts, diagnoseReads := goldenLines(traceText)
	if clientHalts != 1 {
		t.Fatalf("trace has %d client 0x18 writes, want exactly 1", clientHalts)
	}
	if diagnoseReads == 0 {
		t.Fatal("trace has no gateway diagnose read; the filter no longer matches anything")
	}
	got := strings.Join(lines, "\n") + "\n"
	if *update {
		if err := os.WriteFile(goldenPath, []byte(got), 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
		return
	}
	want, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden (run with -update to create it): %v", err)
	}
	if got != string(want) {
		t.Fatalf("stock wire session differs from %s (run with -update after an allowed change)\ngot:\n%s\nwant:\n%s", goldenPath, got, want)
	}
}
