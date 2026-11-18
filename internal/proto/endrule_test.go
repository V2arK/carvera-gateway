package proto

import (
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

func TestEndRules(t *testing.T) {
	const short, long = 5 * time.Second, 120 * time.Second
	text := func(s string) frame.Frame { return frame.Text(s) }
	cases := []struct {
		name   string
		cmd    string
		limit  time.Duration
		frames []frame.Frame
		doneAt int // index of the frame on which Done first reports true; -1 never
	}{
		{"ls ends on 84", "ls -e -s /sd", short, []frame.Frame{text("a\n"), {Type: frame.TypeLoadFinish}}, 1},
		{"ls ends on 85", "ls -e -s /sd", short, []frame.Frame{{Type: frame.TypeLoadError}}, 0},
		{"ls not on 90", "ls -e -s /sd", short, []frame.Frame{text("ok\r\n")}, -1},
		{"G0 ok", "G0 X1", short, []frame.Frame{text("ok\r\n")}, 0},
		{"G0 split ok", "G0 X1", short, []frame.Frame{text("o"), text("k\r\n")}, 1},
		{"G0 error tail", "G0 X1", short, []frame.Frame{text("error:"), text("Unsupported\n"), text("Entering Alarm/Halt state\n")}, 2},
		{"G0 ok with args", "G0 X1", short, []frame.Frame{text("ok T1\n")}, 0},
		{"$H", "$H", long, []frame.Frame{text("ok\n")}, 0},
		{"G38.2", "G38.2 Z-5", long, []frame.Frame{text("ok\n")}, 0},
		{"lowercase g38.2", "g38.2 Z-5", long, nil, -1},
		{"M6", "M6 T2", long, nil, -1},
		{"M490.1", "M490.1", long, nil, -1},
		{"M499", "M499", long, nil, -1},
		{"M600", "M600", short, []frame.Frame{text("ok\n")}, 0},
		{"M61", "M61", short, nil, -1},
		{"G28", "G28", long, nil, -1},
		{"glued M6T3", "M6T3", long, []frame.Frame{text("ok\n")}, 0},
		{"glued M6T-1", "M6T-1", long, nil, -1},
		{"M6 after T", "T3 M6", long, nil, -1},
		{"zero-padded M06", "M06 T2", long, nil, -1},
		{"zero-padded G028", "G028", long, nil, -1},
		{"glued G38.2", "G91G38.2Z-5F100", long, nil, -1},
		{"M60", "M60", short, nil, -1},
		{"glued M600", "T1M600", short, nil, -1},
		{"M6 inside a comment", "G0 X1 (M6)", short, []frame.Frame{text("ok\n")}, 0},
		{"buffered M6T3", "buffer M6T3", long, []frame.Frame{text("ok\n")}, -1},
		{"buffered G0", "buffer G0 X1", short, []frame.Frame{text("ok\n")}, -1},
		{"M6 file name", "play /sd/gcodes/M6.nc", short, []frame.Frame{text("ok\n")}, -1},
		{"version", "version", short, []frame.Frame{text("version = 1.0.8\n")}, 0},
		{"model", "model", short, []frame.Frame{text("model = C1\n")}, 0},
		{"ftype", "ftype", short, []frame.Frame{text("ftype = 1\n")}, 0},
		{"time query", "time", short, []frame.Frame{text("time = 1\n")}, 0},
		{"diagnose", "diagnose", short, []frame.Frame{text("x\n"), {Type: frame.TypeDiag}}, -1},
		{"rm", "rm /sd/a", short, []frame.Frame{{Type: frame.TypeLoadFinish}}, 0},
		{"$J", "$J X1 F100", short, []frame.Frame{text("ok\n")}, -1},
		{"$X", "$X", short, []frame.Frame{text("ok\n")}, -1},
		{"$G", "$G", short, []frame.Frame{text("ok\n")}, 0},
		{"play", "play /sd/gcodes/a.nc", short, []frame.Frame{text("ok\n")}, -1},
		{"time set", "time 1763400000", short, []frame.Frame{text("ok\n")}, -1},
		{"config-set", "config-set sd a b", short, []frame.Frame{text("ok\n")}, -1},
		{"unknown", "frobnicate", short, []frame.Frame{text("ok\n")}, -1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := EndRuleFor(c.cmd)
			if r.Limit != c.limit {
				t.Fatalf("Limit = %v, want %v", r.Limit, c.limit)
			}
			var acc Accum
			got := -1
			for i, f := range c.frames {
				if r.Done(&acc, f) {
					got = i
					break
				}
			}
			if got != c.doneAt {
				t.Fatalf("Done at frame %d, want %d", got, c.doneAt)
			}
		})
	}
}

func TestNeedsMarker(t *testing.T) {
	for _, c := range []string{"$J X1 F100", "$J=G91X1F100", "$j=G91X1F100", "$X", "$X extra", "play /sd/gcodes/a.nc", "time 1763400000", "config-set sd a b", "buffer M6T3"} {
		if !EndRuleFor(c).NeedsMarker() {
			t.Errorf("NeedsMarker(%q) = false", c)
		}
	}
	for _, c := range []string{"G0 X1", "ls /sd", "version", "$H", "diagnose"} {
		if EndRuleFor(c).NeedsMarker() {
			t.Errorf("NeedsMarker(%q) = true", c)
		}
	}
}

func TestAccumErrorPending(t *testing.T) {
	r := EndRuleFor("G0 X1")
	var acc Accum
	r.Done(&acc, frame.Text("error:"))
	if acc.ErrorPending() {
		t.Fatal("error pending before the line completes")
	}
	r.Done(&acc, frame.Text("Unsupported\n"))
	if !acc.ErrorPending() {
		t.Fatal("error line complete but not pending")
	}
}
