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
		{"$G", "$G", short, []frame.Frame{text("ok\n")}, -1},
		{"$H ok-line", "$H", long, []frame.Frame{text("[Caution]\n"), text("ok\n")}, 1},
		{"continuous jog ^Y", "$J -c X1 F1000", long, []frame.Frame{text("^Y\n")}, 0},
		{"continuous jog ok", "$J -C Y-1", long, []frame.Frame{text("ok\n")}, 0},
		{"continuous jog last option", "$J X1 -c", long, []frame.Frame{text("error:bad axis -\n")}, -1},
		{"continuous jog error then ^Y", "$J -c X1", long, []frame.Frame{text("error:Soft Endstop X would be exceeded - ignore jog command\n"), text("^Y\n")}, 1},
		{"continuous jog split ^Y", "$J -c X1", long, []frame.Frame{text("^"), text("Y\n")}, 1},
		{"G4 S10", "G4 S10", long, []frame.Frame{text("ok\n")}, 0},
		{"G04 P2", "G04 P2", long, nil, -1},
		{"M400", "M400", long, nil, -1},
		{"M466 probe", "M466 Z-200 S2", long, nil, -1},
		{"M460.3", "M460.3", long, nil, -1},
		{"M469.1", "M469.1 X1", long, nil, -1},
		{"G40", "G40", short, nil, -1},
		{"M4000", "M4000", short, nil, -1},
		{"M46", "M46", short, nil, -1},
		{"M4600", "M4600", short, nil, -1},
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
	for _, c := range []string{"$J X1 F100", "$J=G91X1F100", "$j=G91X1F100", "$X", "$X extra", "play /sd/gcodes/a.nc", "time 1763400000", "config-set sd a b", "buffer M6T3",
		"$F S100", "$O S80", "$G", "$I", "$#", "cat /sd/a.txt", "cat /sd/a.txt -d 1"} {
		if !EndRuleFor(c).NeedsMarker() {
			t.Errorf("NeedsMarker(%q) = false", c)
		}
	}
	for _, c := range []string{"G0 X1", "ls /sd", "version", "$H", "diagnose", "$J -c X1 F1000", "$J -C Y-1", "$J X1 -c", "G4 S10"} {
		if EndRuleFor(c).NeedsMarker() {
			t.Errorf("NeedsMarker(%q) = true", c)
		}
	}
}

func TestIsBlocking(t *testing.T) {
	for _, c := range []string{"$H", "G4 S10", "G04 P2", "M400", "M466 Z-200 S2", "M460.3", "M469.1 X1", "M6 T2", "G28", "G38.2 Z-5", "M495 X0Y0P1", "buffer M6T3"} {
		if !EndRuleFor(c).IsBlocking() {
			t.Errorf("IsBlocking(%q) = false", c)
		}
	}
	for _, c := range []string{"$J -c X1 F1000", "$J -C Y-1", "$J X1 -c", "$J X1 F100", "G0 X1", "G40", "M4000", "M46", "M4600", "buffer G0 X1", "version"} {
		if EndRuleFor(c).IsBlocking() {
			t.Errorf("IsBlocking(%q) = true", c)
		}
	}
}

func TestIsContinuousJog(t *testing.T) {
	for _, c := range []string{"$J -c X1 F1000", "$J -C Y-1", "$J X1 -c", "$j -c X1"} {
		if !IsContinuousJog(c) {
			t.Errorf("IsContinuousJog(%q) = false", c)
		}
	}
	for _, c := range []string{"$J X1 F100", "$J=G91X1F100", "$J -cX1", "G0 X1 -c", "$H", "", "echo $J -c"} {
		if IsContinuousJog(c) {
			t.Errorf("IsContinuousJog(%q) = true", c)
		}
	}
}

func TestJogEndSeen(t *testing.T) {
	r := EndRuleFor("$J -c X1")
	var acc Accum
	r.Done(&acc, frame.Text("ok\n"))
	if acc.JogEndSeen() {
		t.Fatal("ok counted as the firmware's ^Y")
	}
	var acc2 Accum
	r.Done(&acc2, frame.Text("^Y\n"))
	if !acc2.JogEndSeen() {
		t.Fatal("^Y not seen")
	}
}

func TestCatDelay(t *testing.T) {
	cases := []struct {
		text  string
		isCat bool
		delay time.Duration
	}{
		{"cat /sd/a.txt", true, 0},
		{"cat /sd/a.txt -d 1", true, time.Second},
		{"cat /sd/a.txt 5 -d 3", true, 3 * time.Second},
		{"cat /sd/a.txt -d x", true, 0},
		{"cat /sd/a.txt -d +5", true, 5 * time.Second},
		{"cat /sd/a.txt -d -5", true, 0},
		{"cat /sd/a.txt -d", true, 0},
		{"catalog", false, 0},
		{"G0 X1", false, 0},
	}
	for _, c := range cases {
		if got := IsCat(c.text); got != c.isCat {
			t.Errorf("IsCat(%q) = %v, want %v", c.text, got, c.isCat)
		}
		if got := CatDelay(c.text); got != c.delay {
			t.Errorf("CatDelay(%q) = %v, want %v", c.text, got, c.delay)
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
