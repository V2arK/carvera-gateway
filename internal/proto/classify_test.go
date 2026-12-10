package proto

import (
	"strings"
	"testing"
)

func TestNormalizeA2(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
		ok   bool
	}{
		{"trims CRLF", "G0 X1\r\n", "G0 X1", true},
		{"newline only is empty", "\n", "", false},
		{"spaces only", "  \t\r\n", "", false},
		{"255-byte G1", "G1" + strings.Repeat(" ", 253), "", false},
		{"254-byte G1", "G1" + strings.Repeat(" ", 252), "G1" + strings.Repeat(" ", 252), true},
		{"244-byte config-set", "config-set" + strings.Repeat("a", 234), "", false},
		{"243-byte config-set", "config-set" + strings.Repeat("a", 233), "config-set" + strings.Repeat("a", 233), true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok := NormalizeA2([]byte(c.in))
			if ok != c.ok || got != c.want {
				t.Fatalf("NormalizeA2 = (%d bytes, %v), want (%d bytes, %v)", len(got), ok, len(c.want), c.ok)
			}
		})
	}
}

func TestIsRealtime(t *testing.T) {
	for _, b := range []byte{'!', '~', 0x18} {
		if !IsRealtime(b) {
			t.Errorf("IsRealtime(%#x) = false", b)
		}
	}
	for _, b := range []byte{'?', 0x1A, 'a'} {
		if IsRealtime(b) {
			t.Errorf("IsRealtime(%#x) = true", b)
		}
	}
}

func TestIsPriority(t *testing.T) {
	for _, s := range []string{"abort", "suspend", "resume", "ABORT"} {
		if !IsPriority(s) {
			t.Errorf("IsPriority(%q) = false", s)
		}
	}
	for _, s := range []string{"resumeX", "play x", "", "G0"} {
		if IsPriority(s) {
			t.Errorf("IsPriority(%q) = true", s)
		}
	}
}

func TestParseB0(t *testing.T) {
	op, path, ok := ParseB0([]byte("upload /sd/gcodes/a.nc.lz\n"))
	if op != "upload" || path != "/sd/gcodes/a.nc.lz" || !ok {
		t.Fatalf("got (%q, %q, %v)", op, path, ok)
	}
	op, path, ok = ParseB0([]byte("download /sd/a.nc\r\n"))
	if op != "download" || path != "/sd/a.nc" || !ok {
		t.Fatalf("got (%q, %q, %v)", op, path, ok)
	}
	for _, bad := range []string{"", "upload\n", "delete /sd/a\n"} {
		if _, _, ok := ParseB0([]byte(bad)); ok {
			t.Errorf("ParseB0(%q) ok", bad)
		}
	}
}

func TestMarker(t *testing.T) {
	if got := MarkerLine(7); got != "echo gw7" {
		t.Fatalf("MarkerLine = %q", got)
	}
	if n, ok := IsMarkerReply([]byte("echo: gw7\r\n")); n != 7 || !ok {
		t.Fatalf("got (%d, %v)", n, ok)
	}
	for _, bad := range []string{"echo: hi\r\n", "echo: gw\r\n", "echo: gwx\r\n"} {
		if _, ok := IsMarkerReply([]byte(bad)); ok {
			t.Errorf("IsMarkerReply(%q) ok", bad)
		}
	}
}

func TestPriorityConfirmed(t *testing.T) {
	cases := []struct {
		line, reply string
		want        bool
	}{
		{"abort", "Not currently playing\r\n", true},
		{"abort", "Aborted\n", true},
		{"abort", "Abort already pending\r\n", true},
		{"suspend", "Abort already pending\r\n", false},
		{"suspend", "Already suspended!\n", true},
		{"suspend", "Suspending , waiting for queue to empty...\n", true},
		{"suspend", "Suspended, waiting\n", true},
		{"suspend", "Suspend cleared\n", false},
		{"suspend", "Can not suspend when not playing file!\n", true},
		{"resume", "Resuming playing...\n", true},
		{"resume", "Playing file resumed\n", true},
		{"resume", "Not suspended\n", true},
		{"resume", "Aborted ...", false},
		{"play x", "Aborted\n", false},
	}
	for _, c := range cases {
		if got := PriorityConfirmed(c.line, []byte(c.reply)); got != c.want {
			t.Errorf("PriorityConfirmed(%q, %q) = %v", c.line, c.reply, got)
		}
	}
}

func TestIsAbortPending(t *testing.T) {
	if !IsAbortPending([]byte("Abort already pending\r\n")) {
		t.Error("IsAbortPending(the 2.3.0c text) = false")
	}
	for _, s := range []string{"Aborted playing or paused file. \r\n", "Not currently playing\r\n"} {
		if IsAbortPending([]byte(s)) {
			t.Errorf("IsAbortPending(%q) = true", s)
		}
	}
}

func TestIsHaltConfirmation(t *testing.T) {
	for _, s := range []string{
		"ALARM: Abort during cycle\r\n", "HALTED, M999 or $X to exit HALT state\r\n", "ERROR: Abort during cycle\r\n",
	} {
		if !IsHaltConfirmation([]byte(s)) {
			t.Errorf("IsHaltConfirmation(%q) = false", s)
		}
	}
	for _, s := range []string{"ALARM: Hard limit X\n", "ERROR: error in gcode. See MDI for more details\n"} {
		if IsHaltConfirmation([]byte(s)) {
			t.Errorf("IsHaltConfirmation(%q) = true", s)
		}
	}
}

func TestIsBroadcastText(t *testing.T) {
	for _, s := range []string{
		"ALARM: Hard limit X\n", "HALTED, M999 or $X to exit HALT state\r\n", "echo: hi\r\n",
		"Done ATC\n", "[PRB:1.0,2.0,3.0:1]\n", "Suspending , waiting for queue to empty...\n",
		"Playing file resumed\n", "Not currently playing\r\n", "Resuming\n", "Not suspended\n",
		"Already suspended\n", "Can not suspend when not playing file!\n", "Abort already pending\r\n",
	} {
		if !IsBroadcastText([]byte(s)) {
			t.Errorf("IsBroadcastText(%q) = false", s)
		}
	}
	for _, s := range []string{"version = 1.0.8\n", "ok\r\n"} {
		if IsBroadcastText([]byte(s)) {
			t.Errorf("IsBroadcastText(%q) = true", s)
		}
	}
}

func TestIsStrayOK(t *testing.T) {
	for _, s := range []string{"ok\r\n", "ok\n"} {
		if !IsStrayOK([]byte(s)) {
			t.Errorf("IsStrayOK(%q) = false", s)
		}
	}
	if IsStrayOK([]byte("ok T1\n")) {
		t.Error("ok T1 treated as stray")
	}
}

func TestIsStaleMarker(t *testing.T) {
	for _, s := range []string{"echo: gw7\r\n", "echo: gwabc\n", "echo: gw"} {
		if !IsStaleMarker([]byte(s)) {
			t.Errorf("IsStaleMarker(%q) = false", s)
		}
	}
	for _, s := range []string{"echo: hi\r\n", "ok\n"} {
		if IsStaleMarker([]byte(s)) {
			t.Errorf("IsStaleMarker(%q) = true", s)
		}
	}
}

func TestTakesOverLink(t *testing.T) {
	for _, s := range []string{
		"baud 921600", "BAUD 115200", "baudrate 9600", "bAUD 9600",
		"M485.1", "N10 M485.1", "N10M485", "n10 M485.1", "buffer N10 M485.1", "#1=5 M485.1", "G0 X1 M485.1", "M485X1", "buffer M485.1", "G0 X1\nbaud 9600",
		"config-set sd protocol smoothie", "config-set sd uart.baud_rate 921600",
	} {
		if !TakesOverLink(s) {
			t.Errorf("TakesOverLink(%q) = false", s)
		}
	}
	for _, s := range []string{
		"baud", "M48", "M4850", "echo baud 9600", "G0 X485",
		"config-set sd wifi.enable false", "config-get sd protocol",
	} {
		if TakesOverLink(s) {
			t.Errorf("TakesOverLink(%q) = true", s)
		}
	}
}
