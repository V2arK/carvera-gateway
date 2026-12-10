package proto

import (
	"fmt"
	"testing"
)

func TestIsDiagnose(t *testing.T) {
	for line, want := range map[string]bool{
		"diagnose":      true,
		"DIAGNOSE":      true,
		" diagnose ":    true,
		"diagnose x":    true,
		"diagnosed":     false,
		"version":       false,
		"echo diagnose": false,
	} {
		if got := IsDiagnose(line); got != want {
			t.Errorf("IsDiagnose(%q) = %v, want %v", line, got, want)
		}
	}
}

func TestIsDiagTrigger(t *testing.T) {
	for line, want := range map[string]bool{
		"M821":                 true,
		"M822":                 true,
		"m821":                 true,
		"M3 S10000":            true,
		"S8000":                true,
		"G0 X1 M3":             true,
		"G1X1S500":             true,
		"M999":                 true,
		"$H":                   true,
		"$h":                   true,
		"$X":                   true,
		"G38.2 Z-5":            true,
		"G91G38.2Z-5F100":      true,
		"play /sd/gcodes/a.nc": true,
		"abort":                true,
		"suspend":              true,
		"resume":               true,
		"buffer M821":          true,
		"time\nplay /sd/a.nc":  true,
		"G0 X1\nM3 S1000":      true,
		"G0 X1\nabort":         true,
		"version\nG0 X1":       false,
		"G0 X1":                false,
		"G28":                  false,
		"G0 X1 (M3)":           false,
		"G0 X1 ; S100":         false,
		"T1":                   false,
		"$J=G91X1F100":         false,
		"version":              false,
		"diagnose":             false,
		"time 1763400000":      false,
		"buffer G0 X1":         false,
		"echo M821":            false,
		"config-set sd a b":    false,
	} {
		if got := IsDiagTrigger(line); got != want {
			t.Errorf("IsDiagTrigger(%q) = %v, want %v", line, got, want)
		}
	}
}

func TestDiagEqualIgnoresRSSI(t *testing.T) {
	base := []byte("{S:0,0|L:0,0|V:1,29|E:0,0,0,0,0,0,0,1|I:0|RSSI:-73}\n")
	cases := []struct {
		name string
		b    string
		want bool
	}{
		{"identical", string(base), true},
		{"RSSI only", "{S:0,0|L:0,0|V:1,29|E:0,0,0,0,0,0,0,1|I:0|RSSI:-51}\n", true},
		{"RSSI missing", "{S:0,0|L:0,0|V:1,29|E:0,0,0,0,0,0,0,1|I:0}\n", true},
		{"light", "{S:0,0|L:1,0|V:1,29|E:0,0,0,0,0,0,0,1|I:0|RSSI:-73}\n", false},
		{"endstop", "{S:0,0|L:0,0|V:1,29|E:0,1,0,0,0,0,0,1|I:0|RSSI:-73}\n", false},
		{"field added", "{S:0,0|L:0,0|V:1,29|E:0,0,0,0,0,0,0,1|I:0|P:0,0|RSSI:-73}\n", false},
	}
	for _, c := range cases {
		if got := DiagEqual(base, []byte(c.b)); got != c.want {
			t.Errorf("%s: DiagEqual = %v, want %v", c.name, got, c.want)
		}
	}
	if DiagEqual(nil, base) {
		t.Error("DiagEqual(nil, frame) = true, want false")
	}
}

func TestStatusDiagKey(t *testing.T) {
	const idle = "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:1.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1|W:0.00|C:2,0,0,1>\n"
	key := StatusDiagKey([]byte(idle))
	same := []string{
		// Positions, feed, temperatures and the spindle's actual speed move
		// constantly and say nothing about a switch.
		"<Idle|MPos:5.0000,0.0000,0.0000,0.0000,0.0000|WPos:9.0000,0.0000,0.0000,0.0000,0.0000|F:10.0,3000.0,100.0|S:12.0,0.0,100.0,0,25.5,33.0,0,0,0|T:1,0.500,-1|W:1.00|C:2,0,0,1>\n",
	}
	different := map[string]string{
		"state":          "<Run|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:1.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1|W:0.00|C:2,0,0,1>\n",
		"H present":      "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:1.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1|W:0.00|H:1|C:2,0,0,1>\n",
		"spindle target": "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:1.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,8000.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1|W:0.00|C:2,0,0,1>\n",
		"tool":           "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:1.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:2,0.000,-1|W:0.00|C:2,0,0,1>\n",
		"laser":          "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:1.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1|W:0.00|L:1, 0, 0, 0,100|C:2,0,0,1>\n",
		"vacuum mode":    "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:1.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,1,24.5,31.0,0,0,0|T:1,0.000,-1|W:0.00|C:2,0,0,1>\n",
		"ext-out mode":   "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:1.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,1|T:1,0.000,-1|W:0.00|C:2,0,0,1>\n",
	}
	for _, s := range same {
		if got := StatusDiagKey([]byte(s)); got != key {
			t.Errorf("key changed for %q:\n got %q\nwant %q", s, got, key)
		}
	}
	for name, s := range different {
		if got := StatusDiagKey([]byte(s)); got == key {
			t.Errorf("%s: key unchanged (%q)", name, got)
		}
	}
}

func TestStatusDiagKeyExtOutOnEveryLayout(t *testing.T) {
	// %s is the ext-out flag; the temperatures differ between off and on so
	// a key that kept them would change for the wrong reason.
	layouts := []struct {
		name, format string
	}{
		{"stock without spindle temperature", "<Idle|MPos:0,0,0,0,0|S:0.0,0.0,100.0,0,%s,0,0,%s|T:1,0.000,-1|C:2,0,0,1>\n"},
		{"stock and CFW 2.2.0c", "<Idle|MPos:0,0,0,0,0|S:0.0,0.0,100.0,0,%s,31.0,0,0,%s|T:1,0.000,-1|C:2,0,0,1|PWM:0.000>\n"},
		{"CFW 2.3.0c", "<Idle|MPos:0,0,0,0,0|S:0.0,0.0,100.0,0,%s,31.0,0,0,%s,0|T:1,0.000,-1,0|C:2,0,0,1>\n"},
	}
	for _, l := range layouts {
		off := StatusDiagKey([]byte(fmt.Sprintf(l.format, "24.5", "0")))
		on := StatusDiagKey([]byte(fmt.Sprintf(l.format, "26.0", "1")))
		warmer := StatusDiagKey([]byte(fmt.Sprintf(l.format, "26.0", "0")))
		if off == on {
			t.Errorf("%s: ext-out flag does not change the key (%q)", l.name, off)
		}
		if off != warmer {
			t.Errorf("%s: a temperature changes the key:\n got %q\nwant %q", l.name, warmer, off)
		}
	}
}

func TestStatusPlaying(t *testing.T) {
	cases := map[string]bool{
		"<Idle|MPos:0,0,0,0,0|C:2,0,0,1>\n":                 false,
		"<Idle|MPos:0,0,0,0,0|P:0,75,1|C:2,0,0,1>\n":        true,
		"<Run|MPos:0,0,0,0,0|P:10,5,3|C:2,0,0,1>\n":         true,
		"<Run|MPos:0,0,0,0,0|P:10,5,3,1,10|C:2,0,0,1>\n":    true,
		"<Idle|MPos:0,0,0,0,0|P:10,100,3,0,10|C:2,0,0,1>\n": false,
		"<Idle|MPos:0,0,0,0,0|C:2,0,0,1|PWM:1>\n":           false,
	}
	for payload, want := range cases {
		if got := StatusPlaying([]byte(payload)); got != want {
			t.Errorf("StatusPlaying(%q) = %v, want %v", payload, got, want)
		}
	}
}

func TestStatusProgress(t *testing.T) {
	cases := map[string]string{
		"<Idle|MPos:0,0,0,0,0|C:2,0,0,1>\n":              "",
		"<Run|MPos:0,0,0,0,0|P:10,5,3|C:2,0,0,1>\n":      "P:10,5,3",
		"<Run|MPos:0,0,0,0,0|P:10,5,3,1,10|C:2,0,0,1>\n": "P:10,5,3,1,10",
		"<Idle|MPos:0,0,0,0,0|C:2,0,0,1|PWM:1>\n":        "",
	}
	for payload, want := range cases {
		if got := StatusProgress([]byte(payload)); got != want {
			t.Errorf("StatusProgress(%q) = %q, want %q", payload, got, want)
		}
	}
}

func TestStatusFirmware(t *testing.T) {
	const (
		stockExample = "<Idle|MPos:-10.0000,-5.0000,-1.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1|W:0.00|C:2,0,0,1>\n"
		cfw          = "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|R:0.0000|G:0|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1,0|W:0.00|C:2,0,0,1|PWM:0.000>\n"
		gInValue     = "<Idle|MPos:0,0,0,0,0|L:G:1, 0, 0, 0,100|H:G:|C:2,0,0,1>\n"
	)
	cases := map[string]Firmware{stockExample: FirmwareStock, cfw: FirmwareCommunity, gInValue: FirmwareStock}
	for payload, want := range cases {
		if got := StatusFirmware([]byte(payload)); got != want {
			t.Errorf("StatusFirmware(%q) = %v, want %v", payload, got, want)
		}
	}
}
