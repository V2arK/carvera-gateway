package proto

import (
	"strings"
)

// diagnoseCommand is the console command whose 82 reply carries the switch
// and sensor state (docs/design.md "Switch state (diagnose)").
const diagnoseCommand = "diagnose"

// rssiField is the WiFi signal strength in a diagnose reply; it changes on
// its own and says nothing about a switch.
const rssiField = "RSSI:"

// IsDiagnose reports whether a normalised A2 line is a diagnose request.
func IsDiagnose(text string) bool {
	fields := strings.Fields(text)
	return len(fields) != 0 && strings.ToLower(fields[0]) == diagnoseCommand
}

// IsDiagTrigger reports whether the end of a client line may have changed a
// switch: any of its lines is a G-code line with an M or S word or G38.*,
// $H, $X, or a job line. Only a first line of abort, suspend or resume goes
// the priority path instead; a later one is queued with the rest.
func IsDiagTrigger(text string) bool {
	for fields := range lineFields(text) {
		if isLineDiagTrigger(fields) {
			return true
		}
	}
	return false
}

func isLineDiagTrigger(fields []string) bool {
	switch strings.ToLower(fields[0]) {
	case "$h", "$x", "play", "abort", "suspend", "resume":
		return true
	case "buffer":
		// The console hands its argument to the G-code parser.
		rest := fields[1:]
		return isGCodeTrigger(rest, strings.Join(rest, " "))
	}
	return isGCodeTrigger(fields, strings.Join(fields, " "))
}

func isGCodeTrigger(fields []string, text string) bool {
	if len(fields) == 0 {
		return false
	}
	token := strings.ToUpper(fields[0])
	if token[0] == '$' || !isGCodeToken(token) {
		return false
	}
	return anyWord(text, isTriggerWord)
}

// isTriggerWord is any M word (switches, spindle, M999), any S word (spindle
// speed) and G38 (probing charges and reads the probe).
func isTriggerWord(letter byte, n int) bool {
	return letter == 'M' || letter == 'S' || (letter == 'G' && n == 38)
}

// DiagEqual reports whether two diagnose payloads show the same state, in
// every field except RSSI. A nil payload equals nothing.
func DiagEqual(a, b []byte) bool {
	if a == nil || b == nil {
		return false
	}
	return diagKey(a) == diagKey(b)
}

func diagKey(payload []byte) string {
	s := strings.TrimRight(string(payload), "\r\n")
	s = strings.TrimSuffix(strings.TrimPrefix(s, "{"), "}")
	kept := make([]string, 0, strings.Count(s, "|")+1)
	for f := range strings.SplitSeq(s, "|") {
		if !strings.HasPrefix(f, rssiField) {
			kept = append(kept, f)
		}
	}
	return strings.Join(kept, "|")
}

// statusFields splits an 81 payload "<State|K:v|...>" into its state name
// and fields.
func statusFields(payload []byte) (state string, fields []string) {
	s := strings.TrimRight(string(payload), "\r\n")
	s = strings.TrimSuffix(strings.TrimPrefix(s, "<"), ">")
	parts := strings.Split(s, "|")
	return parts[0], parts[1:]
}

// Indexes into the 81 S: field, "rpm,target,ovr,vac[,spindleTemp],powerTemp,0,0,extout"
// on stock and CFW 2.2.0c (protocol.md "81 status grammar") and
// "rpm,target,ovr,chipclear,spindleTemp,powerTemp,0,0,extout,0" on CFW 2.3.0c
// (cfw23/Kernel.cpp:469-499).
const (
	spindleTargetIndex = 1
	vacuumModeIndex    = 3
	// modeTailLen is how many trailing S: values hold the ext-out flag on
	// every layout: "0,extout" or "extout,0", the other value constant.
	modeTailLen = 2
)

// StatusDiagKey reduces an 81 payload to what hints at a switch change:
// state name, H: present or not, spindle target zero or not, tool number,
// L: fields and the vacuum and ext-out mode flags. Two consecutive status
// replies with different keys are a diagnose trigger.
func StatusDiagKey(payload []byte) string {
	state, fields := statusFields(payload)
	var isHalted bool
	var spindle, tool, laser string
	for _, f := range fields {
		name, value, _ := strings.Cut(f, ":")
		switch name {
		case "H":
			isHalted = true
		case "S":
			spindle = spindleKey(strings.Split(value, ","))
		case "T":
			tool, _, _ = strings.Cut(value, ",")
		case "L":
			laser = value
		}
	}
	return strings.Join([]string{state, boolKey(isHalted), spindle, tool, laser}, "|")
}

// spindleKey keeps whether the spindle target is zero and the vacuum and
// ext-out mode flags; speed and temperatures change all the time. The last
// two values carry the ext-out flag whichever firmware printed them, so the
// key needs no firmware detection.
func spindleKey(v []string) string {
	if len(v) <= vacuumModeIndex {
		return strings.Join(v, ",")
	}
	isTargetZero := strings.Trim(v[spindleTargetIndex], "0.") == ""
	return boolKey(isTargetZero) + "," + v[vacuumModeIndex] + "," + strings.Join(v[len(v)-modeTailLen:], ",")
}

func boolKey(b bool) string {
	if b {
		return "1"
	}
	return "0"
}

// isPlayingIndex is is_playing in CFW's P:played,pct,secs,is_playing,parsed.
const isPlayingIndex = 3

// StatusPlaying reports whether an 81 payload shows a job playing. Stock
// 1.0.8 prints P:lines,pct,secs only while a file plays
// (FW/modules/utils/player/Player.cpp:803-805). CFW 2.2.0c prints
// P:played,pct,secs,is_playing,parsed (22/libs/Kernel.cpp:458-466) and keeps
// it after a job ends or is aborted, with is_playing 0, until the next play
// or a reboot (22/modules/utils/player/Player.cpp:1142-1185); is_playing is
// the stock condition. So with 4 or more values the 4th decides, and with
// fewer P: being there does.
func StatusPlaying(payload []byte) bool {
	_, fields := statusFields(payload)
	for _, f := range fields {
		name, value, _ := strings.Cut(f, ":")
		if name != "P" {
			continue
		}
		v := strings.Split(value, ",")
		return len(v) <= isPlayingIndex || v[isPlayingIndex] == "1"
	}
	return false
}

// StatusProgress returns an 81 payload's P: field as received, or "" if it
// has none.
func StatusProgress(payload []byte) string {
	_, fields := statusFields(payload)
	for _, f := range fields {
		if strings.HasPrefix(f, "P:") {
			return f
		}
	}
	return ""
}

// Firmware is the machine firmware as told from its status replies.
type Firmware int

const (
	// FirmwareUnknown takes the conservative branch of every rule that
	// depends on the firmware.
	FirmwareUnknown Firmware = iota
	// FirmwareStock is Makera's stock firmware 1.0.8.
	FirmwareStock
	// FirmwareCommunity is Carvera Community Firmware 2.2.0c or 2.3.0c,
	// which no rule tells apart.
	FirmwareCommunity
)

func (f Firmware) String() string {
	switch f {
	case FirmwareStock:
		return "stock"
	case FirmwareCommunity:
		return "community"
	default:
		return "unknown"
	}
}

// workCoordField is CFW's current work coordinate system field.
const workCoordField = "G"

// StatusFirmware tells the firmware from one 81 payload. Every CFW status
// carries G:, outside its running branch (22/libs/Kernel.cpp:387-392); stock
// 1.0.8's status never does (FW/libs/Kernel.cpp:256-493), its only |G: being
// in the diagnose string (:546), which is an 82 frame.
func StatusFirmware(payload []byte) Firmware {
	_, fields := statusFields(payload)
	for _, f := range fields {
		if name, _, _ := strings.Cut(f, ":"); name == workCoordField {
			return FirmwareCommunity
		}
	}
	return FirmwareStock
}
