// Package proto classifies client and machine traffic for the gateway.
package proto

import (
	"bytes"
	"strings"
)

const (
	// MaxA2Payload is the firmware's limit for one A2 command payload.
	MaxA2Payload = 254
	// markerSuffixLen is len("\necho gw999"), the room the end marker needs.
	markerSuffixLen = 11

	maxMarkedA2Payload = MaxA2Payload - markerSuffixLen
)

// NormalizeA2 trims trailing CR/LF from an A2 payload and checks that the
// line, plus the end marker when its command needs one, fits the firmware limit.
func NormalizeA2(payload []byte) (text string, ok bool) {
	text = strings.TrimRight(string(payload), "\r\n")
	if strings.TrimSpace(text) == "" || len(text) > MaxA2Payload {
		return "", false
	}
	if len(text) > maxMarkedA2Payload && EndRuleFor(text).NeedsMarker() {
		return "", false
	}
	return text, true
}

// IsRealtime reports whether b is a realtime control byte (feed hold, cycle
// start, soft reset).
func IsRealtime(b byte) bool { return b == '!' || b == '~' || b == 0x18 }

// IsPriority reports whether the line is abort, suspend or resume.
func IsPriority(text string) bool {
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return false
	}
	switch strings.ToLower(fields[0]) {
	case "abort", "suspend", "resume":
		return true
	}
	return false
}

// TakesOverLink reports whether any line of a normalised A2 would change the
// serial rate, framing or UART and cut the gateway's link: a `baud…` command
// with an argument (the shell matches by prefix,
// 22/modules/utils/simpleshell/SimpleShell.cpp:366-371), a G-code line (also
// as a `buffer` argument) with an M485 word of any subcode
// (SimpleShell.cpp:340-347), or `config-set` of the protocol or a uart key
// (22/config2.default:82,327).
func TakesOverLink(text string) bool {
	for fields := range lineFields(text) {
		if isLinkTakeoverLine(fields) {
			return true
		}
	}
	return false
}

func isLinkTakeoverLine(fields []string) bool {
	command := strings.ToLower(fields[0])
	switch {
	case strings.HasPrefix(command, "baud"):
		return len(fields) > 1
	case command == "buffer":
		return isM485Line(fields[1:])
	case command == "config-set":
		if len(fields) < 3 {
			return false
		}
		key := strings.ToLower(fields[2])
		return key == "protocol" || strings.HasPrefix(key, "uart")
	}
	return isM485Line(fields)
}

// isM485Line reports whether fields is a G-code line with an M485 word. The
// dispatcher takes a line whose first character is G, M, T, S, N (a line
// number it strips) or # (a variable assignment parsed as one G-code) as
// G-code (22/modules/communication/GcodeDispatch.cpp:84-95,108,160-168).
func isM485Line(fields []string) bool {
	if len(fields) == 0 || strings.IndexByte("GMTSN#", strings.ToUpper(fields[0])[0]) < 0 {
		return false
	}
	return anyWord(strings.Join(fields, " "), func(letter byte, n int) bool { return letter == 'M' && n == 485 })
}

// ParseB0 splits a B0 file-start payload "<upload|download> <path>".
func ParseB0(payload []byte) (op string, path string, ok bool) {
	line := strings.TrimRight(string(payload), "\r\n")
	op, path, found := strings.Cut(line, " ")
	if !found || path == "" || (op != "upload" && op != "download") {
		return "", "", false
	}
	return op, path, true
}

// priorityConfirmations: both firmwares print `Can not suspend` when no file
// plays (FW/modules/utils/player/Player.cpp:875-877,
// 22/modules/utils/player/Player.cpp:1316-1319). Community Firmware 2.3.0c
// answers an abort while one is pending with abortPendingText
// (cfw23/Player.cpp:1085-1087).
var priorityConfirmations = map[string][]string{
	"abort":   {"Aborted", "Not currently playing", abortPendingText},
	"suspend": {"Suspending", "Suspended,", "Already suspended", "Can not suspend"},
	"resume":  {"Resuming", "Playing file resumed", "Not suspended"},
}

// abortPendingText confirms a repeated abort only: the pending one has not
// finished yet.
const abortPendingText = "Abort already pending"

// IsAbortPending reports the firmware's reply to an abort while an earlier
// one is still finishing.
func IsAbortPending(payload []byte) bool {
	return bytes.HasPrefix(payload, []byte(abortPendingText))
}

// PriorityConfirmed reports whether payload is a reply that confirms the
// priority line (abort, suspend or resume) took effect.
func PriorityConfirmed(line string, payload []byte) bool {
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return false
	}
	for _, prefix := range priorityConfirmations[strings.ToLower(fields[0])] {
		if bytes.HasPrefix(payload, []byte(prefix)) {
			return true
		}
	}
	return false
}

// IsHaltConfirmation reports whether payload is the firmware's halt text;
// Community Firmware prints it as an ERROR
// (22/modules/communication/SerialConsole.cpp:243-249).
func IsHaltConfirmation(payload []byte) bool {
	return bytes.HasPrefix(payload, []byte("ALARM: Abort during cycle")) ||
		bytes.HasPrefix(payload, []byte("ERROR: Abort during cycle")) ||
		bytes.HasPrefix(payload, []byte("HALTED"))
}

// broadcastPrefixes include every priority-line confirmation, so a reply to a
// re-sent abort/suspend/resume reaches all clients even after the first
// confirmation was already matched.
var broadcastPrefixes = []string{
	"ALARM", "ERROR", "HALTED", "echo:", "Done ATC", "Done printing", "[PRB:",
	"Aborted", "Not currently playing", "Suspend", "Playing file resumed", "Job restarted",
	"Resuming", "Not suspended", "Already suspended", "Can not suspend", abortPendingText,
}

// IsBroadcastText reports whether 90 text goes to every client even inside
// another client's transaction.
func IsBroadcastText(payload []byte) bool {
	for _, prefix := range broadcastPrefixes {
		if bytes.HasPrefix(payload, []byte(prefix)) {
			return true
		}
	}
	return false
}

// IsStrayOK reports whether payload is a bare "ok" line, which outside a
// transaction belongs to one that already timed out.
func IsStrayOK(payload []byte) bool {
	return bytes.Equal(payload, []byte("ok\r\n")) || bytes.Equal(payload, []byte("ok\n"))
}
