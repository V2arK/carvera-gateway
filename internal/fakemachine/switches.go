package fakemachine

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

// diagFields is the field order of the firmware's diagnose reply
// (protocol.md "Captured round trips"; SimpleShell.cpp:931-1075).
var diagFields = []string{"S", "L", "V", "F", "G", "T", "C", "E", "P", "I", "RSSI"}

func defaultDiag() map[string]string {
	return map[string]string{
		"S": "0,0", "L": "0,0", "V": "0,0", "F": "0,0", "G": "0,0,0,0,0",
		"T": "0", "C": "0", "E": "0,0,0,0,0,0,0,0", "P": "0,0", "I": "0", "RSSI": "-60",
	}
}

// switchWord is the diagnose value one M word sets: field, value index, value.
type switchWord struct {
	field string
	index int
	value string
}

// extOutIndex is the external output's place in the G field
// "..,beep,extin,extout,val".
const extOutIndex = 3

var switchWords = map[int]switchWord{
	3:   {"S", 0, "1"},
	5:   {"S", 0, "0"},
	801: {"V", 0, "1"},
	802: {"V", 0, "0"},
	811: {"F", 0, "1"},
	812: {"F", 0, "0"},
	821: {"L", 0, "1"},
	822: {"L", 0, "0"},
	831: {"T", 0, "1"},
	832: {"T", 0, "0"},
	841: {"C", 0, "1"},
	842: {"C", 0, "0"},
	851: {"G", extOutIndex, "1"},
	852: {"G", extOutIndex, "0"},
}

// playingField is what the status reply carries while a job plays.
const playingField = "|P:10,5,3"

// SetDiag changes one diagnose field on its own, as an endstop, the e-stop or
// a fan can without any command.
func (m *Machine) SetDiag(field, value string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.diag[field] = value
}

// Diag returns one diagnose field.
func (m *Machine) Diag(field string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.diag[field]
}

// Diagnoses counts the diagnose lines the console accepted.
func (m *Machine) Diagnoses() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.diagnoses
}

// ConsoleDropped counts console lines dropped because the ring was full.
func (m *Machine) ConsoleDropped() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ringDropped
}

// SetPlaying makes status replies carry P:, as they do while a job plays.
func (m *Machine) SetPlaying(isPlaying bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.isPlaying = isPlaying
}

// HoldConsole keeps queued console lines from running for d while frames
// are still received and `?` answered, as during a G4 dwell, $H, a tool
// change or probing (protocol.md "Firmware behaviour observed on
// hardware"). RealisticRx, or CFW, where it is a blocking step that holds
// the next A2 or B0 and everything behind it (cfw.go).
func (m *Machine) HoldConsole(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.holdUntil = time.Now().Add(d)
}

func (m *Machine) consoleHeldAt(t time.Time) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return t.Before(m.holdUntil)
}

func (m *Machine) consoleHoldEnd() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.holdUntil
}

func (m *Machine) renderDiag() []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	parts := make([]string, len(diagFields))
	for i, f := range diagFields {
		parts[i] = f + ":" + m.diag[f]
	}
	return []byte("{" + strings.Join(parts, "|") + "}\n")
}

// applySwitches updates the diagnose state from a G-code line's M and S
// words; S sets the spindle speed.
func (m *Machine) applySwitches(line string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := strings.ToUpper(line)
	for i := 0; i < len(s); {
		c := s[i]
		if c < 'A' || c > 'Z' {
			i++
			continue
		}
		j := i + 1
		for j < len(s) && s[j] >= '0' && s[j] <= '9' {
			j++
		}
		n, err := strconv.Atoi(s[i+1 : j])
		i = j
		if err != nil {
			continue
		}
		switch c {
		case 'M':
			if w, ok := switchWords[n]; ok {
				m.setDiagValue(w.field, w.index, w.value)
			}
		case 'S':
			m.setDiagValue("S", 1, strconv.Itoa(n))
		}
	}
}

func (m *Machine) setDiagValue(field string, index int, value string) {
	v := strings.Split(m.diag[field], ",")
	if index < len(v) {
		v[index] = value
		m.diag[field] = strings.Join(v, ",")
	}
}

// ringUsed is how many bytes of the console ring the lines not yet run take.
func (m *Machine) ringUsed() int {
	n := 0
	for _, l := range m.rx.lines {
		n += len(l) + 1
	}
	return n
}

// countDiagnoses counts the diagnose lines of one accepted console payload.
func (m *Machine) countDiagnoses(payload []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fw == Community220 {
		if string(payload) == "diagnose" {
			m.diagnoses++
		}
		return
	}
	for line := range strings.SplitSeq(string(payload), "\n") {
		if line == "diagnose" {
			m.diagnoses++
		}
	}
}

// playerCommands are the console commands the player module handles; it
// ignores them all while the firmware is halted.
var playerCommands = map[string]bool{
	"play": true, "progress": true, "abort": true, "suspend": true, "resume": true,
	"goto": true, "buffer": true, "upload": true, "download": true,
}

// jogMove is a parsed `$J` line.
type jogMove struct {
	isContinuous bool
	deltas       map[byte]float64
}

// jogUsage is what `$J` without arguments prints
// (FW/.../SimpleShell.cpp:1967-1970, 22/.../SimpleShell.cpp:2722-2726).
var jogUsage = map[bool]string{
	false: "usage: $J X0.01 [F0.5] - axis can be XYZABC, optional speed is scale of max_rate\n",
	true:  "usage: $J [-c] X0.01 [S0.5|Fnnn] - axis can be XYZABC, optional speed is scale of max_rate or feedrate. -c turns on continuous jog mode\n",
}

// airAxes are the Air's five motors; C names a sixth it lacks.
const airAxes = "XYZAB"

// parseJog follows the firmware's `$J` parser, which splits at spaces only
// (FW/.../SimpleShell.cpp:1967-1995, 22/.../SimpleShell.cpp:2703-2790); on
// error it returns the reply text. Stock takes only axes and F.
func parseJog(line string, isCFW bool) (jogMove, string) {
	j := jogMove{deltas: map[byte]float64{}}
	// shift_parameter skips the command word; an empty rest is usage.
	_, rest, _ := strings.Cut(line, " ")
	if strings.Trim(rest, " ") == "" {
		return j, jogUsage[isCFW]
	}
	for _, p := range strings.Split(rest, " ") {
		if p == "" {
			continue
		}
		if isCFW && len(p) == 2 && p[0] == '-' {
			switch upper(p[1]) {
			case 'C':
				j.isContinuous = true
			case 'R':
			default:
				return j, fmt.Sprintf("error:illegal option %c\n", p[1])
			}
			continue
		}
		ax := upper(p[0])
		if ax == 'F' || (isCFW && ax == 'S') {
			continue
		}
		if !strings.ContainsRune("XYZABC", rune(ax)) {
			return j, fmt.Sprintf("error:bad axis %c\n", ax)
		}
		if !strings.ContainsRune(airAxes, rune(ax)) {
			return j, fmt.Sprintf("error:axis out of range %c\n", ax)
		}
		j.deltas[ax] = leadingFloat(p[1:])
	}
	if isCFW && !j.moves() {
		return j, "error:no delta jog specified\n"
	}
	return j, ""
}

func (j jogMove) moves() bool {
	for _, d := range j.deltas {
		if d != 0 {
			return true
		}
	}
	return false
}

func upper(c byte) byte {
	if c >= 'a' && c <= 'z' {
		return c - 'a' + 'A'
	}
	return c
}

// leadingFloat parses the number at the start of s like strtof, 0 if none.
func leadingFloat(s string) float64 {
	end := 0
	for end < len(s) && strings.ContainsRune("+-.0123456789", rune(s[end])) {
		end++
	}
	for ; end > 0; end-- {
		if v, err := strconv.ParseFloat(s[:end], 64); err == nil {
			return v
		}
	}
	return 0
}

// jog runs a stock `$J`; a successful one prints nothing (SimpleShell.cpp:354-357).
func (m *Machine) jog(line string) {
	j, errText := parseJog(line, false)
	if errText != "" {
		m.reply(0, frame.Text(errText))
		return
	}
	m.startJog(j)
}

// startJog counts a jog that moves and releases a latched limit when it
// moves that axis off the switch.
func (m *Machine) startJog(j jogMove) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jogs++
	if m.limitAxis != 0 && j.deltas[m.limitAxis] < 0 {
		m.releaseLimitLocked()
	}
}

// releaseLimitLocked ends a latched limit once the axis leaves the switch
// (22/modules/tools/endstops/Endstops.cpp:543-560).
func (m *Machine) releaseLimitLocked() {
	m.limitAxis = 0
	if m.state == "Home" {
		m.state = "Idle"
	}
}

// unlock clears the halt ($X, M999). A latched limit keeps the endstop
// module busy, which status reports as Home (22/libs/Kernel.cpp:254-269,
// 22/.../Endstops.cpp:1756-1759; FW/libs/Kernel.cpp:244-245,
// FW/.../Endstops.cpp:1502-1504).
func (m *Machine) unlock() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.isHalted = false
	if m.limitAxis != 0 {
		m.state = "Home"
		return
	}
	m.state = "Idle"
}

// home models a completed $H: it clears a halt and a latched limit.
func (m *Machine) home() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.isHalted = false
	m.limitAxis = 0
	if m.state == "Alarm" || m.state == "Home" {
		m.state = "Idle"
	}
}

// TripLimit models a hard limit hit on axis while moving: the halt text,
// state Alarm and the limit latched until a jog or $H moves off it
// (FW/modules/tools/endstops/Endstops.cpp:598, 22/.../Endstops.cpp:600-608).
func (m *Machine) TripLimit(axis byte) {
	m.do(func() {
		m.mu.Lock()
		m.limitAxis = axis
		prefix := "ALARM"
		if m.fw == Community220 {
			prefix = "ERROR"
		}
		m.mu.Unlock()
		m.halt(fmt.Sprintf("%s: Hard limit +%c\n", prefix, axis), true)
	})
}

// Jogs counts the jogs that started moving.
func (m *Machine) Jogs() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.jogs
}
