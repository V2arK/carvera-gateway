package fakemachine

import (
	"strconv"
	"strings"
	"time"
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
// hardware"). RealisticRx only.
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
	for line := range strings.SplitSeq(string(payload), "\n") {
		if line == "diagnose" {
			m.diagnoses++
		}
	}
}
