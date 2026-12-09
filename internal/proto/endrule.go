package proto

import (
	"bytes"
	"strconv"
	"strings"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

const (
	// ShortLimit marks a transaction whose command returns promptly; the
	// link arms it with its configured short limit, or a longer one while
	// a job is playing.
	ShortLimit = 5 * time.Second
	// LongLimit bounds blocking commands (homing, probing, tool change).
	LongLimit = 120 * time.Second

	markerLine    = "echo gw"
	markerReply   = "echo: gw"
	haltStateText = "Entering Alarm/Halt state"
	// jogEndLine is the line a continuous jog ends with
	// (22/modules/utils/simpleshell/SimpleShell.cpp:2838-2839,3016).
	jogEndLine = "^Y"
	// jogContinuousOption marks a continuous jog (`$J -c`).
	jogContinuousOption = "-c"
	catDelayOption      = "-d"
)

type endKind int

const (
	endMarker   endKind = iota // output has no recognisable end; the link appends an echo marker
	endOKLine                  // a complete line "ok" / "ok ..." / "error..."
	endFile                    // an 84 or 85 frame
	endDiag                    // the gateway's diagnose read; the link ends it on the 82 frame
	endTextLine                // a line starting with a fixed prefix
	endJog                     // a continuous jog: a complete line "^Y", "ok" or "error..."
)

// EndRule decides when a command's transaction is over.
type EndRule struct {
	Limit  time.Duration
	kind   endKind
	prefix string
}

// IsBlocking reports a command that keeps the firmware busy until it is done
// ($H, homing, probing, tool change, dwell): lines queued behind it are meant
// to run when it finishes. A continuous jog has the long limit but is not
// blocking, so another client's line is not held until the button is let go.
func (r EndRule) IsBlocking() bool { return r.Limit == LongLimit && r.kind != endJog }

// Accum collects the 90 payload text of one transaction so that lines split
// across frames can be matched.
type Accum struct {
	text       []byte
	errorSeen  bool
	haltSeen   bool
	linesTried int // bytes of text already scanned, always at a line boundary
	jogEndSeen bool
}

// JogEndSeen reports that the firmware ended a continuous jog with "^Y".
func (a *Accum) JogEndSeen() bool { return a.jogEndSeen }

// ErrorPending reports that an error line completed but the transaction has
// not ended; the link then waits for the halt text or a quiet period.
func (a *Accum) ErrorPending() bool { return a.errorSeen && !a.haltSeen }

// EndRuleFor returns the end rule for a normalised A2 command line.
func EndRuleFor(text string) EndRule {
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return EndRule{Limit: ShortLimit, kind: endMarker}
	}
	if isLongLine(fields, text) {
		return EndRule{Limit: LongLimit, kind: endOKLine}
	}
	if IsContinuousJog(text) {
		// The jog runs in its console handler for as long as the keepalive
		// comes; a marker or status end would cut it short, and a marker
		// frame queued behind it would stop the firmware reading the
		// keepalive (22/.../SimpleShell.cpp:2998-3016).
		return EndRule{Limit: LongLimit, kind: endJog}
	}
	token := strings.ToUpper(fields[0])
	switch strings.ToLower(fields[0]) {
	case "ls", "rm", "mv", "mkdir":
		return EndRule{Limit: ShortLimit, kind: endFile}
	case "diagnose":
		return EndRule{Limit: ShortLimit, kind: endDiag}
	case "version", "model", "ftype":
		return EndRule{Limit: ShortLimit, kind: endTextLine, prefix: strings.ToLower(fields[0]) + " = "}
	case "time":
		if len(fields) == 1 {
			return EndRule{Limit: ShortLimit, kind: endTextLine, prefix: "time = "}
		}
		return EndRule{Limit: ShortLimit, kind: endMarker}
	case "buffer":
		// The console hands its argument to the G-code parser. What it prints
		// back is not documented, so the marker ends it; the G-code words
		// decide the limit, so a buffered tool change is still a blocking one.
		rest := fields[1:]
		if isLongLine(rest, strings.Join(rest, " ")) {
			return EndRule{Limit: LongLimit, kind: endMarker}
		}
		return EndRule{Limit: ShortLimit, kind: endMarker}
	}
	// Several `$` lines print nothing on success ($J, $F, $O) or a line
	// without ok ($I); one that prints ok ($G) still ends after it.
	if token[0] == '$' {
		return EndRule{Limit: ShortLimit, kind: endMarker}
	}
	if isGCodeToken(token) {
		return EndRule{Limit: ShortLimit, kind: endOKLine}
	}
	return EndRule{Limit: ShortLimit, kind: endMarker}
}

// IsContinuousJog reports a `$J` line with a `-c` option in any position and
// either case (22/modules/utils/simpleshell/SimpleShell.cpp:2729-2745).
func IsContinuousJog(text string) bool {
	fields := strings.Fields(text)
	if len(fields) == 0 || !strings.EqualFold(fields[0], "$J") {
		return false
	}
	for _, f := range fields[1:] {
		if strings.EqualFold(f, jogContinuousOption) {
			return true
		}
	}
	return false
}

// IsCat reports the console `cat` command.
func IsCat(text string) bool {
	fields := strings.Fields(text)
	return len(fields) != 0 && strings.ToLower(fields[0]) == "cat"
}

// CatDelay is the wait a `cat ... -d <s>` takes before it prints, as the
// firmware parses it: a positive whole number of seconds anywhere after the
// file name, else none (22/.../SimpleShell.cpp:755-781).
func CatDelay(text string) time.Duration {
	if !IsCat(text) {
		return 0
	}
	fields := strings.Fields(text)
	delay := 0
	for i := 2; i < len(fields); i++ {
		if fields[i] != catDelayOption {
			continue
		}
		delay = 0
		if i+1 < len(fields) {
			delay = leadingInt(fields[i+1])
			i++
		}
	}
	if delay <= 0 {
		return 0
	}
	return time.Duration(delay) * time.Second
}

// leadingInt parses the leading decimal digits of s, after an optional
// sign, as strtol does; none is 0.
func leadingInt(s string) int {
	end := 0
	if end < len(s) && (s[end] == '+' || s[end] == '-') {
		end++
	}
	for end < len(s) && s[end] >= '0' && s[end] <= '9' {
		end++
	}
	n, err := strconv.Atoi(s[:end])
	if err != nil {
		return 0
	}
	return n
}

// isGCodeToken reports whether token is a G/M/T/S word such as G0 or M3;
// named console commands (goto, play, ...) are not.
func isGCodeToken(token string) bool {
	if len(token) < 2 || strings.IndexByte("GMTS", token[0]) < 0 {
		return false
	}
	return token[1] >= '0' && token[1] <= '9'
}

// isLongLine reports whether a line is a blocking command: $H, or a G-code
// line with a G4, G28, G38.x, M6, M400, M460-M469 or M490-M499 word anywhere
// in it.
func isLongLine(fields []string, text string) bool {
	if len(fields) == 0 {
		return false
	}
	token := strings.ToUpper(fields[0])
	if token == "$H" {
		return true
	}
	return isGCodeToken(token) && hasLongWord(text)
}

// hasLongWord reports whether line has a blocking word (isLongLine).
func hasLongWord(line string) bool { return anyWord(line, isLongWord) }

// anyWord scans every G-code word of line. Controllers glue words
// together ("M6T3") and may zero-pad numbers ("M06"), so a word is a letter
// followed by its digits; a ".<subcode>" is ignored, so G38.2 is G38 while
// M600 and M61 stay distinct from M6. Comments are skipped.
func anyWord(line string, match func(letter byte, n int) bool) bool {
	s := strings.ToUpper(line)
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case c == ';':
			return false
		case c == '(':
			end := strings.IndexByte(s[i:], ')')
			if end < 0 {
				return false
			}
			i += end + 1
		case c >= 'A' && c <= 'Z':
			j := i + 1
			for j < len(s) && s[j] >= '0' && s[j] <= '9' {
				j++
			}
			if n, err := strconv.Atoi(s[i+1 : j]); err == nil && match(c, n) {
				return true
			}
			i = j
		default:
			i++
		}
	}
	return false
}

// isLongWord matches the words that print ok only when done. G4 (dwell) and
// M400 (wait for the motion queue) do so on both firmwares
// (22/modules/robot/Robot.cpp:615-640,
// 22/modules/communication/GcodeDispatch.cpp:366-370); M460-M469 are CFW
// probing and calibration (stock answers ok at once, so the long limit costs
// nothing there).
func isLongWord(letter byte, n int) bool {
	switch letter {
	case 'G':
		return n == 4 || n == 28 || n == 38
	case 'M':
		return n == 6 || n == 400 || (n >= 460 && n <= 469) || (n >= 490 && n <= 499)
	default:
		return false
	}
}

// NeedsMarker reports whether the link must append an end marker to the command.
func (r EndRule) NeedsMarker() bool { return r.kind == endMarker }

// TextPrefix is the prefix of the line that ends a text-line rule
// (`version = `, `time = `, ...), or "" for any other rule.
func (r EndRule) TextPrefix() string {
	if r.kind != endTextLine {
		return ""
	}
	return r.prefix
}

// Done feeds one machine frame of the transaction and reports whether the
// transaction has ended. Marker-class rules never end here: the link matches
// the marker reply itself because it knows the counter value. Nor does the
// diagnose read, which the link ends when it stores the 82 frame.
func (r EndRule) Done(acc *Accum, f frame.Frame) bool {
	switch r.kind {
	case endFile:
		return f.Type == frame.TypeLoadFinish || f.Type == frame.TypeLoadError
	case endTextLine, endOKLine, endJog:
		return f.Type == frame.TypeText && r.appendAndScan(acc, f.Payload)
	default:
		return false
	}
}

func (r EndRule) appendAndScan(acc *Accum, payload []byte) bool {
	acc.text = append(acc.text, payload...)
	if r.kind == endTextLine {
		return HasLineWithPrefix(acc.text, r.prefix)
	}
	return acc.scanOKLine(r.kind == endJog)
}

// HasLineWithPrefix reports whether text has a line starting with prefix.
func HasLineWithPrefix(text []byte, prefix string) bool {
	for line := range bytes.Lines(text) {
		if bytes.HasPrefix(line, []byte(prefix)) {
			return true
		}
	}
	return false
}

// scanOKLine looks at the complete lines not yet scanned. It reports true on an
// ok line, on the halt text that closes an error report, or, for a continuous
// jog, on the "^Y" that ends it (also after its own error line).
func (a *Accum) scanOKLine(isJog bool) bool {
	pending := a.text[a.linesTried:]
	for len(pending) > 0 {
		nl := bytes.IndexByte(pending, '\n')
		if nl < 0 {
			break
		}
		line := strings.TrimRight(string(pending[:nl]), "\r")
		pending = pending[nl+1:]
		a.linesTried += nl + 1
		switch {
		case line == "ok" || strings.HasPrefix(line, "ok "):
			return true
		case isJog && line == jogEndLine:
			a.jogEndSeen = true
			return true
		case strings.HasPrefix(line, "error"):
			a.errorSeen = true
		}
		if strings.Contains(line, haltStateText) {
			a.haltSeen = true
		}
	}
	// The halt text can arrive without its newline yet; the error already ended
	// the command, so do not wait for the terminator.
	if a.errorSeen && bytes.Contains(a.text, []byte(haltStateText)) {
		a.haltSeen = true
	}
	return a.errorSeen && a.haltSeen
}

// MarkerLine is the echo command whose reply marks the end of a command's output.
func MarkerLine(n uint64) string { return markerLine + strconv.FormatUint(n, 10) }

// IsMarkerReply parses the firmware's "echo: gw<n>\r\n" reply.
func IsMarkerReply(payload []byte) (n uint64, ok bool) {
	s := strings.TrimRight(string(payload), "\r\n")
	digits, found := strings.CutPrefix(s, markerReply)
	if !found {
		return 0, false
	}
	n, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

// IsStaleMarker reports any "echo: gw..." reply, so the link can swallow
// markers left over from earlier transactions whatever follows the prefix.
func IsStaleMarker(payload []byte) bool {
	return bytes.HasPrefix(payload, []byte(markerReply))
}
