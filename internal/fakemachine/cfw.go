package fakemachine

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

// Firmware is the firmware a Machine models.
type Firmware int

const (
	// Stock108 is Makera's stock firmware 1.0.8.
	Stock108 Firmware = iota
	// Community220 is Carvera Community Firmware 2.2.0c (design.md
	// "Community Firmware support"; cited `22/` = its src/).
	Community220
	// Community230 is Community Firmware 2.3.0c, modelled as 2.2.0c except
	// where noted (cited `cfw23/`).
	Community230
)

// isCommunity reports whether fw is a Community Firmware release.
func (fw Firmware) isCommunity() bool { return fw != Stock108 }

const (
	cfwVersion   = "2.2.0c"
	cfw23Version = "2.3.0c"
	// defaultJogKeepAlive ends a continuous jog without 0x1A
	// (22/modules/utils/simpleshell/SimpleShell.cpp:2999-3004).
	defaultJogKeepAlive = 400 * time.Millisecond
	// cfwBlackout is the cachewait after a transfer that ends without
	// success (22/modules/utils/player/Player.cpp:1654-1656,2024-2026).
	cfwBlackout = time.Second
	// jogStopWindow is how long a 0x19 with no jog running cancels the next
	// $J (22/.../SimpleShell.cpp:2797-2806).
	jogStopWindow = 500 * time.Millisecond
	// catChunkLen is how many characters cat writes between idle passes
	// (22/.../SimpleShell.cpp:796-814).
	catChunkLen = 191
	// defaultBaud is what `baud` without an argument reports.
	defaultBaud = 115200
	maxBaud     = 4000000
)

// cfwStatusFormat adds R: and G: after WPos and a fourth T: value
// (22/libs/Kernel.cpp:386-436); P: goes before C: (:458-466,509) and PWM:
// after it (:513-518). The `|H:<reason>` printed while halted (:501-506) is
// not modelled, as on stock.
const cfwStatusFormat = "<%s|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|R:0.0000|G:0|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1,0|W:0.00%s|C:2,0,0,1|PWM:0.000>\n"

// cfw23StatusFormat is cfwStatusFormat as 2.3.0c prints it on the Air: S:
// gains a trailing 0 after the ext-out flag and PWM: is gone
// (cfw23/Kernel.cpp:469-499,582-590).
const cfw23StatusFormat = "<%s|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|R:0.0000|G:0|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0,0|T:1,0.000,-1,0|W:0.00%s|C:2,0,0,1>\n"

// P: is played,pct,secs,is_playing,parsed; after a job ends or is aborted it
// stays with is_playing 0 until the next play (22/.../Player.cpp:744-749,1068-1073,1142-1185).
const (
	cfwPlayingField      = "|P:10,5,3,1,10"
	cfwLastProgressField = "|P:10,100,3,0,10"
)

// takeoverWord matches an M485 word, which switches the serial protocol
// (22/.../SimpleShell.cpp:340-347).
var takeoverWord = regexp.MustCompile(`(?i)M485([^0-9]|$)`)

// Freeze is one A2 or B0 that the firmware decoded while a blocking step
// ran: it waited for the main loop, and A1 frames waited behind it.
type Freeze struct {
	Cause string
	A1    int
}

type stepKind int

const (
	// stepBlock waits without checking for a halt: cat's delay and its
	// chunks (22/.../SimpleShell.cpp:778-819), and 2.3.0c's download hash.
	stepBlock stepKind = iota
	// stepScript is a scripted line and stepHold a HoldConsole: dwells,
	// M400, homing and probing, whose waits end on a halt
	// (22/modules/robot/Robot.cpp:636-638, 22/modules/robot/Conveyor.cpp:89-95).
	stepScript
	stepHold
	stepFeed
	stepAbortDrain
	stepAbortDwell
	stepSuspendDrain
	stepJog
)

// step is a blocking step: the main loop is busy while only the idle loop
// runs (22/modules/robot/Conveyor.cpp:130-166, 22/libs/utils.cpp:410-421).
// fire runs when it ends on time; it may start the next step.
type step struct {
	kind stepKind
	fire func()
}

// cfwRun is the state of the firmware's main loop and receive path, owned
// by the run goroutine.
type cfwRun struct {
	step      *step
	stepTimer *time.Timer
	// held is the A2 or B0 the firmware decoded while a step ran; nothing
	// more is decoded until the main loop runs it, so backlog waits behind
	// it (22/modules/communication/SerialConsole.cpp:196-204,259-270,386-392).
	held    *input
	backlog []input
	// blackoutUntil drops every received byte (CFW cachewait,
	// 22/.../SerialConsole.cpp:124-126); silentUntil models a reflash.
	blackoutUntil time.Time
	silentUntil   time.Time
	buffered      []string
	// The firmware's jog stop flags (22/libs/MakeraControl.cpp:11-17).
	isStopRequest  bool
	stopRequestAt  time.Time
	isInternalStop bool
	// isAbortPending is 2.3.0c's aborted flag, set from an abort until its
	// text (cfw23/Player.cpp:962-966,988); abortGen tells the stop timer
	// of the current abort from older ones, and isAbortStopDue marks a
	// stop that ended while a step blocked the main loop.
	isAbortPending bool
	abortGen       int
	isAbortStopDue bool
}

// abortedText is what an abort prints once it finished.
const abortedText = "Aborted playing or paused file. \r\n"

func versionOf(opts Options, fw Firmware) string {
	if opts.Version != "" {
		return opts.Version
	}
	switch fw {
	case Community220:
		return cfwVersion
	case Community230:
		return cfw23Version
	}
	return defaultVersion
}

func (m *Machine) versionReply() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.version
}

func (m *Machine) isCFW() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fw.isCommunity()
}

// haltText is what the idle loop prints for 0x18
// (FW/modules/communication/SerialConsole.cpp:354, 22/.../SerialConsole.cpp:243-249).
func (m *Machine) haltText() string {
	if m.isCFW() {
		return "ERROR: Abort during cycle\r\n"
	}
	return "ALARM: Abort during cycle\r\n"
}

func (m *Machine) cfwStatusLocked() string {
	p := ""
	switch {
	case m.isPlaying:
		p = cfwPlayingField
	case m.hasLastProgress:
		p = cfwLastProgressField
	}
	if m.fw == Community230 {
		return fmt.Sprintf(cfw23StatusFormat, m.state, p)
	}
	return fmt.Sprintf(cfwStatusFormat, m.state, p)
}

// do runs fn on the run goroutine, which owns the main-loop state.
func (m *Machine) do(fn func()) {
	ran := make(chan struct{})
	select {
	case m.ctl <- func() { fn(); close(ran) }:
	case <-m.done:
		return
	}
	select {
	case <-ran:
	case <-m.done:
	}
}

// unheard drops input that arrives during a reflash or a CFW blackout.
func (m *Machine) unheard(in input) bool {
	if in.at.Before(m.silentUntil) {
		return true
	}
	if !in.at.Before(m.blackoutUntil) {
		return false
	}
	if in.f.Type == frame.TypeCtrlSingle {
		m.mu.Lock()
		m.droppedA1 = append(m.droppedA1, in.f.Payload...)
		m.mu.Unlock()
	}
	return true
}

// holdBehind models CFW's receive path: an A2 or B0 decoded while a step
// blocks the main loop is held, and every later frame waits behind it.
func (m *Machine) holdBehind(in input) bool {
	if !m.isCFW() {
		return false
	}
	if m.held != nil {
		m.backlog = append(m.backlog, in)
		if in.f.Type == frame.TypeCtrlSingle {
			m.mu.Lock()
			m.freezes[len(m.freezes)-1].A1++
			m.mu.Unlock()
		}
		return true
	}
	isLine := in.f.Type == frame.TypeCtrlMulti || in.f.Type == frame.TypeFileStart
	if !isLine || m.xfer != nil || !m.mainLoopBlocked() {
		return false
	}
	m.held = &in
	m.mu.Lock()
	m.freezes = append(m.freezes, Freeze{Cause: string(in.f.Payload)})
	m.mu.Unlock()
	return true
}

// mainLoopBlocked reports whether a line decoded now would wait, starting
// the step that a HoldConsole or a playing job's full queue stands for.
func (m *Machine) mainLoopBlocked() bool {
	if m.step != nil {
		return true
	}
	if d := time.Until(m.consoleHoldEnd()); d > 0 {
		m.startStep(stepHold, d, nil)
		return true
	}
	m.mu.Lock()
	isFeeding := m.isPlaying && m.state == "Run"
	m.mu.Unlock()
	if isFeeding && m.opts.FeedBlock > 0 {
		// The player waits for room in the queue for the line it is
		// feeding (22/.../Player.cpp:881-898,1051).
		m.startStep(stepFeed, m.opts.FeedBlock, nil)
		return true
	}
	return false
}

func (m *Machine) startStep(kind stepKind, d time.Duration, fire func()) {
	m.step = &step{kind: kind, fire: fire}
	m.stepTimer.Reset(d)
}

// stopStep ends the running step early, without its action.
func (m *Machine) stopStep() {
	m.step = nil
	m.stepTimer.Stop()
}

func (m *Machine) stepDue() {
	s := m.step
	if s == nil {
		return
	}
	m.step = nil
	if s.fire != nil {
		s.fire()
	}
	m.afterStep()
}

// afterStep lets the main loop run again once no step blocks it: stock
// runs the lines that waited, CFW the held line and what waited behind it,
// then the player's buffered lines.
func (m *Machine) afterStep() {
	if m.step != nil {
		return
	}
	if m.isAbortStopDue {
		m.isAbortStopDue = false
		m.abortDwell()
		if m.step != nil {
			return
		}
	}
	m.runDeferred()
	m.release()
	if m.step == nil {
		m.runBuffered()
	}
}

func (m *Machine) release() {
	for m.step == nil && m.held != nil {
		h := *m.held
		m.held = nil
		pending := m.backlog
		m.backlog = nil
		h.at = time.Now()
		m.decode(h)
		for _, in := range pending {
			in.at = time.Now()
			if !m.holdBehind(in) {
				m.decode(in)
			}
		}
	}
}

// playerOnHalt models Player::on_halt (FW/.../Player.cpp:104-120,
// 22/.../Player.cpp:144-160): a playing job is aborted with `Aborted by
// halt`, and on CFW a drain left waiting prints `Suspend cleared`. Stock's
// job is still playing during its abort drain (FW/.../Player.cpp:506-525).
func (m *Machine) playerOnHalt(isLimit bool, before string) {
	cfw := m.isCFW()
	if cfw {
		m.buffered = nil
	}
	isDraining := m.step != nil && m.step.kind == stepAbortDrain
	m.mu.Lock()
	isStockPlaying := m.isPlaying || before == "Run" || before == "Pause"
	var text string
	switch {
	case cfw && m.isPlaying, !cfw && (isDraining || m.isPlaying || (isLimit && isStockPlaying)):
		m.isPlaying = false
		m.hasLastProgress = cfw
		text = "Aborted by halt\n"
	case cfw && m.state == "Wait":
		m.state = "Alarm"
		text = "Suspend cleared\n"
	}
	m.mu.Unlock()
	if text != "" {
		m.reply(0, frame.Text(text))
	}
}

// haltSteps ends the steps a halt ends: drains and a continuous jog print
// their halt texts after the player's (FW/.../Player.cpp:519-523,
// 22/.../Player.cpp:777-781,1328-1330, 22/.../SimpleShell.cpp:2955,3016);
// dwells and holds (HoldConsole, on both firmwares) just return. A halted
// scripted line's frames are dropped: whether the firmware still answers the
// line is not verified.
func (m *Machine) haltSteps() {
	isStopped := false
	if s := m.step; s != nil {
		switch s.kind {
		case stepAbortDrain:
			m.stopStep()
			m.leaveWait()
			m.reply(0, frame.Text("Aborted by halt\n"))
		case stepAbortDwell:
			// The dwell returns on a halt and the abort goes on to its
			// text (22/.../Player.cpp:785-806, cfw23/Player.cpp:968-993).
			m.stopStep()
			m.finishAbort()
		case stepSuspendDrain:
			m.stopStep()
			m.leaveWait()
			m.reply(0, frame.Text("Suspend aborted by halt\n"))
		case stepJog:
			m.stopStep()
			m.endJog("halt")
		case stepFeed, stepScript, stepHold:
			m.stopStep()
		}
		isStopped = m.step == nil
	}
	m.mu.Lock()
	m.holdUntil = time.Time{}
	m.mu.Unlock()
	if m.isCFW() {
		isStopped = true
	}
	if isStopped {
		m.afterStep()
	}
}

// leaveWait reports the halt once a drain stops waiting.
func (m *Machine) leaveWait() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state == "Wait" {
		m.state = "Alarm"
	}
}

// cfwRealtime handles the A1 bytes only CFW knows (22/libs/MakeraControl.h).
func (m *Machine) cfwRealtime(b byte) bool {
	switch b {
	case '*':
		// Same fields as the console diagnose (22/libs/Kernel.cpp:526-666).
		m.send(frame.Frame{Type: frame.TypeDiag, Payload: m.renderDiag()})
	case 0x19:
		m.stopRequest()
	case 0x1A:
		if m.step != nil && m.step.kind == stepJog {
			m.stepTimer.Reset(m.opts.JogKeepAlive)
		}
	default:
		return false
	}
	return true
}

func (m *Machine) stopRequest() {
	if m.step != nil && m.step.kind == stepJog {
		m.stopStep()
		m.endJog("stop")
		m.afterStep()
		return
	}
	if m.isInternalStop {
		m.isInternalStop = false
		return
	}
	m.isStopRequest = true
	m.stopRequestAt = time.Now()
}

// cfwLine runs the console lines CFW handles differently; false leaves the
// line to the shared handler.
func (m *Machine) cfwLine(line, cmd, arg, state string) bool {
	switch {
	case strings.HasPrefix(line, "$J"):
		m.cfwJog(line)
	case strings.HasPrefix(line, "$F"), strings.HasPrefix(line, "$O"):
		// Overrides print nothing (22/.../SimpleShell.cpp:439-445).
	case len(cmd) >= len("baud") && strings.EqualFold(cmd[:len("baud")], "baud"):
		m.baud(arg)
	case strings.Contains(strings.ToUpper(line), "M485.1"):
		// 22/.../SimpleShell.cpp:340-347; the switch to unframed output
		// that follows is not modelled.
		m.reply(0, frame.Text("setting to smoothie communication protocol\n"), frame.Text("ok\r\n"))
	case cmd == "buffer":
		m.buffered = append(m.buffered, arg)
		m.reply(0, frame.Text("Command buffered: "+arg+"\r\n"))
	case cmd == "play":
		m.mu.Lock()
		m.state = "Run"
		m.isPlaying = true
		m.hasLastProgress = false
		m.mu.Unlock()
		m.reply(0, frame.Text("Playing "+unescapePath(arg)+"\r\n"))
		m.runBuffered()
	case line == "suspend":
		m.cfwSuspend(state)
	case cmd == "cat":
		m.cat(arg)
	default:
		return false
	}
	return true
}

// runBuffered runs `buffer`ed lines, echoed, before the job's first line
// (22/.../Player.cpp:880-898); a scripted delay blocks like M495 does.
func (m *Machine) runBuffered() {
	for len(m.buffered) != 0 && m.step == nil {
		m.mu.Lock()
		isFeeding := m.isPlaying && m.state == "Run"
		m.mu.Unlock()
		if !isFeeding {
			return
		}
		line := m.buffered[0]
		m.buffered = m.buffered[1:]
		m.reply(0, frame.Text(line+"\r\n"))
		m.handleLine(line, time.Now())
	}
}

// runScripted runs a scripted line on CFW: its delay blocks the main loop.
func (m *Machine) runScripted(r Reply) {
	if r.Delay == 0 {
		m.reply(0, r.Frames...)
		return
	}
	m.startStep(stepScript, r.Delay, func() { m.reply(0, r.Frames...) })
}

// cfw23Abort follows cfw23/Player.cpp:1083-1130: an abort of a playing job
// clears is_playing, flushes the motion queue and returns without Wait or
// text. Once the queue is idle (AbortDrain) the main loop finishes it
// (:968-993,1224-1230). A repeated abort until then prints
// `Abort already pending`.
func (m *Machine) cfw23Abort(state string) {
	switch {
	case m.isAbortPending:
		m.reply(0, frame.Text("Abort already pending\r\n"))
		return
	case !m.jobActive(state):
		m.reply(0, frame.Text("Not currently playing\r\n"))
		return
	}
	m.buffered = nil
	m.mu.Lock()
	m.isPlaying = false
	m.hasLastProgress = true
	m.mu.Unlock()
	m.isAbortPending = true
	m.abortGen++
	gen := m.abortGen
	if m.opts.AbortDrain == 0 {
		m.abortDwell()
		return
	}
	time.AfterFunc(m.opts.AbortDrain, func() {
		m.do(func() {
			if m.abortGen != gen || !m.isAbortPending {
				return
			}
			if m.step != nil {
				m.isAbortStopDue = true
				return
			}
			m.abortDwell()
		})
	})
}

// abortDwell runs the M5 of a finishing abort: with a spindle-off dwell
// (AbortDwell) it blocks the main loop before the text
// (22/.../Player.cpp:785-803, cfw23/Player.cpp:968-993; the dwell is
// G4P<spindle.delay_s>, 3 s by default). A halted machine does not dwell.
func (m *Machine) abortDwell() {
	m.mu.Lock()
	if m.state != "Alarm" {
		m.state = "Idle"
	}
	isHalted := m.isHalted
	m.mu.Unlock()
	if m.opts.AbortDwell == 0 || isHalted {
		m.finishAbort()
		return
	}
	m.startStep(stepAbortDwell, m.opts.AbortDwell, m.finishAbort)
}

// finishAbort prints the abort's text, to every stream on 2.3.0c.
func (m *Machine) finishAbort() {
	m.isAbortPending = false
	m.reply(0, frame.Text(abortedText))
}

// cfwSuspend follows 22/.../Player.cpp:1311-1335; its drain lasts AbortDrain.
func (m *Machine) cfwSuspend(state string) {
	switch {
	case state == "Wait" || state == "Pause":
		m.reply(0, frame.Text("Already suspended!\n"))
		return
	case !m.jobActive(state):
		m.reply(0, frame.Text("Can not suspend when not playing file!\n"))
		return
	}
	m.reply(0, frame.Text("Suspending , waiting for queue to empty...\n"))
	if m.opts.AbortDrain == 0 {
		m.setState("Pause")
		return
	}
	m.setState("Wait")
	m.startStep(stepSuspendDrain, m.opts.AbortDrain, func() { m.setState("Pause") })
}

func (m *Machine) cfwJog(line string) {
	j, errText := parseJog(line, true)
	if errText != "" {
		m.reply(0, frame.Text(errText))
		return
	}
	if m.isStopRequest {
		m.isStopRequest = false
		if time.Since(m.stopRequestAt) <= jogStopWindow {
			m.mu.Lock()
			m.lastJogEnd = "skipped"
			m.mu.Unlock()
			m.reply(0, frame.Text("ok\n"))
			return
		}
		m.reply(0, frame.Text("Stop request timeout\n"))
	}
	if m.isInternalStop {
		m.isInternalStop = false
		m.reply(0, frame.Text("Internal stop request reset\n"))
	}
	m.startJog(j)
	if !j.isContinuous {
		return
	}
	m.setState("Run")
	m.startStep(stepJog, m.opts.JogKeepAlive, func() { m.endJog("keepalive") })
}

// endJog ends a continuous jog with ^Y (22/.../SimpleShell.cpp:3006-3017). A
// keepalive timeout leaves the internal stop flag set until the next $J or
// 0x19 (:3002-3004, 22/libs/MakeraControl.cpp:11-13).
func (m *Machine) endJog(how string) {
	if how == "keepalive" {
		m.isInternalStop = true
	}
	m.mu.Lock()
	m.lastJogEnd = how
	if m.state == "Run" {
		m.state = "Idle"
	}
	m.mu.Unlock()
	m.reply(0, frame.Text("^Y\n"))
}

// baud follows 22/.../SimpleShell.cpp:1666-1685; the rate switch itself is
// not modelled.
func (m *Machine) baud(arg string) {
	a, _, _ := strings.Cut(strings.TrimLeft(arg, " \t"), " ")
	if a == "" {
		m.reply(0, frame.Text(fmt.Sprintf("%d\n", defaultBaud)))
		return
	}
	if n, err := strconv.ParseInt(a, 10, 64); err != nil || n <= 0 || n > maxBaud {
		m.reply(0, frame.Text("error:Invalid baud rate\n"))
		return
	}
	m.reply(0, frame.Text("ok\n"))
}

// cat follows 22/.../SimpleShell.cpp:752-830: an optional `-d <s>` wait,
// then the file in raw 191-character puts writes with an idle pass after
// each, and a framed "\n" if the last one does not end a line.
func (m *Machine) cat(arg string) {
	fields := strings.Fields(arg)
	path, limit, delay := "", -1, 0
	if len(fields) != 0 {
		path = fields[0]
	}
	for i := 1; i < len(fields); i++ {
		if fields[i] == "-d" {
			if i+1 < len(fields) {
				delay, _ = strconv.Atoi(fields[i+1])
				i++
			}
			continue
		}
		if n, err := strconv.Atoi(fields[i]); err == nil {
			limit = n
		}
	}
	open := func() {
		m.mu.Lock()
		data, ok := m.files[path]
		m.mu.Unlock()
		if !ok {
			m.reply(0, frame.Text("File not found: "+path+"\r\n"))
			return
		}
		chunks, tail := catChunks(data, limit)
		m.writeCat(chunks, tail)
	}
	if delay > 0 {
		m.startStep(stepBlock, time.Duration(delay)*time.Second, open)
		return
	}
	open()
}

// catChunks splits data the way cat reads it, stopping after limit lines.
func catChunks(data []byte, limit int) (chunks [][]byte, tail []byte) {
	newlines := 0
	for _, c := range data {
		tail = append(tail, c)
		if c == '\n' {
			newlines++
		}
		if len(tail) == catChunkLen {
			chunks = append(chunks, tail)
			tail = nil
		}
		if newlines == limit {
			break
		}
	}
	return chunks, tail
}

func (m *Machine) writeCat(chunks [][]byte, tail []byte) {
	if len(chunks) == 0 {
		if len(tail) == 0 {
			return
		}
		m.emitRaw(tail)
		if tail[len(tail)-1] != '\n' {
			m.reply(0, frame.Text("\n"))
		}
		return
	}
	m.emitRaw(chunks[0])
	// The idle loop runs once the chunk has gone out on the wire.
	d := scaleDuration(time.Duration(len(chunks[0]))*byteTime, max(m.opts.TimeScale, 1))
	m.startStep(stepBlock, d, func() { m.writeCat(chunks[1:], tail) })
}

func (m *Machine) emitRaw(b []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.emitLocked(b)
}

func (m *Machine) recordRequest(line, cmd string) {
	isBaud := len(cmd) >= len("baud") && strings.EqualFold(cmd[:len("baud")], "baud")
	if !isBaud && !takeoverWord.MatchString(line) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests = append(m.requests, line)
}

// StartJob makes the machine play a job without a `play` line. The fake
// does not read job files, so path is not opened.
func (m *Machine) StartJob(path string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = "Run"
	m.isPlaying = true
	m.hasLastProgress = false
}

// StopJob ends a job as if its last line ran; CFW keeps the last progress.
func (m *Machine) StopJob() {
	m.do(func() {
		if m.step != nil && m.step.kind == stepFeed {
			m.stopStep()
		}
		m.mu.Lock()
		m.isPlaying = false
		m.hasLastProgress = m.fw.isCommunity()
		if m.state == "Run" || m.state == "Pause" {
			m.state = "Idle"
		}
		m.mu.Unlock()
		m.afterStep()
	})
}

// Reflash models flashing fw with the USB port open: the machine answers
// nothing for silence, then comes up Idle as fw.
func (m *Machine) Reflash(fw Firmware, silence time.Duration) {
	if fw.isCommunity() && m.opts.RealisticRx {
		panic("fakemachine: RealisticRx models the stock receive path only")
	}
	m.do(func() {
		m.stopStep()
		m.held, m.backlog, m.buffered = nil, nil, nil
		m.isStopRequest, m.isInternalStop = false, false
		m.isAbortPending, m.isAbortStopDue = false, false
		m.abortGen++
		m.xfer, m.notice, m.deferred = nil, "", nil
		m.retry.Stop()
		m.noticeTimer.Stop()
		m.blackoutUntil = time.Time{}
		m.silentUntil = time.Now().Add(silence)
		m.mu.Lock()
		defer m.mu.Unlock()
		m.fw = fw
		m.version = versionOf(m.opts, fw)
		m.state = "Idle"
		m.isPlaying = false
		m.hasLastProgress = false
		m.isHalted = false
		m.limitAxis = 0
	})
}

// InjectStatus emits one 81 frame with payload, its CRC broken if asked.
func (m *Machine) InjectStatus(payload []byte, isBadCRC bool) {
	wire := frame.Encode(frame.Frame{Type: frame.TypeStatus, Payload: payload})
	if isBadCRC {
		wire[len(wire)-4] ^= 0xFF
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.emitLocked(wire)
}

// Freezes returns every A2 or B0 that was held behind a blocking step.
func (m *Machine) Freezes() []Freeze {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]Freeze(nil), m.freezes...)
}

// FrozenA1 is how many A1 frames waited behind held lines.
func (m *Machine) FrozenA1() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, f := range m.freezes {
		n += f.A1
	}
	return n
}

// LastJogEnd says how the last continuous jog ended: "stop" (0x19),
// "keepalive" (no 0x1A in time), "halt", or "skipped" (a 0x19 came first).
func (m *Machine) LastJogEnd() (how string, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lastJogEnd, m.lastJogEnd != ""
}

// Requests returns the received `baud…` and M485 lines.
func (m *Machine) Requests() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.requests...)
}

// DroppedA1 returns the A1 bytes dropped in CFW blackouts.
func (m *Machine) DroppedA1() []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]byte(nil), m.droppedA1...)
}
