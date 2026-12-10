package machine

import (
	"strings"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

// Stock firmware's halt keeps the PWM duty of hwpwm switches while it sets
// their state to off (FW/modules/tools/switch/Switch.cpp:64-80), and the
// Air's external output (EXT) is the hwpwm switch.extendout, so an extractor
// on EXT keeps running after a halt. M852 is refused while halted
// (FW/modules/communication/GcodeDispatch.cpp:165-185); `switch extendout
// off` is not (FW/modules/utils/simpleshell/SimpleShell.cpp:1710-1759). With
// Config.StockHaltExtOff the link writes that line once per halt episode
// (docs/design.md "Realtime and priority"). Unverified on hardware, so off
// by default.

const (
	extOffLine = "switch extendout off"
	// extOffReplyPrefix starts the line's reply; one that comes after
	// extOffWait is dropped.
	extOffReplyPrefix = "switch extendout set to: off"
	// extOffWait ends the line's transaction: the command answers at once
	// while halted, so a lost line holds the next client line, typically
	// the operator's $X, only this long.
	extOffWait = 500 * time.Millisecond
)

// extOffState is the halt episode, from a halt confirmation to the next
// unlock, home, reset or link loss.
type extOffState struct {
	isEpisode bool
	// isOwed is set while the episode's line is not yet written.
	isOwed bool
	// lastState is the state of the previous status reply that counts, so
	// a reply turning Alarm can be told apart.
	lastState string
	// clear is the client line that clears the halt while it is in flight.
	clear *txn
}

// extOffHaltConfirmed opens a halt episode, which owes the line, unless one
// is already open.
func (l *Link) extOffHaltConfirmed(reason string) {
	if !l.cfg.StockHaltExtOff || l.extOff.isEpisode {
		return
	}
	l.extOff.isEpisode, l.extOff.isOwed = true, true
	l.log.Debug("halt episode started; extractor off owed", "by", reason, "kind", l.firmware)
}

// noteExtOffStatus treats a status turning Alarm as a halt confirmation:
// a limit or motor alarm the machine raised itself has no halt loop. A
// status while a halt-clear line is in flight does not count: it may still
// show the halt that line clears (the firmware has not run it yet, or a
// Tool or Wait state that outranked Alarm ended first), and an episode
// opened then would stay open on an unlocked machine.
func (l *Link) noteExtOffStatus() {
	if l.extOff.clear != nil {
		return
	}
	state := l.cache.State()
	if state == alarmState && l.extOff.lastState != alarmState {
		l.extOffHaltConfirmed("alarm status")
	}
	l.extOff.lastState = state
}

// endHaltEpisode ends the episode when a client line that clears the halt
// is written: the operator decides about the extractor after it, and the
// next halt owes the line again. $H clears it too
// (FW/.../SimpleShell.cpp:337-338), and `reset` reboots the machine.
func (l *Link) endHaltEpisode(t *txn) {
	if !l.cfg.StockHaltExtOff || t.isGateway || !isHaltClear(strings.Fields(t.text)) {
		return
	}
	l.extOff.clear = t
	if l.extOff.isEpisode {
		l.extOff.isEpisode, l.extOff.isOwed = false, false
		l.log.Debug("halt episode ended", "line", t.text)
	}
}

// extOffTxnEnded notes the end of a halt-clear line (noteExtOffStatus).
func (l *Link) extOffTxnEnded(t *txn) {
	if t == l.extOff.clear {
		l.extOff.clear = nil
	}
}

// extOffLinkLost ends the episode with the port: after a reopen the first
// status in Alarm opens a new one, so a machine that did not reboot still
// gets the line.
func (l *Link) extOffLinkLost() {
	l.extOff = extOffState{}
}

// isExtOffDue reports whether the owed line goes next: only on stock, never
// while the kind is unknown or the machine decompresses (it would be
// refused or lost), and never on Community Firmware, whose halt already
// writes the duty 0.
func (l *Link) isExtOffDue() bool {
	return l.extOff.isOwed && l.firmware == proto.FirmwareStock && !l.isDecompressing()
}

// startExtOff writes the line as a gateway transaction with the end
// marker; its output up to the marker reaches no client.
func (l *Link) startExtOff() {
	l.extOff.isOwed = false
	rule := proto.EndRuleFor(extOffLine)
	rule.Limit = extOffWait
	t := &txn{client: gatewayClient, text: extOffLine, rule: rule, done: make(chan struct{}), isGateway: true}
	l.log.Info("turning the extractor off after a stock halt", "origin", gatewayOrigin)
	l.start(t)
}

// extOffTimedOut leaves a late record that drops the line's reply, wherever
// it arrives, instead of broadcasting it or handing it to the next client
// line.
func (l *Link) extOffTimedOut(now time.Time) {
	l.log.Debug("extractor off not answered yet; queue moves on", "after", extOffWait)
	if l.late.records == nil {
		l.late.records = make(map[string]lateRecord)
	}
	l.late.records[extOffReplyPrefix] = lateRecord{client: gatewayClient, isGateway: true, until: now.Add(proto.LongLimit)}
}

// routeGatewayLine handles output while a marked gateway line is in
// flight: its marker ends it, broadcast text still reaches every client,
// and the rest is its own output, which no client asked for.
func (l *Link) routeGatewayLine(f frame.Frame, wire []byte, now time.Time) {
	t := l.cur
	if f.Type != frame.TypeText {
		l.routeIdle(f, wire, now)
		return
	}
	// Before the broadcast check: the marker reply starts `echo:`.
	if n, ok := proto.IsMarkerReply(f.Payload); ok && n == t.marker {
		l.endTxn(t)
		return
	}
	if proto.IsBroadcastText(f.Payload) {
		l.routeIdle(f, wire, now)
		return
	}
	l.log.Debug("dropping gateway line output", "line", t.text, "text", string(f.Payload))
}

// isHaltClear reports a line that clears the firmware's halt or reboots it.
func isHaltClear(fields []string) bool {
	if isUnlock(fields) {
		return true
	}
	if len(fields) == 0 {
		return false
	}
	switch strings.ToLower(fields[0]) {
	case "$h", "reset":
		return true
	default:
		return false
	}
}
