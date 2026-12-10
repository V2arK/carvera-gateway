package machine

import (
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

// Decompress state (docs/design.md "Files", upload step 5). After the B4 of
// an upload whose path contains ".lz" the firmware decompresses the file
// inside the upload handler: stock runs no console line until it ends and
// serves `?` and 0x18 only at its progress texts (stock 1.0.9
// Player.cpp:1050-1124,1443-1459), and Community Firmware decodes nothing at
// all, the receive interrupt being detached (cfw23/Player.cpp:2059-2062,
// 2470-2485). A line written then runs late or is lost, so lines, priority
// lines and grants are refused, and the gateway writes no `?` and no
// diagnose read. There is no cancel, and a halt does not end it.

// decompressReason is the busy refusal's reason while the state is on.
const decompressReason = "upload decompressing"

// decompressState is owned by the Run goroutine.
type decompressState struct {
	isOn bool
	// owner is the client whose upload started the state; isOwned is
	// cleared when the state started from text or the owner left, and its
	// texts are then broadcast.
	owner   uint64
	isOwned bool
	// quietGen tells the DecompressQuiet timer armed last from older ones.
	quietGen uint64
}

// isDecompressing reports whether the decompress state is on.
func (l *Link) isDecompressing() bool { return l.decompress.isOn }

// startDecompress turns the state on, refusing every line already queued,
// a held priority line and a waiting grant: written now, each would land in
// the decompression.
func (l *Link) startDecompress(owner uint64, isOwned bool, by string) {
	l.decompress = decompressState{isOn: true, owner: owner, isOwned: isOwned, quietGen: l.decompress.quietGen}
	l.decompressing.Store(true)
	l.log.Info("machine decompressing an upload; refusing lines", "by", by)
	l.armDecompressQuiet()
	for _, t := range l.queue {
		l.refuseBusy(t, decompressReason, "decompression started")
	}
	clear(l.queue)
	l.queue = l.queue[:0]
	if h := l.heldPriority; h != nil {
		l.heldPriority = nil
		l.refusePriority(h, BusyRefusal(decompressReason), "decompression started")
	}
	if p := l.pendingOpen; p != nil {
		l.pendingOpen = nil
		p.finish(nil, &BusyError{Reason: decompressReason})
	}
	if h := l.halt; h != nil {
		h.pausedAt = time.Now()
	}
}

// endDecompress turns the state off; the halt loop's give-up time counts
// again from now.
func (l *Link) endDecompress(by string) {
	if !l.decompress.isOn {
		return
	}
	l.decompress.isOn = false
	l.decompressing.Store(false)
	l.pollsResumed = time.Now()
	l.log.Info("machine decompression over", "by", by)
	if h := l.halt; h != nil && !h.pausedAt.IsZero() {
		h.paused += time.Since(h.pausedAt)
		h.pausedAt = time.Time{}
	}
}

// armDecompressQuiet ends the state DecompressQuiet from now unless a
// decompress text re-arms it first.
func (l *Link) armDecompressQuiet() {
	l.decompress.quietGen++
	gen := l.decompress.quietGen
	time.AfterFunc(l.cfg.DecompressQuiet, func() {
		l.post(l.reqs, func() {
			if l.decompress.quietGen == gen {
				l.endDecompress("no decompress text within DecompressQuiet")
			}
		})
	})
}

// noteSessionB0 marks an upload session whose B0 makes the firmware
// decompress after its B4.
func (l *Link) noteSessionB0(s *Session, f frame.Frame) {
	if f.Type == frame.TypeFileStart && proto.StartsDecompression(f.Payload) {
		s.isDecompressed = true
	}
}

// noteDecompressText starts the state on a progress or error text while it
// is off (a gateway restart, a port reopen or a lost B4 hid the start),
// and restarts its quiet bound on each. It reports whether payload is a
// decompress text that routeDecompress then routes: any of them while the
// state is on, a terminal one included, which the caller ends the state on
// after routing it.
func (l *Link) noteDecompressText(payload []byte) bool {
	if !proto.IsDecompressText(payload) {
		return false
	}
	if proto.IsDecompressEnd(payload) {
		return l.decompress.isOn
	}
	if !l.decompress.isOn {
		l.startDecompress(0, false, "decompress text")
		return true
	}
	l.armDecompressQuiet()
	return true
}

// routeDecompress sends a decompress text to the client whose upload is
// decompressing, or to every client when the state started from text or
// that client has left, so every app sees why its lines are refused.
func (l *Link) routeDecompress(wire []byte) {
	if l.decompress.isOwned {
		l.sink.Deliver(l.decompress.owner, wire)
		return
	}
	l.sink.Broadcast(wire)
}

// forgetDecompressOwner makes the texts of a departed owner's decompression
// broadcast.
func (l *Link) forgetDecompressOwner(clientID uint64) {
	if l.decompress.isOwned && l.decompress.owner == clientID {
		l.decompress.isOwned = false
	}
}
