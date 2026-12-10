package machine

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/V2arK/carvera-gateway/internal/proto"
)

// The firmware's only download check is an idle motion queue, which holds
// at moments inside a job, and an accepted download leaves it deaf to
// G-code and halt for the whole transfer. So the link lends itself to a
// download only while no job may be active (docs/design.md "Downloads while
// a job runs"), and it remembers the playing file to announce it.

// ErrJobActive means a download was refused because a job may be running.
var ErrJobActive = errors.New("machine: a job may be running")

const idleState = "Idle"

// jobState is owned by the Run goroutine.
type jobState struct {
	// isMarked holds from a play line's write, or a Playing text, until a
	// status reply to a `?` written after markSeq shows Idle with no job
	// playing. The first status after play can be 200 ms away and still read
	// Idle.
	isMarked bool
	markSeq  uint64
	// announce is the last Playing text as received, kept until a status
	// reply to a `?` written after announceSeq shows no job playing.
	announce    []byte
	announceSeq uint64
}

// TextObserver sees every 90 text payload from the machine, on the Run
// goroutine; it must not block.
type TextObserver func(payload []byte)

// SetTextObserver sets who sees machine text; call it before Run.
func (l *Link) SetTextObserver(o TextObserver) { l.onText = o }

// OpenIdle lends the link to clientID for a download or an upload. It
// returns ErrBusy at once if the machine decompresses, another session
// exists, a halt is being confirmed, a priority line is pending, or a
// blocking (120 s) command is in flight; ErrJobActive while a job may be
// active, at once, with the first fresh status when the last one went stale
// showing Idle, or when the link would be granted; and ErrBusy after 5 s if
// the gate keeps holding the grant.
func (l *Link) OpenIdle(ctx context.Context, clientID uint64) (*Session, error) {
	return l.openReq(ctx, &openReq{client: clientID, reply: make(chan openResult, 1), isIdleOnly: true})
}

// jobMayBeActive reports whether a job may be running: the last status is
// stale, shows a state other than Idle or a job playing, or a job start was
// seen that no later status has shown over.
func (l *Link) jobMayBeActive(now time.Time) bool {
	payload, ok := l.cache.Get(now, l.cfg.StatusMaxAge)
	return !ok || l.job.isMarked || proto.StatusPlaying(payload) || l.cache.State() != idleState
}

// isJobPlaying reports whether the last status, if fresh, shows a job
// playing (docs/design.md "Community Firmware support", row 3).
func (l *Link) isJobPlaying(now time.Time) bool {
	payload, ok := l.cache.Get(now, l.cfg.StatusMaxAge)
	return ok && proto.StatusPlaying(payload)
}

// markJob counts every `?` written from now on as one that can show the
// job over.
func (l *Link) markJob(reason string) {
	if !l.job.isMarked {
		l.log.Info("job may be active", "by", reason)
	}
	l.job.isMarked = true
	l.job.markSeq = l.wseq
}

// noteJobLine marks a job when a line that starts one has been written.
func (l *Link) noteJobLine(t *txn) {
	if !t.isGateway && proto.IsPlayLine(t.text) {
		l.markJob("play line")
	}
}

// noteJobText marks a job on the firmware's Playing text and, with
// SyncClients, sends that text to every joined client that is not already
// getting it.
func (l *Link) noteJobText(payload, wire []byte, now time.Time) {
	if !proto.IsPlayingText(payload) {
		return
	}
	l.markJob("playing text")
	l.job.announce = bytes.Clone(wire)
	l.job.announceSeq = l.wseq
	if !l.cfg.SyncClients {
		return
	}
	recipient, isBroadcast := l.textRecipient(payload, now)
	if isBroadcast {
		return
	}
	for id := range l.diag.clients {
		if id != recipient {
			l.sink.Deliver(id, wire)
		}
	}
}

// textRecipient names the client that routing gives a non-broadcast 90
// frame, or reports that every client gets it.
func (l *Link) textRecipient(payload []byte, now time.Time) (uint64, bool) {
	switch {
	case proto.IsBroadcastText(payload):
		return 0, true
	case l.session != nil:
		return l.session.owner, false
	}
	if _, r, ok := l.lateRecordFor(payload, now); ok {
		return r.client, false
	}
	switch {
	case l.cur != nil && !l.cur.isGateway:
		return l.cur.client, false
	case l.follow.active(now):
		return l.follow.client, false
	}
	return 0, true
}

// noteJobStatus ends the job mark and the announcement once a status reply
// to a `?` written after them shows the job over. A reply with no `?`
// unanswered (a late one) may predate them, so it proves nothing.
func (l *Link) noteJobStatus(payload []byte, now time.Time) {
	l.expireStatus(now)
	p := l.unanswered
	if p == nil {
		return
	}
	isPlaying := proto.StatusPlaying(payload)
	if l.job.isMarked && p.seq > l.job.markSeq && !isPlaying && l.cache.State() == idleState {
		l.job.isMarked = false
		l.log.Info("job over: status shows Idle with no job playing")
	}
	if l.job.announce != nil && p.seq > l.job.announceSeq && !isPlaying {
		l.job.announce = nil
	}
}

// replayJob sends a client joining mid-job the Playing text it missed.
func (l *Link) replayJob(clientID uint64) {
	if l.cfg.SyncClients && l.job.announce != nil {
		l.sink.Deliver(clientID, l.job.announce)
	}
}

// refuseIdleOnly answers an OpenIdle request while a job may be active.
// With canAwaitStatus, a request whose only obstacle is a stale status is
// left to wait for the next one (isAwaitingStatus).
func (l *Link) refuseIdleOnly(req *openReq, canAwaitStatus bool) bool {
	now := time.Now()
	if !req.isIdleOnly || !l.jobMayBeActive(now) || canAwaitStatus && l.isStatusStaleOnly(now) {
		return false
	}
	req.finish(nil, ErrJobActive)
	return true
}

// isStatusStaleOnly reports whether the only sign of a job is a status gone
// stale while polls paused, since it showed Idle with no job playing: polls
// pause while a transfer holds the link and while the machine decompresses,
// so the next transfer of a batch, sent right after an upload's success
// text, meets a stale status. A status still stale StatusMaxAge after polls
// resumed, or after a lost reply, means the machine does not answer.
func (l *Link) isStatusStaleOnly(now time.Time) bool {
	if _, ok := l.cache.Get(now, l.cfg.StatusMaxAge); ok || l.job.isMarked || l.isStatusLost ||
		now.Sub(l.pollsResumed) >= l.cfg.StatusMaxAge {
		return false
	}
	payload, ok := l.cache.Last()
	return ok && !proto.StatusPlaying(payload) && l.cache.State() == idleState
}

// isAwaitingStatus reports whether the waiting OpenIdle request needs a
// fresh status before it may be granted.
func (l *Link) isAwaitingStatus(now time.Time) bool {
	if l.pendingOpen == nil || !l.pendingOpen.isIdleOnly {
		return false
	}
	_, ok := l.cache.Get(now, l.cfg.StatusMaxAge)
	return !ok
}

// refuseOpenOnStatus refuses a waiting OpenIdle request as soon as a fresh
// status shows a job may be active, instead of at the grant.
func (l *Link) refuseOpenOnStatus(now time.Time) {
	req := l.pendingOpen
	if req == nil || !req.isIdleOnly || !l.jobMayBeActive(now) || l.isStatusStaleOnly(now) {
		return
	}
	l.pendingOpen = nil
	req.finish(nil, ErrJobActive)
}
