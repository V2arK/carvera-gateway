// Package files relays file transfers between one controller client and the
// machine while they happen. Clients use 8192-byte packets on TCP while the
// firmware takes 128-byte packets on serial, so the relay converts as it
// goes and never holds more than one client packet: clients give up after
// 40 s without a frame on upload and retry after 5 s on download.
package files

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/machine"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

const (
	// clientTimeout is how long the stock clients themselves wait per frame.
	clientTimeout = 40 * time.Second
	// machineTimeout stays above the firmware's own 29 s give-up, so a stuck
	// firmware is cancelled only after it would have cancelled itself.
	machineTimeout = 30 * time.Second
	// sdOpenGap lets the firmware create the files after an upload B0; it
	// does not read the port meanwhile.
	sdOpenGap = 200 * time.Millisecond
	// machinePacket is the serial-side packet size (protocol.md §3).
	machinePacket = 128
	// clientPacket is the download packet size the TCP clients expect.
	clientPacket = 8192
	// trailingQuiet bounds the wait for text the firmware prints right after
	// ending a transfer (`Info: upload success`, the busy error), which
	// arrives while the session still holds the link.
	trailingQuiet = 200 * time.Millisecond
	seqLen        = 4
	viewLen       = 6
	emptyText     = "error: empty file\r\n"
	opDownload    = "download"
	opUpload      = "upload"
)

// fwOK and fwCancel are the firmware's payloads (protocol.md §3); the relay
// uses them where it speaks to the client in the machine's place.
var (
	fwOK     = []byte("ok\r\n")
	fwCancel = []byte("ok\r\n\x00")
)

var (
	errClientCancelled  = errors.New("files: client cancelled the transfer")
	errClientFailed     = errors.New("files: client failed")
	errMachineCancelled = errors.New("files: machine cancelled the transfer")
	errMachineTimeout   = errors.New("files: machine stopped answering")
	errProtocol         = errors.New("files: protocol violation")
	errEmptyFile        = errors.New("files: empty upload rejected")
)

// ClientIO is the transfer client's side: Send writes one frame to it, Recv
// returns its next B-frame or an error on timeout or disconnect.
type ClientIO interface {
	Send(f frame.Frame) error
	Recv(timeout time.Duration) (frame.Frame, error)
}

// Relay runs file transfers over the machine link, one at a time.
type Relay struct {
	link    *machine.Link
	config  *ConfigCopy
	uploads *UploadCopies
	// firstMD5Wait replaces machineTimeout for a download's first machine
	// frame (machine.Config.FirstMD5Wait).
	firstMD5Wait time.Duration
	log          *slog.Logger
}

// NewRelay builds a Relay on link; config downloads keep config up to date,
// and uploads leave their copies in uploads.
func NewRelay(link *machine.Link, config *ConfigCopy, uploads *UploadCopies, firstMD5Wait time.Duration, log *slog.Logger) *Relay {
	return &Relay{link: link, config: config, uploads: uploads, firstMD5Wait: firstMD5Wait, log: log}
}

// transfer is one running relay between a client and a machine session.
type transfer struct {
	c   ClientIO
	s   *machine.Session
	log *slog.Logger
	// toMachine and toClient are the last transfer frames sent each way,
	// re-sent when that side answers B6.
	toMachine frame.Frame
	toClient  frame.Frame
	// isMachineStarted is set once the machine got the B0; from then on the
	// firmware prints the transfer's result text, even after the session.
	isMachineStarted bool
	// isDetached is set when the client has left the transfer but the
	// gateway goes on with the machine: nothing more is sent to the client.
	isDetached bool
	// held is machine text read ahead of the client's B5, relayed after it.
	held *frame.Frame
}

// begin checks b0 and opens a session. A nil transfer with a nil error
// means the client was already answered. The link is lent only while no job
// may be active (docs/design.md "Downloads while a job runs"): a refused
// download returns ErrRefused, having sent the client nothing, and a
// refused upload is answered busy, its B0 never written. The firmware
// refuses an upload unless its motion queue is idle, which it also is at
// moments inside a job, and Community Firmware then drops all input for 1 s
// (22/modules/utils/player/Player.cpp:1644-1658).
func (r *Relay) begin(ctx context.Context, clientID uint64, c ClientIO, b0 frame.Frame, wantOp string) (*transfer, error) {
	log := r.log.With("client", clientID)
	op, path, ok := proto.ParseB0(b0.Payload)
	if !ok || op != wantOp {
		log.Warn("refusing malformed transfer start", "payload", b0.Payload)
		sendCancel(c, log)
		return nil, fmt.Errorf("%w: B0 %q", errProtocol, b0.Payload)
	}
	log = log.With("op", op, "path", path)
	s, err := r.link.OpenIdle(ctx, clientID)
	switch {
	case errors.Is(err, machine.ErrJobActive) && op == opDownload:
		log.Info("download refused: a job may be running")
		return nil, fmt.Errorf("%w: %w", ErrRefused, err)
	case errors.Is(err, machine.ErrJobActive):
		log.Info("upload refused: a job may be running")
		RefuseBusy(c, log, err)
		return nil, nil
	case errors.Is(err, machine.ErrBusy) && op == opDownload:
		log.Info("transfer refused: link busy", "err", err)
		return nil, fmt.Errorf("%w: %w", ErrRefused, err)
	case errors.Is(err, machine.ErrBusy):
		log.Info("transfer refused: machine busy", "err", err)
		RefuseBusy(c, log, err)
		return nil, nil
	case err != nil:
		return nil, err
	}
	log.Info("transfer started")
	return &transfer{c: c, s: s, log: log}, nil
}

// RefuseBusy answers a transfer start with B5 and the busy text, as the
// firmware does when it cannot start one. cause is why the start was
// refused (busyText).
func RefuseBusy(c ClientIO, log *slog.Logger, cause error) {
	if !sendCancel(c, log) {
		return
	}
	if err := c.Send(frame.Text(busyText(cause))); err != nil {
		log.Warn("cannot tell client the machine is busy", "err", err)
	}
}

// busyText is the gateway's busy refusal with its reason when the gateway
// refused the transfer, and the firmware's own text when the machine did.
func busyText(cause error) string {
	var b *machine.BusyError
	switch {
	case errors.As(cause, &b):
		return machine.BusyRefusal(b.Reason)
	case errors.Is(cause, machine.ErrJobActive):
		return machine.BusyRefusal(machine.JobRunningReason)
	case errors.Is(cause, machine.ErrBusy):
		return machine.BusyRefusal(machine.QueueWaitReason)
	}
	return machine.MachineBusyText
}

func sendCancel(c ClientIO, log *slog.Logger) bool {
	if err := c.Send(frame.Frame{Type: frame.TypeFileCancel, Payload: fwCancel}); err != nil {
		log.Warn("cannot send B5 to client", "err", err)
		return false
	}
	return true
}

// cancelClient sends the client B5 unless it has already left the transfer.
func (t *transfer) cancelClient() {
	if !t.isDetached {
		sendCancel(t.c, t.log)
	}
}

// finish releases the session the way err requires: B5 goes to whichever
// side did not cause the end, and never to a machine the link took back.
func (t *transfer) finish(err error) error {
	switch {
	case err == nil:
		t.forwardTrailingText()
		t.s.Close(false)
		t.log.Info("transfer finished")
		return nil
	case errors.Is(err, errEmptyFile):
		t.s.Close(false)
		t.log.Info("transfer rejected", "reason", err)
		return nil
	case errors.Is(err, errClientCancelled):
		t.s.Close(true)
		t.log.Info("transfer cancelled by client")
		return nil
	case errors.Is(err, errClientFailed):
		t.s.Close(true)
	case errors.Is(err, errMachineCancelled):
		t.cancelClient()
		t.forwardTrailingText()
		t.s.Close(false)
	case errors.Is(err, machine.ErrCancelled):
		t.cancelClient()
		t.s.Close(false)
	default:
		t.cancelClient()
		t.s.Close(true)
	}
	t.log.Warn("transfer ended", "err", err)
	return err
}

// forwardTrailingText relays the text the firmware prints as it leaves a
// transfer; later text reaches the client through the link's follow-up route.
func (t *transfer) forwardTrailingText() {
	if t.held != nil {
		f := *t.held
		t.held = nil
		if err := t.forward(f); err != nil {
			t.log.Warn("cannot relay machine text to client", "err", err)
			return
		}
	}
	for {
		f, err := t.s.Recv(trailingQuiet)
		if err != nil {
			return
		}
		if f.Type != frame.TypeText {
			t.log.Debug("ignoring machine frame after transfer end", "type", f.Type)
			continue
		}
		if err := t.forward(f); err != nil {
			t.log.Warn("cannot relay machine text to client", "err", err)
			return
		}
	}
}

func (t *transfer) sendMachine(f frame.Frame) error {
	t.toMachine = f
	if err := t.s.Send(f); err != nil {
		return err
	}
	if f.Type == frame.TypeFileStart {
		t.isMachineStarted = true
	}
	return nil
}

func (t *transfer) sendClient(f frame.Frame) error {
	t.toClient = f
	return t.forward(f)
}

// forward sends f to the client without making it the frame a client B6
// asks for. A detached client gets nothing.
func (t *transfer) forward(f frame.Frame) error {
	if t.isDetached {
		t.log.Debug("dropping frame for a client that left the transfer", "type", f.Type)
		return nil
	}
	if err := t.c.Send(f); err != nil {
		return fmt.Errorf("%w: %w", errClientFailed, err)
	}
	return nil
}

// recvMachine returns the next machine transfer frame, waiting up to wait
// for it. Text belongs to this transfer and goes to the client, B6 is
// answered here, B5 ends the transfer.
func (t *transfer) recvMachine(wait time.Duration) (frame.Frame, error) {
	for {
		f, err := t.s.Recv(wait)
		switch {
		case errors.Is(err, machine.ErrTimeout):
			return f, errMachineTimeout
		case err != nil:
			return f, err
		}
		switch f.Type {
		case frame.TypeText:
			if err := t.forward(f); err != nil {
				return f, err
			}
		case frame.TypeFileRetry:
			if err := t.s.Send(t.toMachine); err != nil {
				return f, err
			}
		case frame.TypeFileCancel:
			return f, errMachineCancelled
		default:
			return f, nil
		}
	}
}

func (t *transfer) recvMachineType(want byte) (frame.Frame, error) {
	return t.recvMachineTypeWithin(want, machineTimeout)
}

// recvMachineTypeWithin is recvMachineType with its own wait per frame.
func (t *transfer) recvMachineTypeWithin(want byte, wait time.Duration) (frame.Frame, error) {
	for {
		f, err := t.recvMachine(wait)
		if err != nil || f.Type == want {
			return f, err
		}
		t.log.Debug("ignoring unexpected machine frame", "type", f.Type, "want", want)
	}
}

// recvClient returns the client's next frame, answering its B6 here.
func (t *transfer) recvClient() (frame.Frame, error) {
	for {
		f, err := t.c.Recv(clientTimeout)
		if err != nil {
			return f, fmt.Errorf("%w: %w", errClientFailed, err)
		}
		switch f.Type {
		case frame.TypeFileCancel:
			return f, errClientCancelled
		case frame.TypeFileRetry:
			if t.toClient.Type == 0 {
				continue
			}
			if err := t.forward(t.toClient); err != nil {
				return f, err
			}
		default:
			return f, nil
		}
	}
}

func (t *transfer) recvClientType(want byte) (frame.Frame, error) {
	for {
		f, err := t.recvClient()
		if err != nil || f.Type == want {
			return f, err
		}
		t.log.Debug("ignoring unexpected client frame", "type", f.Type, "want", want)
	}
}

func seqFrame(typ byte, seq uint32, data []byte) frame.Frame {
	payload := make([]byte, seqLen, seqLen+len(data))
	binary.BigEndian.PutUint32(payload, seq)
	return frame.Frame{Type: typ, Payload: append(payload, data...)}
}

func viewFrame(total uint32, packet uint16) frame.Frame {
	payload := binary.BigEndian.AppendUint32(make([]byte, 0, viewLen), total)
	return frame.Frame{Type: frame.TypeFileView, Payload: binary.BigEndian.AppendUint16(payload, packet)}
}

func parseView(f frame.Frame) (total uint32, packet uint16, err error) {
	if len(f.Payload) < viewLen {
		return 0, 0, fmt.Errorf("%w: B2 view of %d bytes", errProtocol, len(f.Payload))
	}
	return binary.BigEndian.Uint32(f.Payload), binary.BigEndian.Uint16(f.Payload[seqLen:]), nil
}

// upload is the state of one upload: the size is learnt from the client's
// last packet before the machine is involved, so an empty or malformed
// upload never truncates the destination file on the SD card.
type upload struct {
	*transfer
	md5      frame.Frame
	packet   int
	size     int
	view     frame.Frame
	heldSeq  uint32
	heldData []byte
	// path is the normalised remote path; copy receives every client
	// packet, nil when the upload is not kept.
	path   string
	copies *UploadCopies
	copy   *copyWriter
}

// Upload relays a client upload that began with b0 (design.md "Files",
// upload steps 1-7). It returns a nil error when the transfer completed or
// was refused or cancelled by the client in protocol, and reports whether
// the machine got the B0.
func (r *Relay) Upload(ctx context.Context, clientID uint64, c ClientIO, b0 frame.Frame) (bool, error) {
	_, path, _ := proto.ParseB0(b0.Payload)
	p := NormalizePath(path, true)
	t, err := r.begin(ctx, clientID, c, b0, opUpload)
	if t == nil {
		return false, err
	}
	// The firmware truncates the file when the B0 reaches it; a refused
	// upload never reaches it, so the copy of a playing file stays.
	r.uploads.Forget(p)
	u := &upload{transfer: t, path: p, copies: r.uploads}
	runErr := u.run(b0)
	if runErr != nil {
		r.uploads.discard(u.copy)
	}
	err = t.finish(runErr)
	return t.isMachineStarted, err
}

func (u *upload) run(b0 frame.Frame) error {
	if err := u.learnSize(); err != nil {
		return err
	}
	if err := u.sendMachine(b0); err != nil {
		return err
	}
	select {
	case <-time.After(sdOpenGap):
	case <-u.s.Done():
		return machine.ErrCancelled
	}
	if err := u.sendMachine(u.md5); err != nil {
		return err
	}
	machineTotal := uint32((u.size + machinePacket - 1) / machinePacket)
	u.view = viewFrame(machineTotal, machinePacket)
	for {
		f, err := u.recvMachine(machineTimeout)
		if err != nil {
			return err
		}
		switch f.Type {
		case frame.TypeFileView:
			// Also a repeated request after the view was lost.
			err = u.sendMachine(u.view)
		case frame.TypeFileMD5:
			err = u.sendMachine(u.md5)
		case frame.TypeFileData:
			err = u.serve(f, machineTotal)
		case frame.TypeFileEnd:
			return u.sendClient(f)
		default:
			u.log.Debug("ignoring unexpected machine frame", "type", f.Type)
		}
		if err != nil {
			return err
		}
	}
}

// learnSize takes the client's B1 and view and fetches its last packet,
// because the machine view needs the exact byte count.
func (u *upload) learnSize() error {
	md5, err := u.recvClientType(frame.TypeFileMD5)
	if err != nil {
		return err
	}
	u.md5 = md5
	if err := u.sendClient(frame.Frame{Type: frame.TypeFileView, Payload: fwOK}); err != nil {
		return err
	}
	f, err := u.recvClientType(frame.TypeFileView)
	if err != nil {
		return err
	}
	total, packet, err := parseView(f)
	if err != nil {
		return err
	}
	if total == 0 {
		if err := u.sendClient(frame.Frame{Type: frame.TypeFileCancel, Payload: fwCancel}); err != nil {
			return err
		}
		if err := u.forward(frame.Text(emptyText)); err != nil {
			return err
		}
		return errEmptyFile
	}
	if packet == 0 {
		return fmt.Errorf("%w: client packet size 0", errProtocol)
	}
	u.packet = int(packet)
	if err := u.fetch(total); err != nil {
		return err
	}
	if len(u.heldData) == 0 {
		return fmt.Errorf("%w: empty last packet", errProtocol)
	}
	u.size = int(total-1)*u.packet + len(u.heldData)
	u.copy = u.copies.newWriter(u.path, strings.TrimSpace(string(u.md5.Payload)), u.size, u.packet, total)
	u.copy.write(u.heldSeq, u.heldData)
	return nil
}

// fetch asks the client for packet seq; clients seek to any requested seq.
func (u *upload) fetch(seq uint32) error {
	if err := u.sendClient(seqFrame(frame.TypeFileData, seq, nil)); err != nil {
		return err
	}
	for {
		f, err := u.recvClientType(frame.TypeFileData)
		if err != nil {
			return err
		}
		if len(f.Payload) < seqLen || binary.BigEndian.Uint32(f.Payload) != seq {
			u.log.Debug("ignoring client packet for another seq", "want", seq)
			continue
		}
		data := f.Payload[seqLen:]
		if len(data) > u.packet {
			return fmt.Errorf("%w: client packet %d has %d bytes, announced %d", errProtocol, seq, len(data), u.packet)
		}
		u.heldSeq, u.heldData = seq, data
		u.copy.write(seq, data)
		return nil
	}
}

// serve answers machine request f with bytes [(k-1)*128, min(k*128, size)),
// fetching each client packet they span when it is not the one held.
func (u *upload) serve(f frame.Frame, machineTotal uint32) error {
	if len(f.Payload) < seqLen {
		u.log.Debug("ignoring short machine B3")
		return nil
	}
	k := binary.BigEndian.Uint32(f.Payload)
	if k < 1 || k > machineTotal {
		u.log.Warn("ignoring machine request outside the file", "seq", k, "total", machineTotal)
		return nil
	}
	start := int(k-1) * machinePacket
	end := min(start+machinePacket, u.size)
	chunk := make([]byte, 0, end-start)
	for off := start; off < end; {
		seq := uint32(off/u.packet + 1)
		if seq != u.heldSeq {
			if err := u.fetch(seq); err != nil {
				return err
			}
		}
		base := int(seq-1) * u.packet
		if off-base >= len(u.heldData) {
			return fmt.Errorf("%w: client packet %d is short", errProtocol, seq)
		}
		n := min(len(u.heldData), end-base)
		chunk = append(chunk, u.heldData[off-base:n]...)
		off = base + n
	}
	if k == machineTotal {
		// The firmware prints its success text right after this packet, so
		// the copy must be waiting for it before the packet goes out.
		u.copies.arm(u.copy)
	}
	return u.sendMachine(seqFrame(frame.TypeFileData, k, chunk))
}
