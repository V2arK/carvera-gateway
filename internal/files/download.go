package files

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/machine"
	"github.com/V2arK/carvera-gateway/internal/proto"
)

// ErrRefused means a download was refused, by the gateway (busy, or a job
// may be running) or by the firmware as busy, and the client has been sent
// nothing: the caller answers it from a stored copy or with the busy
// refusal. A gateway refusal wraps its cause (RefuseBusy).
var ErrRefused = errors.New("files: download refused while busy")

// errPullWanted ends the client's part of a config download that the
// gateway goes on with alone (design.md "Config file").
var errPullWanted = errors.New("files: client left a config download the gateway has no copy of")

// download is the state of one download; config is set only for ConfigPath.
type download struct {
	*transfer
	config  *ConfigCopy
	uploads *UploadCopies
	// path is the normalised remote path.
	path string
	// gen is the forget generation from before the machine B0.
	gen uint64
	md5 string
	// pieces holds a config download's client packets, to remember them.
	pieces [][]byte
	// firstMD5Wait bounds the wait for the machine's B1 (Relay.firstMD5Wait).
	firstMD5Wait time.Duration
}

// Download relays a machine file to the client that sent b0 (design.md
// "Files", download steps 1-7). Each client packet is assembled from the
// machine packets it covers when the client asks for it. It returns a nil
// error when the transfer completed or the client cancelled it in protocol
// (its cached copy matched the MD5), and reports whether the firmware's
// later text about the transfer is owed to the client. A download refused
// returns ErrRefused instead, with nothing sent to the client.
func (r *Relay) Download(ctx context.Context, clientID uint64, c ClientIO, b0 frame.Frame) (bool, error) {
	_, path, _ := proto.ParseB0(b0.Payload)
	isConfig := IsConfigPath(path, false)
	t, err := r.begin(ctx, clientID, c, b0, opDownload)
	if t == nil {
		return false, err
	}
	d := &download{transfer: t, uploads: r.uploads, path: NormalizePath(path, false), firstMD5Wait: r.firstMD5Wait}
	if isConfig {
		d.config = r.config
		d.gen = r.config.Generation()
	}
	err = d.run(b0)
	switch {
	case errors.Is(err, ErrRefused):
		t.s.Close(false)
		t.log.Info("transfer refused by the machine: busy")
		return false, ErrRefused
	case errors.Is(err, errPullWanted):
		// The pull consumes the firmware's text about the transfer itself.
		d.pull()
		return false, nil
	}
	err = t.finish(err)
	return t.isMachineStarted, err
}

func (d *download) run(b0 frame.Frame) error {
	t := d.transfer
	if err := t.sendMachine(b0); err != nil {
		return err
	}
	md5, err := t.recvMachineTypeWithin(frame.TypeFileMD5, d.firstMD5Wait)
	if errors.Is(err, errMachineCancelled) {
		return t.checkBusyRefusal()
	}
	if err != nil {
		return err
	}
	d.uploads.forgetUnlessMD5(d.path, strings.TrimSpace(string(md5.Payload)))
	isPullCandidate := false
	if d.config != nil {
		d.md5 = string(md5.Payload)
		d.config.forgetUnlessMD5(d.md5)
		isPullCandidate = !d.config.holds(d.md5)
		// A client whose own copy matches sends B5 and its next lines back
		// to back, faster than the relay can act on the B5, so lines must
		// already queue when it gets the B1. Whether it then cancels, the
		// gateway pulls, or the client downloads, the session ends within
		// seconds: config.txt is small.
		t.s.AllowQueue()
	}
	if err := t.sendClient(md5); err != nil {
		return err
	}
	if _, err := t.recvClientType(frame.TypeFileView); err != nil {
		if errors.Is(err, errClientCancelled) && isPullCandidate {
			return errPullWanted
		}
		return err
	}
	machineTotal, size, err := t.machineView()
	if err != nil {
		return err
	}
	per := uint32(clientPacket / int(size))
	clientTotal := (machineTotal + per - 1) / per
	if d.config != nil {
		d.pieces = make([][]byte, clientTotal)
	}
	if err := t.sendClient(viewFrame(clientTotal, clientPacket)); err != nil {
		return err
	}

	var served uint32
	isMachineEnded := false
	for {
		f, err := t.recvClient()
		if err != nil {
			return err
		}
		switch f.Type {
		case frame.TypeFileData:
			n := uint32(0)
			if len(f.Payload) >= seqLen {
				n = binary.BigEndian.Uint32(f.Payload)
			}
			switch {
			case n != 0 && n == served:
				// A repeated request: the packet is still at hand.
				err = t.forward(t.toClient)
			case n < 1 || n > clientTotal:
				t.log.Warn("ignoring client request outside the file", "seq", n, "total", clientTotal)
			default:
				err = d.serveClient(n, per, machineTotal, &isMachineEnded)
				served = n
			}
		case frame.TypeFileEnd:
			if err := t.endDownload(isMachineEnded); err != nil {
				return err
			}
			d.remember()
			return nil
		default:
			t.log.Debug("ignoring unexpected client frame", "type", f.Type)
		}
		if err != nil {
			return err
		}
	}
}

// checkBusyRefusal tells the firmware's busy refusal, B5 followed at once
// by the busy text (Player.cpp:1515-1518), from a B5 for another reason such
// as a missing file, whose text follows only after a 1 s delay
// (Player.cpp:1544-1545,1676-1678) and is relayed after the client's B5.
func (t *transfer) checkBusyRefusal() error {
	f, err := t.s.Recv(trailingQuiet)
	if err == nil && f.Type == frame.TypeText {
		if string(f.Payload) == machine.MachineBusyText {
			return ErrRefused
		}
		t.held = &f
	}
	return errMachineCancelled
}

// machineView asks the machine for the file's packet count and size.
func (t *transfer) machineView() (total uint32, size uint16, err error) {
	if err := t.sendMachine(frame.Frame{Type: frame.TypeFileView}); err != nil {
		return 0, 0, err
	}
	f, err := t.recvMachineType(frame.TypeFileView)
	if err != nil {
		return 0, 0, err
	}
	total, size, err = parseView(f)
	if err != nil {
		return 0, 0, err
	}
	if size == 0 || clientPacket%int(size) != 0 {
		return 0, 0, fmt.Errorf("%w: machine packet size %d", errProtocol, size)
	}
	return total, size, nil
}

// remember stores a completed config download in the copy.
func (d *download) remember() {
	if d.pieces == nil {
		return
	}
	var data []byte
	for _, p := range d.pieces {
		if p == nil {
			// The client ended without fetching every packet.
			return
		}
		data = append(data, p...)
	}
	d.config.Remember(data, d.md5, d.gen)
}

// pull fetches a config file the client declined because its own copy
// matched, so the gateway has one when later downloads are refused. The
// client is not involved any more: its frames stay unread, and the
// firmware's success text is dropped.
func (d *download) pull() {
	t := d.transfer
	t.isDetached = true
	t.log.Info("fetching config for the fallback copy after the client cancelled")
	data, err := d.fetchAll()
	if err == nil {
		d.config.Remember(data, d.md5, d.gen)
	}
	// finish logs a failure; the client's own cancel stays a success.
	_ = t.finish(err)
}

func (d *download) fetchAll() ([]byte, error) {
	t := d.transfer
	total, _, err := t.machineView()
	if err != nil {
		return nil, err
	}
	data, err := t.fetchMachine(1, total)
	if err != nil {
		return nil, err
	}
	return data, t.endDownload(false)
}

// serveClient fetches machine packets (n-1)*per+1 … min(n*per, total) and
// sends them to the client as packet n. After the last machine packet the
// machine is told the transfer is over, so it is free as soon as possible.
func (d *download) serveClient(n, per, machineTotal uint32, isMachineEnded *bool) error {
	t := d.transfer
	last := min(n*per, machineTotal)
	data, err := t.fetchMachine((n-1)*per+1, last)
	if err != nil {
		return err
	}
	if last == machineTotal && !*isMachineEnded {
		if err := t.sendMachine(frame.Frame{Type: frame.TypeFileEnd}); err != nil {
			return err
		}
		*isMachineEnded = true
	}
	if d.pieces != nil {
		d.pieces[n-1] = data
	}
	return t.sendClient(seqFrame(frame.TypeFileData, n, data))
}

// fetchMachine requests machine packets first … last and concatenates them.
func (t *transfer) fetchMachine(first, last uint32) ([]byte, error) {
	data := make([]byte, 0, clientPacket)
	for k := first; k <= last; k++ {
		if err := t.sendMachine(seqFrame(frame.TypeFileData, k, nil)); err != nil {
			return nil, err
		}
		chunk, err := t.recvMachineData(k)
		if err != nil {
			return nil, err
		}
		data = append(data, chunk...)
	}
	return data, nil
}

func (t *transfer) recvMachineData(k uint32) ([]byte, error) {
	for {
		f, err := t.recvMachineType(frame.TypeFileData)
		if err != nil {
			return nil, err
		}
		if len(f.Payload) >= seqLen && binary.BigEndian.Uint32(f.Payload) == k {
			return f.Payload[seqLen:], nil
		}
		t.log.Debug("ignoring machine packet for another seq", "want", k)
	}
}

// endDownload completes the transfer once the client has sent B4: the
// machine's B4 `ok` is relayed as the client's confirmation.
func (t *transfer) endDownload(isMachineEnded bool) error {
	if !isMachineEnded {
		if err := t.sendMachine(frame.Frame{Type: frame.TypeFileEnd}); err != nil {
			return err
		}
	}
	f, err := t.recvMachineType(frame.TypeFileEnd)
	if err != nil {
		return err
	}
	return t.sendClient(f)
}
