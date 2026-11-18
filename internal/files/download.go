package files

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

// Download relays a machine file to the client that sent b0 (design.md
// "Files", download steps 1-7). Each client packet is assembled from the
// machine packets it covers when the client asks for it. It returns a nil
// error when the transfer completed or the client cancelled it in protocol
// (its cached copy matched the MD5), and reports whether the machine got the
// B0.
func (r *Relay) Download(ctx context.Context, clientID uint64, c ClientIO, b0 frame.Frame) (bool, error) {
	t, err := r.begin(ctx, clientID, c, b0, "download")
	if t == nil {
		return false, err
	}
	err = t.finish(t.download(b0))
	return t.isMachineStarted, err
}

func (t *transfer) download(b0 frame.Frame) error {
	if err := t.sendMachine(b0); err != nil {
		return err
	}
	md5, err := t.recvMachineType(frame.TypeFileMD5)
	if err != nil {
		return err
	}
	if err := t.sendClient(md5); err != nil {
		return err
	}
	if _, err := t.recvClientType(frame.TypeFileView); err != nil {
		return err
	}
	if err := t.sendMachine(frame.Frame{Type: frame.TypeFileView}); err != nil {
		return err
	}
	f, err := t.recvMachineType(frame.TypeFileView)
	if err != nil {
		return err
	}
	machineTotal, size, err := parseView(f)
	if err != nil {
		return err
	}
	if size == 0 || clientPacket%int(size) != 0 {
		return fmt.Errorf("%w: machine packet size %d", errProtocol, size)
	}
	per := uint32(clientPacket / int(size))
	clientTotal := (machineTotal + per - 1) / per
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
				err = t.serveClient(n, per, machineTotal, &isMachineEnded)
				served = n
			}
		case frame.TypeFileEnd:
			return t.endDownload(isMachineEnded)
		default:
			t.log.Debug("ignoring unexpected client frame", "type", f.Type)
		}
		if err != nil {
			return err
		}
	}
}

// serveClient fetches machine packets (n-1)*per+1 … min(n*per, total) and
// sends them to the client as packet n. After the last machine packet the
// machine is told the transfer is over, so it is free as soon as possible.
func (t *transfer) serveClient(n, per, machineTotal uint32, isMachineEnded *bool) error {
	first, last := (n-1)*per+1, min(n*per, machineTotal)
	data := make([]byte, 0, clientPacket)
	for k := first; k <= last; k++ {
		if err := t.sendMachine(seqFrame(frame.TypeFileData, k, nil)); err != nil {
			return err
		}
		chunk, err := t.recvMachineData(k)
		if err != nil {
			return err
		}
		data = append(data, chunk...)
	}
	if last == machineTotal && !*isMachineEnded {
		if err := t.sendMachine(frame.Frame{Type: frame.TypeFileEnd}); err != nil {
			return err
		}
		*isMachineEnded = true
	}
	return t.sendClient(seqFrame(frame.TypeFileData, n, data))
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
