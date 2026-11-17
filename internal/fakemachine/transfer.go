package fakemachine

import (
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"strings"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

const (
	// serialPacketSize is the firmware's download packet size on serial
	// (Player.cpp:1492,1509-1510).
	serialPacketSize = 128
	// cancelNoticeDelay is the firmware's safe_delay_ms after a host B5,
	// before it prints the cancel notice (Player.cpp:1636-1639,1675-1678).
	cancelNoticeDelay = time.Second
	lzSuffix          = ".lz"
)

// fwOK is the firmware's `buf` payload for B1/B2/B4/B6 (Player.cpp:1143,1499).
var fwOK = []byte("ok\r\n")

// fwCancel is the firmware B5 payload: sizeof(buf) includes the NUL (§3).
var fwCancel = []byte("ok\r\n\x00")

type phase int

const (
	waitMD5 phase = iota
	waitView
	waitData
)

// transfer is the firmware side of one §3 file transfer.
type transfer struct {
	upload bool
	path   string
	phase  phase
	total  uint32
	next   uint32
	data   []byte
	last   *frame.Frame
}

func (m *Machine) busy() bool {
	if m.State() != "Run" {
		return false
	}
	// Player.cpp:1160-1170 (upload) and :1515-1528 (download).
	m.reply(0, frame.Frame{Type: frame.TypeFileCancel, Payload: fwCancel}, frame.Text("error: Machine is busy.\r\n"))
	return true
}

func (m *Machine) startUpload(path string, at time.Time) {
	if m.busy() {
		return
	}
	m.xfer = &transfer{upload: true, path: path, phase: waitMD5}
	m.discardUntil = at.Add(m.opts.SDOpenDelay)
	m.retry.Reset(time.Until(m.discardUntil) + m.opts.RetryIdle)
}

func (m *Machine) startDownload(path string) {
	if m.busy() {
		return
	}
	m.mu.Lock()
	data, ok := m.files[path]
	m.mu.Unlock()
	if !ok {
		// protocol.md does not record the firmware's open-failure text, so
		// the fake only refuses the transfer.
		m.reply(0, frame.Frame{Type: frame.TypeFileCancel, Payload: fwCancel})
		return
	}
	m.xfer = &transfer{path: path, phase: waitView, data: append([]byte(nil), data...)}
	sum := md5.Sum(data)
	// The firmware sends B1 unprompted (Player.cpp:1555).
	m.sendTransfer(frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(hex.EncodeToString(sum[:]))})
}

// transferFrame handles input while transferring. The transfer parser
// checks CRC and treats A1/A2/B0 as wrong types, so halt, hold and status
// are lost (protocol.md §3 is_uploading effects).
func (m *Machine) transferFrame(in input) {
	if !in.crcOK {
		return
	}
	m.retry.Reset(m.opts.RetryIdle)
	x := m.xfer
	f := in.f
	switch f.Type {
	case frame.TypeFileCancel:
		m.cancel()
		return
	case frame.TypeFileRetry:
		if x.last != nil {
			m.send(*x.last)
		}
		return
	}
	if x.upload {
		m.uploadFrame(f)
	} else {
		m.downloadFrame(f)
	}
}

// uploadFrame follows the firmware upload sequence (Player.cpp:1220-1338).
func (m *Machine) uploadFrame(f frame.Frame) {
	x := m.xfer
	switch {
	case x.phase == waitMD5 && f.Type == frame.TypeFileMD5:
		x.phase = waitView
		m.sendTransfer(frame.Frame{Type: frame.TypeFileView, Payload: fwOK})
	case x.phase == waitView && f.Type == frame.TypeFileView && len(f.Payload) >= 6:
		// The host's packet size is not needed: the firmware writes LEN-7
		// bytes per frame (§3 upload step 5).
		x.total = binary.BigEndian.Uint32(f.Payload)
		x.phase = waitData
		x.next = 1
		m.requestOrFinish()
	case x.phase == waitData && f.Type == frame.TypeFileData && len(f.Payload) >= 4:
		if binary.BigEndian.Uint32(f.Payload) != x.next {
			m.send(*x.last)
			return
		}
		x.data = append(x.data, f.Payload[4:]...)
		x.next++
		m.requestOrFinish()
	}
}

func (m *Machine) requestOrFinish() {
	x := m.xfer
	if x.next <= x.total {
		m.sendTransfer(frame.Frame{Type: frame.TypeFileData, Payload: binary.BigEndian.AppendUint32(nil, x.next)})
		return
	}
	m.send(frame.Frame{Type: frame.TypeFileEnd, Payload: fwOK})
	// The fake stores .lz uploads as received instead of decompressing;
	// the name and messages match Player.cpp:1444-1464,1094-1116.
	path, isLZ := strings.CutSuffix(x.path, lzSuffix)
	m.mu.Lock()
	m.files[path] = x.data
	m.mu.Unlock()
	if isLZ {
		m.send(frame.Text("#Info: decompart = 1\r\n"))
	}
	m.send(frame.Text("Info: upload success: " + path + ".\r\n"))
	m.endTransfer()
}

// downloadFrame follows the firmware download sequence (Player.cpp:1574-1634).
func (m *Machine) downloadFrame(f frame.Frame) {
	x := m.xfer
	switch {
	case x.phase == waitView && f.Type == frame.TypeFileView:
		x.total = uint32((len(x.data) + serialPacketSize - 1) / serialPacketSize)
		x.phase = waitData
		view := binary.BigEndian.AppendUint32(nil, x.total)
		m.sendTransfer(frame.Frame{Type: frame.TypeFileView, Payload: binary.BigEndian.AppendUint16(view, serialPacketSize)})
	case x.phase == waitData && f.Type == frame.TypeFileData && len(f.Payload) >= 4:
		seq := binary.BigEndian.Uint32(f.Payload)
		if seq < 1 || seq > x.total {
			return
		}
		start := int(seq-1) * serialPacketSize
		chunk := x.data[start:min(start+serialPacketSize, len(x.data))]
		m.sendTransfer(frame.Frame{Type: frame.TypeFileData, Payload: append(binary.BigEndian.AppendUint32(nil, seq), chunk...)})
	case x.phase == waitData && f.Type == frame.TypeFileEnd:
		m.send(frame.Frame{Type: frame.TypeFileEnd, Payload: fwOK})
		m.send(frame.Text("Info: download success: " + x.path + ".\r\n"))
		m.endTransfer()
	}
}

// sendTransfer sends f as the frame a host B6 asks to have repeated.
func (m *Machine) sendTransfer(f frame.Frame) {
	if f.Type == frame.TypeFileData && m.opts.PacketDelay > 0 {
		time.Sleep(m.opts.PacketDelay)
	}
	m.xfer.last = &f
	m.send(f)
}

// retryIdle models the firmware sending B6 after 500 empty polls
// (Player.cpp:1381-1406).
func (m *Machine) retryIdle() {
	if m.xfer == nil {
		return
	}
	m.send(frame.Frame{Type: frame.TypeFileRetry, Payload: fwOK})
	m.retry.Reset(m.opts.RetryIdle)
}

// cancel leaves the transfer on a host B5 without echoing B5. The notice
// follows after safe_delay_ms, during which the idle loop still answers A1.
func (m *Machine) cancel() {
	if m.xfer.upload {
		m.notice = "error: upload canceled\r\n"
	} else {
		m.notice = "Info: Download canceled by Controller!\r\n"
	}
	m.xfer = nil
	m.retry.Stop()
	m.noticeTimer.Reset(cancelNoticeDelay)
}

func (m *Machine) finishCancel() {
	if m.notice == "" {
		return
	}
	m.send(frame.Text(m.notice))
	m.notice = ""
	m.runDeferred()
}

func (m *Machine) endTransfer() {
	m.xfer = nil
	m.retry.Stop()
	m.runDeferred()
}

func (m *Machine) runDeferred() {
	lines := m.deferred
	m.deferred = nil
	m.processLines(lines, time.Now())
}
