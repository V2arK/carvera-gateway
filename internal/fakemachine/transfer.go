package fakemachine

import (
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sort"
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
	// openFailDelay is the firmware's safe_delay_ms before it prints why a
	// download could not start (Player.cpp:1676-1678).
	openFailDelay = time.Second
	// openFailPathMax is how much of the path the open-failure text quotes
	// (filename.substr(0, 30), Player.cpp:1545).
	openFailPathMax = 30
	lzSuffix        = ".lz"
	// lsFlushBytes is where the firmware flushes an 83 listing chunk
	// (SimpleShell.cpp:455-465).
	lsFlushBytes = 4000
	// fileTimestamp is the modification time listed for every file; the
	// fake has no clock-backed file system.
	fileTimestamp = "20260101000000"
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

func (m *Machine) busy(isUpload bool) bool {
	if m.State() != "Run" && !m.opts.MotionQueueBusy {
		return false
	}
	if m.isCFW() {
		// A refused upload sends B5 alone, a refused download B5 and the busy
		// text; both then drop input for the blackout
		// (22/modules/utils/player/Player.cpp:1644-1656,2140-2154).
		frames := []frame.Frame{{Type: frame.TypeFileCancel, Payload: fwCancel}}
		if !isUpload {
			frames = append(frames, frame.Text("error: Machine is busy.\r\n"))
		}
		m.reply(0, frames...)
		m.blackoutUntil = time.Now().Add(m.opts.Blackout)
		return true
	}
	// Player.cpp:1160-1170 (upload) and :1515-1528 (download).
	m.reply(0, frame.Frame{Type: frame.TypeFileCancel, Payload: fwCancel}, frame.Text("error: Machine is busy.\r\n"))
	return true
}

func (m *Machine) startUpload(path string, at time.Time) {
	if m.busy(true) {
		return
	}
	m.xfer = &transfer{upload: true, path: path, phase: waitMD5}
	m.discardUntil = at.Add(m.opts.SDOpenDelay)
	m.retry.Reset(time.Until(m.discardUntil) + m.opts.RetryIdle)
}

func (m *Machine) startDownload(path string) {
	if m.busy(false) {
		return
	}
	m.mu.Lock()
	data, ok := m.files[storedPath(path)]
	m.mu.Unlock()
	if !ok && m.isCFW() {
		// B5 at once, then the blackout, then the text
		// (22/.../Player.cpp:2186-2193,2433-2444).
		m.reply(0, frame.Frame{Type: frame.TypeFileCancel, Payload: fwCancel})
		m.closeAfterBlackout("Error: failed to open file ["+path[:min(len(path), openFailPathMax)]+"]!\r\n", m.opts.Blackout)
		return
	}
	if !ok {
		// Player.cpp:1544-1545,1676-1678: B5 at once, the text after the
		// firmware's 1 s safe_delay_ms, with the path cut to 30 bytes.
		m.reply(0, frame.Frame{Type: frame.TypeFileCancel, Payload: fwCancel})
		m.reply(openFailDelay, frame.Text("Error: failed to open file ["+path[:min(len(path), openFailPathMax)]+"]!\r\n"))
		return
	}
	// The B6-on-silence timer is never armed for downloads: protocol.md §3
	// lists only the client sending B6 there, the firmware giving up with B5
	// after 29 s instead (not modelled).
	m.xfer = &transfer{path: path, phase: waitView, data: append([]byte(nil), data...)}
	sum := md5.Sum(data)
	// The firmware sends B1 unprompted (Player.cpp:1555).
	b1 := frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(hex.EncodeToString(sum[:]))}
	m.mu.Lock()
	isHashing := m.fw == Community230 && m.opts.MD5HashTime > 0
	m.mu.Unlock()
	if isHashing {
		// 2.3.0c hashes a file without a usable sidecar before its B1, with
		// the serial receive interrupt already off (cfw23/Player.cpp:2581,
		// 2609-2629,2651).
		m.discardUntil = time.Now().Add(m.opts.MD5HashTime)
		m.startStep(stepBlock, m.opts.MD5HashTime, func() { m.sendTransfer(b1) })
		return
	}
	m.sendTransfer(b1)
}

// transferFrame handles input while transferring. The transfer parser
// checks CRC and treats A1/A2/B0 as wrong types, so halt, hold and status
// are lost (protocol.md §3 is_uploading effects).
func (m *Machine) transferFrame(in input) {
	if !in.crcOK {
		return
	}
	x := m.xfer
	if x.upload {
		m.retry.Reset(m.opts.RetryIdle)
	}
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
	// the name and messages match Player.cpp:1444-1464,1094-1116. Both
	// firmwares cut the path at the first ".lz" (stock 1.0.9
	// Player.cpp:1443-1446); CFW keeps the B0's `\n` in the path
	// (22/.../Player.cpp:2044-2050).
	path, isLZ := x.path, false
	if i := strings.Index(x.path, lzSuffix); i >= 0 {
		path, isLZ = x.path[:i], true
	}
	if isLZ && m.opts.DecompressFail {
		m.failDecompress()
		return
	}
	if isLZ && m.opts.DecompressTime > 0 {
		m.startDecompress(path, x.data)
		return
	}
	m.mu.Lock()
	m.files[storedPath(path)] = x.data
	m.mu.Unlock()
	if isLZ {
		m.send(frame.Text(progressText(1)))
	}
	m.send(frame.Text(uploadSuccessText(path)))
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

// retryIdle models the firmware sending B6 after 500 empty polls while it
// waits for B1, B2 or B3 in an upload (Player.cpp:1381-1406).
func (m *Machine) retryIdle() {
	if m.xfer == nil {
		return
	}
	m.send(frame.Frame{Type: frame.TypeFileRetry, Payload: fwOK})
	m.retry.Reset(m.opts.RetryIdle)
}

// cancel leaves the transfer on a host B5 without echoing B5. The notice
// follows after safe_delay_ms, during which the idle loop still answers A1.
// CFW instead drops all input until the notice, after a cancelled upload has
// also closed and deleted its files (22/.../Player.cpp:1819-1823,2003-2027,
// 2400-2444).
func (m *Machine) cancel() {
	if m.isCFW() {
		isUpload := m.xfer.upload
		m.xfer = nil
		m.retry.Stop()
		if isUpload {
			m.closeAfterBlackout("Info: Upload canceled by Controller!\r\n", m.opts.CancelSDDelay+m.opts.Blackout)
			return
		}
		m.closeAfterBlackout("Info: Download canceled by Controller!\r\n", m.opts.Blackout)
		return
	}
	if m.xfer.upload {
		m.notice = "error: upload canceled\r\n"
	} else {
		m.notice = "Info: Download canceled by Controller!\r\n"
	}
	m.xfer = nil
	m.retry.Stop()
	m.noticeTimer.Reset(cancelNoticeDelay)
}

// closeAfterBlackout drops all input for d, then prints text (CFW). For a
// cancelled upload d includes CancelSDDelay; the firmware has its receive
// interrupt off then, so up to 16 bytes wait in the UART FIFO and are read
// when the blackout starts (22/.../Player.cpp:2007-2024). That FIFO is not
// modelled: input sent during the SD delay is dropped too.
func (m *Machine) closeAfterBlackout(text string, d time.Duration) {
	m.blackoutUntil = time.Now().Add(d)
	m.notice = text
	m.noticeTimer.Reset(d)
}

// storedPath is the file a transfer path names: CFW keeps a B0's trailing
// `\n` in its path (22/libs/utils.cpp:124-150), which the fake drops for the
// file store.
func storedPath(path string) string { return strings.TrimRight(path, "\n") }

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

// listing answers `ls -e -s <dir>` with 83 chunks and 84, or 85 when the
// directory has no entries (SimpleShell.cpp:400-470).
func (m *Machine) listing(arg string) []frame.Frame {
	fields := strings.Fields(arg)
	if len(fields) == 0 {
		return []frame.Frame{{Type: frame.TypeLoadError, Payload: []byte("Could not open directory!\r\n")}}
	}
	dir := strings.TrimSuffix(unescapePath(fields[len(fields)-1]), "/") + "/"
	sizes := map[string]int{}
	m.mu.Lock()
	for p, b := range m.files {
		rest, ok := strings.CutPrefix(p, dir)
		if !ok || rest == "" {
			continue
		}
		if child, _, isDir := strings.Cut(rest, "/"); isDir {
			sizes[child+"/"] = 0
		} else {
			sizes[child] = len(b)
		}
	}
	m.mu.Unlock()
	if len(sizes) == 0 {
		return []frame.Frame{{Type: frame.TypeLoadError, Payload: []byte("Could not open directory!\r\n")}}
	}
	names := make([]string, 0, len(sizes))
	for n := range sizes {
		names = append(names, n)
	}
	sort.Strings(names)

	var out []frame.Frame
	var chunk []byte
	for _, n := range names {
		chunk = fmt.Appendf(chunk, "%s %d %s\r\n", strings.ReplaceAll(n, " ", "\x01"), sizes[n], fileTimestamp)
		if len(chunk) >= lsFlushBytes {
			out = append(out, frame.Frame{Type: frame.TypeLoadInfo, Payload: chunk})
			chunk = nil
		}
	}
	if len(chunk) != 0 {
		out = append(out, frame.Frame{Type: frame.TypeLoadInfo, Payload: chunk})
	}
	return append(out, frame.Frame{Type: frame.TypeLoadFinish, Payload: []byte("Load directory finished.\r\n")})
}

// unescapePath reverses the clients' path escaping (utils.cpp:122-157).
func unescapePath(p string) string {
	return strings.NewReplacer("\x01", " ", "\x02", "?", "\x03", "*", "\x04", "!", "\x05", "~").Replace(p)
}
