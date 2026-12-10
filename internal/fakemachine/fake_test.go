package fakemachine

import (
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

const (
	replyTimeout  = 2 * time.Second
	silenceWindow = 200 * time.Millisecond
	testRetryIdle = 150 * time.Millisecond
)

const idleStatus = "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1|W:0.00|C:2,0,0,1>\n"

// host drives one end of the fake's pipe the way a controller would.
type host struct {
	t      *testing.T
	port   io.ReadWriteCloser
	frames chan frame.Frame
}

func newHost(t *testing.T, m *Machine) *host {
	t.Helper()
	h := &host{t: t, port: m.Port(), frames: make(chan frame.Frame, 256)}
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		sc := frame.NewScanner(frame.MaxClientLen, true)
		buf := make([]byte, 4096)
		for {
			n, err := h.port.Read(buf)
			for _, it := range sc.Feed(buf[:n]) {
				if it.Frame == nil {
					continue
				}
				select {
				case h.frames <- *it.Frame:
				case <-done:
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	return h
}

func (h *host) send(f frame.Frame) {
	h.t.Helper()
	if _, err := h.port.Write(frame.Encode(f)); err != nil {
		h.t.Fatalf("write %02X: %v", f.Type, err)
	}
}

func (h *host) cmd(line string) {
	h.send(frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte(line)})
}

func (h *host) rt(b byte) { h.send(frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{b}}) }

func (h *host) next() frame.Frame {
	h.t.Helper()
	select {
	case f := <-h.frames:
		return f
	case <-time.After(replyTimeout):
		h.t.Fatal("timed out waiting for a frame")
		return frame.Frame{}
	}
}

func (h *host) expect(typ byte, payload string) {
	h.t.Helper()
	f := h.next()
	if f.Type != typ || string(f.Payload) != payload {
		h.t.Fatalf("got %02X %q, want %02X %q", f.Type, f.Payload, typ, payload)
	}
}

func (h *host) expectSilence() {
	h.t.Helper()
	select {
	case f := <-h.frames:
		h.t.Fatalf("unexpected frame %02X %q", f.Type, f.Payload)
	case <-time.After(silenceWindow):
	}
}

func newMachine(t *testing.T, opts Options) (*Machine, *host) {
	t.Helper()
	m := New(opts)
	t.Cleanup(m.Close)
	return m, newHost(t, m)
}

func u32(v uint32) []byte { return binary.BigEndian.AppendUint32(nil, v) }

func viewPayload(total uint32, size uint16) []byte {
	return binary.BigEndian.AppendUint16(u32(total), size)
}

func md5Hex(b []byte) string {
	sum := md5.Sum(b)
	return hex.EncodeToString(sum[:])
}

func testData(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + 3)
	}
	return b
}

// uploadAfterView answers the fake's B3 requests with packets of size bytes
// until it reports success.
func (h *host) uploadAfterView(data []byte, size int) {
	h.t.Helper()
	total := (len(data) + size - 1) / size
	h.send(frame.Frame{Type: frame.TypeFileView, Payload: viewPayload(uint32(total), uint16(size))})
	for seq := 1; seq <= total; seq++ {
		h.expect(frame.TypeFileData, string(u32(uint32(seq))))
		chunk := data[(seq-1)*size : min(seq*size, len(data))]
		h.send(frame.Frame{Type: frame.TypeFileData, Payload: append(u32(uint32(seq)), chunk...)})
	}
	h.expect(frame.TypeFileEnd, "ok\r\n")
}

func TestFakeStatusReply(t *testing.T) {
	_, h := newMachine(t, Options{})
	h.rt('?')
	h.expect(frame.TypeStatus, idleStatus)
}

func TestFakeVersionReply(t *testing.T) {
	_, h := newMachine(t, Options{})
	h.cmd("version")
	h.expect(frame.TypeText, "version = 1.0.8\n")
}

func TestFakeLsListsAndFinishes(t *testing.T) {
	_, h := newMachine(t, Options{Files: map[string][]byte{
		"/sd/gcodes/a.nc":       []byte("G0X0"),
		"/sd/gcodes/my part.nc": []byte("G1"),
		"/sd/gcodes/sub/b.nc":   []byte("x"),
		"/sd/config.txt":        []byte("cfg"),
	}})
	h.cmd("ls -e -s /sd/gcodes")
	f := h.next()
	if f.Type != frame.TypeLoadInfo {
		t.Fatalf("got %02X %q, want 83 listing", f.Type, f.Payload)
	}
	got := string(f.Payload)
	for _, want := range []string{"a.nc 4 ", "my\x01part.nc 2 ", "sub/ 0 "} {
		if !strings.Contains(got, want) {
			t.Errorf("listing %q lacks %q", got, want)
		}
	}
	if strings.Contains(got, "config.txt") {
		t.Errorf("listing %q includes a file outside the directory", got)
	}
	h.expect(frame.TypeLoadFinish, "Load directory finished.\r\n")

	h.cmd("ls -e -s /sd/empty")
	h.expect(frame.TypeLoadError, "Could not open directory!\r\n")
}

func TestFakeUpload128(t *testing.T) {
	m, h := newMachine(t, Options{RetryIdle: time.Minute})
	data := testData(300)
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload /sd/gcodes/x.nc.lz\n")})
	h.send(frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(md5Hex(data))})
	h.expect(frame.TypeFileView, "ok\r\n")
	h.uploadAfterView(data, 128)
	h.expect(frame.TypeText, "#Info: decompart = 1\r\n")
	h.expect(frame.TypeText, "Info: upload success: /sd/gcodes/x.nc.\r\n")

	got, ok := m.File("/sd/gcodes/x.nc")
	if !ok || !bytes.Equal(got, data) {
		t.Fatalf("stored file = %d bytes (ok=%v), want the 300 uploaded bytes", len(got), ok)
	}
}

func TestFakeDownload(t *testing.T) {
	data := testData(300)
	_, h := newMachine(t, Options{RetryIdle: time.Minute, Files: map[string][]byte{"/sd/config.txt": data}})
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("download /sd/config.txt\n")})
	h.expect(frame.TypeFileMD5, md5Hex(data))
	h.send(frame.Frame{Type: frame.TypeFileView})
	h.expect(frame.TypeFileView, string(viewPayload(3, 128)))
	var got []byte
	for seq := uint32(1); seq <= 3; seq++ {
		h.send(frame.Frame{Type: frame.TypeFileData, Payload: u32(seq)})
		f := h.next()
		if f.Type != frame.TypeFileData || !bytes.Equal(f.Payload[:4], u32(seq)) {
			t.Fatalf("got %02X %x, want B3 seq %d", f.Type, f.Payload, seq)
		}
		got = append(got, f.Payload[4:]...)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("downloaded %d bytes that differ from the file", len(got))
	}
	h.send(frame.Frame{Type: frame.TypeFileEnd})
	h.expect(frame.TypeFileEnd, "ok\r\n")
	h.expect(frame.TypeText, "Info: download success: /sd/config.txt.\r\n")
}

func TestFakeIgnoresHaltDuringTransfer(t *testing.T) {
	m, h := newMachine(t, Options{RetryIdle: time.Minute})
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload /sd/gcodes/a.nc\n")})
	h.send(frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(md5Hex([]byte("G0")))})
	h.expect(frame.TypeFileView, "ok\r\n")

	h.rt(0x18)
	h.rt('?')
	h.expectSilence()
	if s := m.State(); s != "Idle" {
		t.Fatalf("state = %q during transfer, want Idle", s)
	}

	h.send(frame.Frame{Type: frame.TypeFileCancel})
	h.rt(0x18)
	h.expect(frame.TypeText, "ALARM: Abort during cycle\r\n")
	h.expect(frame.TypeText, "error: upload canceled\r\n")
	if s := m.State(); s != "Alarm" {
		t.Fatalf("state = %q after halt, want Alarm", s)
	}
}

func TestFakeHaltKeepsHigherPrecedenceState(t *testing.T) {
	m, h := newMachine(t, Options{})
	m.SetState("Tool")
	h.rt(0x18)
	h.expect(frame.TypeText, "ALARM: Abort during cycle\r\n")
	if s := m.State(); s != "Tool" {
		t.Fatalf("state = %q, want Tool kept", s)
	}
}

func TestFakeScriptOverridesWithOwnDelay(t *testing.T) {
	const delay = 500 * time.Millisecond
	_, h := newMachine(t, Options{Script: map[string]Reply{
		"version": {Delay: delay, Frames: []frame.Frame{frame.Text("version = 9.9.9\n")}},
	}})
	start := time.Now()
	h.cmd("version")
	h.rt('?')
	h.expect(frame.TypeStatus, idleStatus)
	// Generous bound for -race; the point is that status is not queued
	// behind the delayed reply.
	if el := time.Since(start); el >= delay/2 {
		t.Fatalf("status took %v while a scripted reply was pending", el)
	}
	h.expect(frame.TypeText, "version = 9.9.9\n")
	if el := time.Since(start); el < delay {
		t.Fatalf("scripted reply after %v, want at least %v", el, delay)
	}
}

func TestFakeDropNext(t *testing.T) {
	m, h := newMachine(t, Options{})
	isVersion := func(f frame.Frame) bool {
		return f.Type == frame.TypeCtrlMulti && string(f.Payload) == "version"
	}
	m.DropNext(isVersion, 1)
	h.cmd("version")
	h.expectSilence()
	h.cmd("version")
	h.expect(frame.TypeText, "version = 1.0.8\n")

	n := 0
	for _, f := range m.Received() {
		if isVersion(f) {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("Received() holds %d version frames, want 1", n)
	}
}

func TestFakeSDOpenDelayLosesB1(t *testing.T) {
	m, h := newMachine(t, Options{SDOpenDelay: 100 * time.Millisecond, RetryIdle: testRetryIdle})
	data := testData(200)
	md5Frame := frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(md5Hex(data))}
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload /sd/gcodes/b.nc\n")})
	time.Sleep(10 * time.Millisecond)
	h.send(md5Frame)

	h.expect(frame.TypeFileRetry, "ok\r\n")
	h.send(md5Frame)
	h.expect(frame.TypeFileView, "ok\r\n")
	h.uploadAfterView(data, 128)
	h.expect(frame.TypeText, "Info: upload success: /sd/gcodes/b.nc.\r\n")

	got, ok := m.File("/sd/gcodes/b.nc")
	if !ok || !bytes.Equal(got, data) {
		t.Fatalf("stored file = %d bytes (ok=%v), want the 200 uploaded bytes", len(got), ok)
	}
}

func TestFakeUnplugReplug(t *testing.T) {
	m := New(Options{})
	t.Cleanup(m.Close)
	old := m.Port()
	m.Unplug()
	if _, err := old.Write(frame.Encode(frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{'?'}})); err == nil {
		t.Fatal("write after Unplug succeeded")
	}
	if _, err := old.Read(make([]byte, 1)); err == nil {
		t.Fatal("read after Unplug succeeded")
	}

	m.Replug()
	if m.Port() == old {
		t.Fatal("Port() after Replug returned the unplugged end")
	}
	h2 := newHost(t, m)
	h2.rt('?')
	h2.expect(frame.TypeStatus, idleStatus)
}

func TestFakeConsoleRingBufferLimit(t *testing.T) {
	_, h := newMachine(t, Options{})
	fits := "echo " + strings.Repeat("x", 249)
	h.cmd(fits)
	h.expect(frame.TypeText, "echo: "+fits[len("echo "):]+"\r\n")
	h.cmd(fits + "x")
	h.expectSilence()
}

func TestFakeDropsOverlongCommandFrame(t *testing.T) {
	m, h := newMachine(t, Options{})
	h.cmd("echo " + strings.Repeat("x", frame.MaxCommandLen-3-len("echo ")+1))
	h.expectSilence()
	if n := len(m.Received()); n != 0 {
		t.Fatalf("Received() holds %d frames, want the overlong frame dropped", n)
	}
}

func TestFakeRefusesUploadWhenBusy(t *testing.T) {
	m, h := newMachine(t, Options{})
	m.SetState("Run")
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload /sd/gcodes/a.nc\n")})
	h.expect(frame.TypeFileCancel, "ok\r\n\x00")
	h.expect(frame.TypeText, "error: Machine is busy.\r\n")
	h.rt('?')
	f := h.next()
	if f.Type != frame.TypeStatus || !strings.HasPrefix(string(f.Payload), "<Run|") {
		t.Fatalf("got %02X %q, want a Run status outside any transfer", f.Type, f.Payload)
	}
}

func TestFakeSplitsMultiLineCommand(t *testing.T) {
	m, h := newMachine(t, Options{})
	h.cmd("$J X1 F100\necho gw7")
	h.expect(frame.TypeText, "echo: gw7\r\n")
	h.expectSilence()
	if got := m.Received(); len(got) != 1 {
		t.Fatalf("Received() holds %d frames, want 1", len(got))
	}
}

func TestFakeAnswersStatusDuringCancelWindow(t *testing.T) {
	_, h := newMachine(t, Options{RetryIdle: time.Minute})
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload /sd/gcodes/a.nc\n")})
	h.send(frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(md5Hex([]byte("G0")))})
	h.expect(frame.TypeFileView, "ok\r\n")
	h.send(frame.Frame{Type: frame.TypeFileCancel})
	h.rt('?')
	h.expect(frame.TypeStatus, idleStatus)
	h.expect(frame.TypeText, "error: upload canceled\r\n")
}

func TestFakeResendsLastFrameOnHostRetry(t *testing.T) {
	data := testData(10)
	_, h := newMachine(t, Options{RetryIdle: time.Minute, Files: map[string][]byte{"/sd/a.nc": data}})
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("download /sd/a.nc\n")})
	h.expect(frame.TypeFileMD5, md5Hex(data))
	h.send(frame.Frame{Type: frame.TypeFileRetry})
	h.expect(frame.TypeFileMD5, md5Hex(data))
	h.send(frame.Frame{Type: frame.TypeFileView})
	h.expect(frame.TypeFileView, string(viewPayload(1, 128)))
	h.send(frame.Frame{Type: frame.TypeFileRetry})
	h.expect(frame.TypeFileView, string(viewPayload(1, 128)))
}

func TestFakeDownloadNeverSendsRetryOnSilence(t *testing.T) {
	data := testData(10)
	_, h := newMachine(t, Options{RetryIdle: 50 * time.Millisecond, Files: map[string][]byte{"/sd/a.nc": data}})
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("download /sd/a.nc\n")})
	h.expect(frame.TypeFileMD5, md5Hex(data))
	h.send(frame.Frame{Type: frame.TypeFileView})
	h.expect(frame.TypeFileView, string(viewPayload(1, 128)))
	h.expectSilence()
}

func TestFakeDropNextIgnoresSDOpenDiscards(t *testing.T) {
	m, h := newMachine(t, Options{SDOpenDelay: 100 * time.Millisecond, RetryIdle: testRetryIdle})
	isMD5 := func(f frame.Frame) bool { return f.Type == frame.TypeFileMD5 }
	m.DropNext(isMD5, 1)
	md5Frame := frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(md5Hex([]byte("G0")))}
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload /sd/gcodes/a.nc\n")})
	h.send(md5Frame) // lost to the SD-open window, so DropNext stays armed
	h.expect(frame.TypeFileRetry, "ok\r\n")
	h.send(md5Frame) // consumed by DropNext
	h.expect(frame.TypeFileRetry, "ok\r\n")
	h.send(md5Frame)
	h.expect(frame.TypeFileView, "ok\r\n")
}

// slowSerial stretches the receive model's serial timings so a frame written
// right after another one lands inside the reply window even under -race.
const slowSerial = 4

// markedWCS is the 25-byte A2 frame that hardware lost after a `?`
// (protocol.md "Lost frames when writing during a status reply").
const markedWCS = "get wcs\necho gw0"

func receivedA2(m *Machine, line string) int {
	n := 0
	for _, f := range m.Received() {
		if f.Type == frame.TypeCtrlMulti && string(f.Payload) == line {
			n++
		}
	}
	return n
}

func TestFakeRealisticRxDropsFrameDuringReply(t *testing.T) {
	m, h := newMachine(t, Options{RealisticRx: true, TimeScale: slowSerial})
	h.rt('?')
	h.cmd(markedWCS)
	h.expect(frame.TypeStatus, idleStatus)
	h.expectSilence()
	if n := receivedA2(m, markedWCS); n != 0 {
		t.Fatalf("fake read the A2 written during the status reply %d times, want 0", n)
	}
	// Alone, the same frame is answered in full.
	time.Sleep(slowSerial * parserWait)
	h.cmd(markedWCS)
	h.expect(frame.TypeText, "[current WCS: G54]\n")
	h.expect(frame.TypeText, "[G54:0.0000,0.0000,0.0000,0.0000,0.0000]\n")
	h.expect(frame.TypeText, "echo: gw0\r\n")
}

func TestFakeTruncatedFrameSwallowsNext(t *testing.T) {
	m, h := newMachine(t, Options{RealisticRx: true, TimeScale: slowSerial})
	h.rt('?')
	h.cmd(markedWCS)
	h.expect(frame.TypeStatus, idleStatus)
	// The parser still waits for the truncated frame's tail and takes the
	// head of this one as that tail.
	h.cmd("version")
	h.expectSilence()
	if n := receivedA2(m, "version"); n != 0 {
		t.Fatalf("fake read the swallowed frame %d times, want 0", n)
	}
	time.Sleep(slowSerial * parserWait)
	h.cmd("version")
	h.expect(frame.TypeText, "version = 1.0.8\n")
}

func TestFakeBusyHandlerIsDeaf(t *testing.T) {
	const busy = 300 * time.Millisecond
	m, h := newMachine(t, Options{RealisticRx: true, Busy: map[string]time.Duration{"config-set": busy}})
	start := time.Now()
	h.cmd("config-set sd a b")
	time.Sleep(busy / 6)
	// The `?` fits the FIFO; the A2 behind it does not.
	h.rt('?')
	h.cmd("version")
	h.expect(frame.TypeText, "sd: a has been set to b\r\n")
	if el := time.Since(start); el < busy {
		t.Fatalf("config-set answered after %v, before its %v handler returned", el, busy)
	}
	h.expect(frame.TypeStatus, idleStatus)
	h.expectSilence()
	if n := receivedA2(m, "version"); n != 0 {
		t.Fatalf("fake read the frame that overflowed the FIFO %d times, want 0", n)
	}
}

// firmwares runs a test once per modelled firmware.
var firmwares = []struct {
	name string
	fw   Firmware
	halt string
}{
	{"stock", Stock108, "ALARM: Abort during cycle\r\n"},
	{"community", Community220, "ERROR: Abort during cycle\r\n"},
}

func TestFakeLimitLatch(t *testing.T) {
	limitText := map[Firmware]string{Stock108: "ALARM: Hard limit +X\n", Community220: "ERROR: Hard limit +X\n"}
	for _, fw := range firmwares {
		for _, recovery := range []string{"$J X-1", "$H"} {
			t.Run(fw.name+" "+recovery, func(t *testing.T) {
				m, h := newMachine(t, Options{Firmware: fw.fw})
				m.TripLimit('X')
				h.expect(frame.TypeText, limitText[fw.fw])
				if s := m.State(); s != "Alarm" {
					t.Fatalf("state after the limit hit = %q, want Alarm", s)
				}
				h.cmd("$X")
				h.expect(frame.TypeText, "[Caution: Unlocked]\nok\n")
				if s := h.status(); !strings.HasPrefix(s, "<Home|") {
					t.Fatalf("status after $X on a latched limit = %q, want Home", s)
				}
				h.cmd(recovery)
				if recovery == "$H" {
					h.expect(frame.TypeText, "ok\r\n")
				}
				waitState(t, m, "Idle", time.Second)
				if recovery != "$H" && m.Jogs() != 1 {
					t.Fatalf("Jogs() = %d, want the jog off the switch", m.Jogs())
				}
			})
		}
	}
}

func TestFakeAbortDrainsQueue(t *testing.T) {
	const drain = 300 * time.Millisecond
	for _, fw := range firmwares {
		t.Run(fw.name, func(t *testing.T) {
			m, h := newMachine(t, Options{Firmware: fw.fw, AbortDrain: drain})
			m.StartJob("/sd/gcodes/a.nc")
			start := time.Now()
			h.cmd("abort")
			waitState(t, m, "Wait", quickReply)
			s := h.status()
			p := progress(s)
			switch fw.fw {
			case Stock108:
				if len(p) != 3 {
					t.Fatalf("stock status in the drain = %q, want P: with 3 values", s)
				}
			case Community220:
				if len(p) != 5 || p[3] != "0" {
					t.Fatalf("CFW status in the drain = %q, want is_playing 0", s)
				}
			}
			h.expect(frame.TypeText, "Aborted playing or paused file. \r\n")
			if el := time.Since(start); el < drain-50*time.Millisecond {
				t.Fatalf("abort text after %v, want after the %v drain", el, drain)
			}
			if st := m.State(); st != "Idle" {
				t.Fatalf("state after the drain = %q, want Idle", st)
			}
		})
	}
}

func TestFakeHaltDuringAbortDrain(t *testing.T) {
	const drain = 500 * time.Millisecond
	// Each firmware's own order: stock runs ON_HALT, whose re-entered abort
	// prints first, before the halt text (FW/.../SerialConsole.cpp:349-357,
	// FW/.../Player.cpp:104-111,519-523; protocol.md:319); CFW prints the
	// halt text, then on_halt's `Suspend cleared`, then the drain returns
	// (22/.../SerialConsole.cpp:243-254, 22/.../Player.cpp:152-159,805-806).
	want := map[Firmware][]string{
		Stock108:     {"Aborted by halt\n", "ALARM: Abort during cycle\r\n", "Aborted by halt\n"},
		Community220: {"ERROR: Abort during cycle\r\n", "Suspend cleared\n", "Aborted by halt\n"},
	}
	for _, fw := range firmwares {
		t.Run(fw.name, func(t *testing.T) {
			m, h := newMachine(t, Options{Firmware: fw.fw, AbortDrain: drain})
			m.StartJob("/sd/gcodes/a.nc")
			start := time.Now()
			h.cmd("abort")
			waitState(t, m, "Wait", quickReply)
			h.rt(0x18)
			for _, text := range want[fw.fw] {
				h.expect(frame.TypeText, text)
			}
			time.Sleep(drain - time.Since(start))
			h.expectSilence()
			if s := m.State(); s != "Alarm" {
				t.Fatalf("state after the halted drain = %q, want Alarm", s)
			}
		})
	}
}

func TestFakeLimitWhilePlayingAbortsJob(t *testing.T) {
	// The limit text comes first, then Player::on_halt aborts the job
	// (FW/.../Endstops.cpp:594-605, FW/.../Player.cpp:104-111,519-523;
	// 22/.../Endstops.cpp:600-608, 22/.../Player.cpp:144-150,777-781).
	for _, fw := range firmwares {
		t.Run(fw.name, func(t *testing.T) {
			m, h := newMachine(t, Options{Firmware: fw.fw})
			m.StartJob("/sd/gcodes/a.nc")
			m.TripLimit('X')
			prefix := map[Firmware]string{Stock108: "ALARM", Community220: "ERROR"}[fw.fw]
			h.expect(frame.TypeText, prefix+": Hard limit +X\n")
			h.expect(frame.TypeText, "Aborted by halt\n")
			p := progress(h.status())
			if isEnded := map[Firmware]bool{Stock108: p == nil, Community220: len(p) == 5 && p[3] == "0"}[fw.fw]; !isEnded {
				t.Fatalf("P: after the limit hit = %v, want the job ended", p)
			}
		})
	}
}

func TestFakeHaltWhilePlayingAbortsJob(t *testing.T) {
	// Each firmware's own order: stock runs ON_HALT, which aborts the job,
	// before it prints the halt text (FW/.../SerialConsole.cpp:349-357,
	// FW/.../Player.cpp:104-111); CFW prints first
	// (22/.../SerialConsole.cpp:243-254, 22/.../Player.cpp:144-150,777-781).
	want := map[Firmware][]string{
		Stock108:     {"Aborted by halt\n", "ALARM: Abort during cycle\r\n"},
		Community220: {"ERROR: Abort during cycle\r\n", "Aborted by halt\n"},
	}
	for _, fw := range firmwares {
		t.Run(fw.name, func(t *testing.T) {
			m, h := newMachine(t, Options{Firmware: fw.fw})
			m.StartJob("/sd/gcodes/a.nc")
			h.rt(0x18)
			for _, text := range want[fw.fw] {
				h.expect(frame.TypeText, text)
			}
			h.expectSilence()
		})
	}
}

func TestFakeStockHaltEndsHold(t *testing.T) {
	m, h := newMachine(t, Options{RealisticRx: true})
	m.HoldConsole(time.Hour)
	h.rt(0x18)
	h.expect(frame.TypeText, "ALARM: Abort during cycle\r\n")
	start := time.Now()
	h.cmd("version")
	h.expect(frame.TypeText, "version = 1.0.8\n")
	if el := time.Since(start); el > quickReply {
		t.Fatalf("line after the halt ran after %v, want within %v", el, quickReply)
	}
}

func TestFakeStockAlreadySuspended(t *testing.T) {
	m, h := newMachine(t, Options{})
	m.StartJob("/sd/gcodes/a.nc")
	h.cmd("suspend")
	h.expect(frame.TypeText, "Suspending , waiting for queue to empty...\n")
	h.cmd("suspend")
	h.expect(frame.TypeText, "Already suspended!\n")
}

func TestFakeAbortOfSuspendedJobSkipsDrain(t *testing.T) {
	for _, fw := range firmwares {
		t.Run(fw.name, func(t *testing.T) {
			m, h := newMachine(t, Options{Firmware: fw.fw, AbortDrain: time.Hour})
			m.StartJob("/sd/gcodes/a.nc")
			m.SetState("Pause")
			h.cmd("abort")
			h.expect(frame.TypeText, "Aborted playing or paused file. \r\n")
		})
	}
}

func TestFakeJogUsageAndAxisRange(t *testing.T) {
	for _, fw := range firmwares {
		t.Run(fw.name, func(t *testing.T) {
			_, h := newMachine(t, Options{Firmware: fw.fw})
			h.cmd("$J")
			f := h.next()
			if f.Type != frame.TypeText || !strings.HasPrefix(string(f.Payload), "usage: $J ") {
				t.Fatalf("got %02X %q, want the $J usage", f.Type, f.Payload)
			}
			h.cmd("$J C1")
			h.expect(frame.TypeText, "error:axis out of range C\n")
		})
	}
}

func TestFakeStatusDelay(t *testing.T) {
	const delay = 300 * time.Millisecond
	_, h := newMachine(t, Options{StatusDelay: delay})
	// Taken after New, which starts the delay, so the second `?` is past it.
	start := time.Now()
	h.rt('?')
	h.expectSilence()
	time.Sleep(delay + 20*time.Millisecond - time.Since(start))
	h.rt('?')
	h.expect(frame.TypeStatus, idleStatus)
}

func TestFakeSuspendWithoutJob(t *testing.T) {
	for _, fw := range firmwares {
		t.Run(fw.name, func(t *testing.T) {
			_, h := newMachine(t, Options{Firmware: fw.fw})
			h.cmd("suspend")
			h.expect(frame.TypeText, "Can not suspend when not playing file!\n")
		})
	}
}

func TestFakeStockRejectsCFWOnlyLines(t *testing.T) {
	_, h := newMachine(t, Options{})
	h.cmd("$J -c X1")
	h.expect(frame.TypeText, "error:bad axis -\n")
	h.cmd("$F S100")
	h.expect(frame.TypeText, "error:Invalid statement\n")
}

// decompressPoll and decompressTime give a decompression of a few progress
// texts.
const (
	decompressPoll = 100 * time.Millisecond
	decompressTime = 450 * time.Millisecond
)

func TestFakeDecompressServesIdleOnlyAtProgress(t *testing.T) {
	m, h := newMachine(t, Options{RetryIdle: time.Minute, DecompressTime: decompressTime, DecompressPoll: decompressPoll})
	data := testData(200)
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload /sd/gcodes/x.nc.lz\n")})
	h.send(frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(md5Hex(data))})
	h.expect(frame.TypeFileView, "ok\r\n")
	h.uploadAfterView(data, 128)
	sent := time.Now()
	h.rt('?')
	h.cmd("version")
	h.rt(0x18)
	// The idle loop runs, answering `?` and taking the halt, only where
	// decompress prints its progress.
	h.expect(frame.TypeStatus, idleStatus)
	if d := time.Since(sent); d < decompressPoll/2 {
		t.Fatalf("status answered %v after the `?`, want at the next progress text", d)
	}
	h.expect(frame.TypeText, "ALARM: Abort during cycle\r\n")
	progress := 0
	for {
		f := h.next()
		if f.Type == frame.TypeText && strings.HasPrefix(string(f.Payload), "#Info: decompart = ") {
			progress++
			continue
		}
		if string(f.Payload) != "Info: upload success: /sd/gcodes/x.nc.\r\n" {
			t.Fatalf("got %02X %q, want progress or the success text", f.Type, f.Payload)
		}
		break
	}
	if progress < 3 {
		t.Fatalf("%d progress texts, want one per poll and one at the end", progress)
	}
	if d := time.Since(sent); d < decompressTime-decompressPoll {
		t.Fatalf("success text %v after the B4, want after the decompression", d)
	}
	// The line waited in the console ring and runs after decompression.
	h.expect(frame.TypeText, "version = 1.0.8\n")
	if got, ok := m.File("/sd/gcodes/x.nc"); !ok || !bytes.Equal(got, data) {
		t.Fatalf("stored file = %d bytes (ok=%v), want the 200 uploaded bytes", len(got), ok)
	}
}

func TestFakeDecompressLzInsidePath(t *testing.T) {
	m, h := newMachine(t, Options{RetryIdle: time.Minute})
	data := testData(10)
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload /sd/gcodes/a.lz.nc\n")})
	h.send(frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(md5Hex(data))})
	h.expect(frame.TypeFileView, "ok\r\n")
	h.uploadAfterView(data, 128)
	h.expect(frame.TypeText, "#Info: decompart = 1\r\n")
	h.expect(frame.TypeText, "Info: upload success: /sd/gcodes/a.\r\n")
	if _, ok := m.File("/sd/gcodes/a"); !ok {
		t.Fatal("file not stored under the path cut at .lz")
	}
}

func TestFakeStockDecompressFailure(t *testing.T) {
	m, h := newMachine(t, Options{RetryIdle: time.Minute, DecompressFail: true})
	data := testData(10)
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload /sd/gcodes/a.nc.lz\n")})
	h.send(frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(md5Hex(data))})
	h.expect(frame.TypeFileView, "ok\r\n")
	h.uploadAfterView(data, 128)
	h.expect(frame.TypeText, "Error: decompress file sum check error.")
	start := time.Now()
	h.cmd("version")
	// The upload error path's delay pumps the idle loop.
	h.rt('?')
	h.expect(frame.TypeStatus, idleStatus)
	h.expect(frame.TypeText, "error: error in decompressing file!\r\n")
	if el := time.Since(start); el < decompressFailDelay-50*time.Millisecond {
		t.Fatalf("failure text after %v, want after the firmware's %v delay", el, decompressFailDelay)
	}
	h.expect(frame.TypeText, "version = 1.0.8\n")
	if _, ok := m.File("/sd/gcodes/a.nc"); ok {
		t.Fatal("file stored after a failed decompression")
	}
}
