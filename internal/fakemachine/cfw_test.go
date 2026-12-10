package fakemachine

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

const cfwIdleStatus = "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|R:0.0000|G:0|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1,0|W:0.00|C:2,0,0,1|PWM:0.000>\n"

// quickReply bounds replies that must not wait behind a blocking step.
const quickReply = 50 * time.Millisecond

func cfwOptions() Options { return Options{Firmware: Community220} }

// status asks for an 81 and returns its payload.
func (h *host) status() string {
	h.t.Helper()
	h.rt('?')
	f := h.next()
	if f.Type != frame.TypeStatus {
		h.t.Fatalf("got %02X %q, want an 81 status", f.Type, f.Payload)
	}
	return string(f.Payload)
}

// nextOfType skips other frames until one of typ arrives.
func (h *host) nextOfType(typ byte) frame.Frame {
	h.t.Helper()
	for {
		if f := h.next(); f.Type == typ {
			return f
		}
	}
}

// expectNoStatusFor fails if an 81 arrives within d.
func (h *host) expectNoStatusFor(d time.Duration) {
	h.t.Helper()
	deadline := time.After(d)
	for {
		select {
		case f := <-h.frames:
			if f.Type == frame.TypeStatus {
				h.t.Fatalf("unexpected 81 %q", f.Payload)
			}
		case <-deadline:
			return
		}
	}
}

// progress returns the values of a status's P: field, or nil without one.
func progress(status string) []string {
	_, rest, ok := strings.Cut(status, "|P:")
	if !ok {
		return nil
	}
	v, _, _ := strings.Cut(rest, "|")
	return strings.Split(v, ",")
}

func waitState(t *testing.T, m *Machine, want string, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for m.State() != want {
		if time.Now().After(deadline) {
			t.Fatalf("state = %q after %v, want %q", m.State(), within, want)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestFakeCFWStatusFields(t *testing.T) {
	m, h := newMachine(t, cfwOptions())
	if s := h.status(); s != cfwIdleStatus || !strings.Contains(s, "|G:0") {
		t.Fatalf("idle status = %q, want %q", s, cfwIdleStatus)
	}
	m.StartJob("/sd/gcodes/a.nc")
	if p := progress(h.status()); len(p) != 5 || p[3] != "1" {
		t.Fatalf("P: while playing = %v, want 5 values with is_playing 1", p)
	}
	h.cmd("abort")
	h.expect(frame.TypeText, "Aborted playing or paused file. \r\n")
	if p := progress(h.status()); len(p) != 5 || p[3] != "0" {
		t.Fatalf("P: after abort = %v, want 5 values with is_playing 0", p)
	}

	sm, sh := newMachine(t, Options{})
	sm.StartJob("/sd/gcodes/a.nc")
	sh.cmd("abort")
	sh.expect(frame.TypeText, "Aborted playing or paused file. \r\n")
	if s := sh.status(); strings.Contains(s, "|G:") || strings.Contains(s, "|P:") {
		t.Fatalf("stock status after abort = %q, want no G: and no P:", s)
	}
}

func TestFakeCFWDoesNotSplitA2(t *testing.T) {
	_, h := newMachine(t, cfwOptions())
	h.cmd("$J X1 F100\necho gw3")
	h.expect(frame.TypeText, "error:bad axis G\n")
	h.expectSilence()

	_, sh := newMachine(t, Options{})
	sh.cmd("$J X1 F100\necho gw3")
	sh.expect(frame.TypeText, "echo: gw3\r\n")
}

func TestFakeCFWHeldA2FreezesStatus(t *testing.T) {
	opts := cfwOptions()
	opts.Script = map[string]Reply{"G4 S1": {Delay: 500 * time.Millisecond, Frames: []frame.Frame{frame.Text("ok\r\n")}}}
	m, h := newMachine(t, opts)
	h.cmd("G4 S1")
	h.cmd("version")
	h.rt('?')
	h.expectNoStatusFor(300 * time.Millisecond)
	h.nextOfType(frame.TypeStatus)
	want := []Freeze{{Cause: "version", A1: 1}}
	if got := m.Freezes(); len(got) != 1 || got[0] != want[0] {
		t.Fatalf("Freezes() = %v, want %v", got, want)
	}
	if n := m.FrozenA1(); n != 1 {
		t.Fatalf("FrozenA1() = %d, want 1", n)
	}

	m2, h2 := newMachine(t, opts)
	h2.cmd("G4 S1")
	start := time.Now()
	h2.status()
	if el := time.Since(start); el > quickReply {
		t.Fatalf("status during the dwell took %v, want within %v", el, quickReply)
	}
	if got := m2.Freezes(); len(got) != 0 {
		t.Fatalf("Freezes() = %v with no line behind the dwell, want none", got)
	}
}

func TestFakeCFWBufferedLineBlocksAtPlay(t *testing.T) {
	const m495 = time.Second
	opts := cfwOptions()
	opts.Script = map[string]Reply{"M495 X0Y0P1": {Delay: m495}}
	m, h := newMachine(t, opts)
	h.cmd("buffer M495 X0Y0P1")
	h.expect(frame.TypeText, "Command buffered: M495 X0Y0P1\r\n")
	start := time.Now()
	h.cmd("play /sd/gcodes/a.nc")
	h.expect(frame.TypeText, "Playing /sd/gcodes/a.nc\r\n")
	h.expect(frame.TypeText, "M495 X0Y0P1\r\n")
	time.Sleep(10 * time.Millisecond)
	h.cmd("version")
	h.rt('?')
	h.expect(frame.TypeText, "version = 2.2.0c\n")
	h.nextOfType(frame.TypeStatus)
	if el := time.Since(start); el < m495 {
		t.Fatalf("status answered after %v, before the %v buffered M495 ended", el, m495)
	}
	if got := m.Freezes(); len(got) == 0 || got[0].Cause != "version" {
		t.Fatalf("Freezes() = %v, want the first caused by version", got)
	}

	_, h2 := newMachine(t, opts)
	h2.cmd("buffer M495 X0Y0P1")
	h2.expect(frame.TypeText, "Command buffered: M495 X0Y0P1\r\n")
	h2.cmd("play /sd/gcodes/a.nc")
	h2.expect(frame.TypeText, "Playing /sd/gcodes/a.nc\r\n")
	h2.expect(frame.TypeText, "M495 X0Y0P1\r\n")
	start = time.Now()
	h2.status()
	if el := time.Since(start); el > quickReply {
		t.Fatalf("status during the M495 took %v, want within %v", el, quickReply)
	}
}

func TestFakeCFWFeedBlockHoldsLines(t *testing.T) {
	const feed = 500 * time.Millisecond
	opts := cfwOptions()
	opts.FeedBlock = feed
	m, h := newMachine(t, opts)
	m.StartJob("/sd/gcodes/a.nc")
	start := time.Now()
	h.status()
	if el := time.Since(start); el > quickReply {
		t.Fatalf("status while playing took %v, want within %v", el, quickReply)
	}
	start = time.Now()
	h.cmd("$F S120")
	h.rt('?')
	h.nextOfType(frame.TypeStatus)
	if el := time.Since(start); el < feed-100*time.Millisecond {
		t.Fatalf("status behind $F answered after %v, want at least %v", el, feed-100*time.Millisecond)
	}
	if got := m.Freezes(); len(got) != 1 || got[0].Cause != "$F S120" {
		t.Fatalf("Freezes() = %v, want one caused by $F S120", got)
	}
}

// rawRead collects everything the fake writes for d, framed or not.
func rawRead(t *testing.T, port io.Reader, d time.Duration) []byte {
	t.Helper()
	got := make(chan []byte, 1)
	go func() {
		var all []byte
		buf := make([]byte, 4096)
		for {
			n, err := port.Read(buf)
			all = append(all, buf[:n]...)
			if err != nil {
				got <- all
				return
			}
		}
	}()
	time.Sleep(d)
	return <-got
}

func TestFakeCFWCatChunksAnswerStatus(t *testing.T) {
	data := bytes.Repeat([]byte("G1 X1.000 Y2.000\n"), 1000/len("G1 X1.000 Y2.000\n")+1)[:1000]
	data[len(data)-1] = '\n'
	opts := cfwOptions()
	opts.Files = map[string][]byte{"/sd/a.nc": data}
	m := New(opts)
	t.Cleanup(m.Close)
	port := m.Port()
	go func() {
		time.Sleep(300 * time.Millisecond)
		m.Unplug()
	}()
	write := func(f frame.Frame) {
		if _, err := port.Write(frame.Encode(f)); err != nil {
			t.Errorf("write: %v", err)
		}
	}
	go func() {
		write(frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte("cat /sd/a.nc")})
		write(frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{'?'}})
	}()
	out := rawRead(t, port, 0)
	status := frame.Encode(frame.Frame{Type: frame.TypeStatus, Payload: []byte(cfwIdleStatus)})
	i := bytes.Index(out, status)
	if i < 0 {
		t.Fatalf("no status in the cat output %q", out)
	}
	// The chunks are written raw, like the firmware's puts (22/.../SerialConsole.cpp:295-302).
	if i < catChunkLen || i >= len(data) {
		t.Fatalf("status at byte %d, want between two %d-byte chunks of the %d-byte file", i, catChunkLen, len(data))
	}
	if rest := append(bytes.Clone(out[:i]), out[i+len(status):]...); !bytes.Equal(rest, data) {
		t.Fatalf("cat output without the status = %q, want the file", rest)
	}
}

func TestFakeCFWStarDiagnose(t *testing.T) {
	m, h := newMachine(t, cfwOptions())
	h.rt('*')
	h.expect(frame.TypeDiag, defaultDiagnose)
	if got := h.diagnose(); got != defaultDiagnose {
		t.Fatalf("A2 diagnose = %q, want %q", got, defaultDiagnose)
	}
	m.HoldConsole(time.Hour)
	start := time.Now()
	h.rt('*')
	h.expect(frame.TypeDiag, defaultDiagnose)
	if el := time.Since(start); el > quickReply {
		t.Fatalf("* during a hold answered after %v, want within %v", el, quickReply)
	}

	_, sh := newMachine(t, Options{})
	sh.rt('*')
	sh.expectSilence()
}

// startUpload sends an upload B0 and its MD5 and waits for the B2.
func (h *host) startUpload(path string) {
	h.t.Helper()
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload " + path + "\n")})
	h.send(frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(md5Hex([]byte("G0")))})
	h.expect(frame.TypeFileView, "ok\r\n")
}

func TestFakeCFWBlackoutAfterCancel(t *testing.T) {
	const blackout = 400 * time.Millisecond
	opts := cfwOptions()
	opts.RetryIdle = time.Minute
	opts.Blackout = blackout
	m, h := newMachine(t, opts)
	h.startUpload("/sd/gcodes/a.nc")
	h.send(frame.Frame{Type: frame.TypeFileCancel})
	start := time.Now()
	time.Sleep(100 * time.Millisecond)
	h.rt('?')
	h.expect(frame.TypeText, "Info: Upload canceled by Controller!\r\n")
	if el := time.Since(start); el < blackout {
		t.Fatalf("closing text after %v, before the %v blackout ended", el, blackout)
	}
	if got := m.DroppedA1(); string(got) != "?" {
		t.Fatalf("DroppedA1() = %q, want the ? sent in the blackout", got)
	}
	if s := h.status(); s != cfwIdleStatus {
		t.Fatalf("status after the closing text = %q", s)
	}

	_, sh := newMachine(t, Options{RetryIdle: time.Minute})
	sh.startUpload("/sd/gcodes/a.nc")
	sh.send(frame.Frame{Type: frame.TypeFileCancel})
	time.Sleep(100 * time.Millisecond)
	sh.rt('?')
	sh.expect(frame.TypeStatus, idleStatus)
	sh.expect(frame.TypeText, "error: upload canceled\r\n")
}

func TestFakeCFWDecompressFailure(t *testing.T) {
	const blackout = 400 * time.Millisecond
	opts := cfwOptions()
	opts.RetryIdle = time.Minute
	opts.Blackout = blackout
	opts.DecompressFail = true
	m, h := newMachine(t, opts)
	h.startUpload("/sd/gcodes/a.nc.lz")
	h.uploadAfterView([]byte("G0"), 128)
	h.expect(frame.TypeText, "Error: decompress file sum check error.")
	start := time.Now()
	time.Sleep(100 * time.Millisecond)
	h.rt('?')
	h.expect(frame.TypeText, "error: error in decompressing file!\r\n")
	if el := time.Since(start); el < blackout-50*time.Millisecond {
		t.Fatalf("closing text after %v, before the %v blackout ended", el, blackout)
	}
	if got := m.DroppedA1(); string(got) != "?" {
		t.Fatalf("DroppedA1() = %q, want the ? sent in the blackout", got)
	}
	for _, p := range []string{"/sd/gcodes/a.nc", "/sd/gcodes/a.nc.lz"} {
		if _, ok := m.File(p); ok {
			t.Fatalf("%s stored after a failed decompression", p)
		}
	}
}

func TestFakeCFWBusyTextBeforeBlackout(t *testing.T) {
	opts := cfwOptions()
	opts.Blackout = 400 * time.Millisecond
	m, h := newMachine(t, opts)
	m.SetFile("/sd/config.txt", []byte("cfg"))
	m.SetState("Run")
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("download /sd/config.txt\n")})
	h.expect(frame.TypeFileCancel, "ok\r\n\x00")
	h.expect(frame.TypeText, "error: Machine is busy.\r\n")
	time.Sleep(100 * time.Millisecond)
	h.rt('?')
	h.expectSilence()
	if got := m.DroppedA1(); string(got) != "?" {
		t.Fatalf("DroppedA1() = %q, want the ? sent after the busy text", got)
	}
}

func TestFakeCFWContinuousJogKeepalive(t *testing.T) {
	m, h := newMachine(t, cfwOptions())
	h.cmd("$J -c X1 F1000")
	waitState(t, m, "Run", time.Second)
	for range 6 {
		time.Sleep(100 * time.Millisecond)
		h.rt(0x1A)
	}
	h.rt(0x19)
	h.expect(frame.TypeText, "^Y\n")
	if how, ok := m.LastJogEnd(); !ok || how != "stop" {
		t.Fatalf("LastJogEnd() = %q, %v, want stop", how, ok)
	}
	if s := m.State(); s != "Idle" {
		t.Fatalf("state after the jog = %q, want Idle", s)
	}

	start := time.Now()
	h.cmd("$J -c X1 F1000")
	h.expect(frame.TypeText, "^Y\n")
	if el := time.Since(start); el > defaultJogKeepAlive+100*time.Millisecond {
		t.Fatalf("jog without keepalive ended after %v, want within %v", el, defaultJogKeepAlive+100*time.Millisecond)
	}
	if how, _ := m.LastJogEnd(); how != "keepalive" {
		t.Fatalf("LastJogEnd() = %q, want keepalive", how)
	}
	if n := m.Jogs(); n != 2 {
		t.Fatalf("Jogs() = %d, want 2", n)
	}
}

func TestFakeCFWStopBeforeJog(t *testing.T) {
	m, h := newMachine(t, cfwOptions())
	h.rt(0x19)
	h.cmd("$J -c X1")
	h.expect(frame.TypeText, "ok\n")
	if how, _ := m.LastJogEnd(); how != "skipped" {
		t.Fatalf("LastJogEnd() = %q, want skipped", how)
	}
	if n := m.Jogs(); n != 0 {
		t.Fatalf("Jogs() = %d after a skipped jog, want 0", n)
	}

	h.rt(0x19)
	time.Sleep(600 * time.Millisecond)
	h.cmd("$J -c X1")
	h.expect(frame.TypeText, "Stop request timeout\n")
	waitState(t, m, "Run", time.Second)
	if n := m.Jogs(); n != 1 {
		t.Fatalf("Jogs() = %d after the stop request timed out, want 1", n)
	}
	h.rt(0x19)
	h.expect(frame.TypeText, "^Y\n")
}

func TestFakeCFWHaltText(t *testing.T) {
	m, h := newMachine(t, cfwOptions())
	h.rt(0x18)
	h.expect(frame.TypeText, "ERROR: Abort during cycle\r\n")
	if s := m.State(); s != "Alarm" {
		t.Fatalf("state = %q after halt, want Alarm", s)
	}
}

func TestFakeCFWUploadSuccessKeepsNewline(t *testing.T) {
	opts := cfwOptions()
	opts.RetryIdle = time.Minute
	m, h := newMachine(t, opts)
	data := testData(200)
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload /sd/gcodes/a.nc\n")})
	h.send(frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(md5Hex(data))})
	h.expect(frame.TypeFileView, "ok\r\n")
	h.uploadAfterView(data, 128)
	h.expect(frame.TypeText, "Info: upload success: /sd/gcodes/a.nc\n.\r\n")
	if got, ok := m.File("/sd/gcodes/a.nc"); !ok || !bytes.Equal(got, data) {
		t.Fatalf("stored file = %d bytes (ok=%v), want the 200 uploaded bytes", len(got), ok)
	}
}

func TestFakeCFW23StatusFields(t *testing.T) {
	const idle = "<Idle|MPos:0.0000,0.0000,0.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|R:0.0000|G:0|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0,0|T:1,0.000,-1,0|W:0.00|C:2,0,0,1>\n"
	m, h := newMachine(t, Options{Firmware: Community230})
	if s := h.status(); s != idle {
		t.Fatalf("idle status = %q, want %q", s, idle)
	}
	m.StartJob("/sd/gcodes/a.nc")
	s := h.status()
	if p := progress(s); len(p) != 5 || p[3] != "1" || strings.Contains(s, "PWM:") {
		t.Fatalf("status while playing = %q, want P: with is_playing 1 and no PWM:", s)
	}
	h.cmd("version")
	h.expect(frame.TypeText, "version = 2.3.0c\n")
}

func TestFakeCFW23DownloadIgnoresInputWhileHashing(t *testing.T) {
	const hashTime = 300 * time.Millisecond
	data := testData(300)
	_, h := newMachine(t, Options{Firmware: Community230, MD5HashTime: hashTime, Files: map[string][]byte{"/sd/a.nc": data}})
	start := time.Now()
	h.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("download /sd/a.nc\n")})
	// A B5 during the hash would cancel the download if the firmware read it.
	h.send(frame.Frame{Type: frame.TypeFileCancel})
	h.expect(frame.TypeFileMD5, md5Hex(data))
	if waited := time.Since(start); waited < hashTime {
		t.Fatalf("B1 after %v, want no earlier than the %v hash", waited, hashTime)
	}
	h.send(frame.Frame{Type: frame.TypeFileView})
	h.expect(frame.TypeFileView, string(viewPayload(3, 128)))

	_, h22 := newMachine(t, Options{Firmware: Community220, MD5HashTime: hashTime, Files: map[string][]byte{"/sd/a.nc": data}})
	start = time.Now()
	h22.send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("download /sd/a.nc\n")})
	h22.expect(frame.TypeFileMD5, md5Hex(data))
	if waited := time.Since(start); waited >= hashTime {
		t.Fatalf("2.2.0c sent B1 after %v; it hashes nothing before B1", waited)
	}
}

func TestFakeCFWStopJobKeepsLastProgress(t *testing.T) {
	m, h := newMachine(t, cfwOptions())
	m.StartJob("/sd/gcodes/a.nc")
	m.StopJob()
	s := h.status()
	if p := progress(s); !strings.HasPrefix(s, "<Idle|") || len(p) != 5 || p[3] != "0" {
		t.Fatalf("status after StopJob = %q, want Idle with is_playing 0", s)
	}
}

func TestFakeReflashSilenceThenNewFirmware(t *testing.T) {
	const silence = 300 * time.Millisecond
	m, h := newMachine(t, Options{})
	start := time.Now()
	m.Reflash(Community220, silence)
	h.rt('?')
	h.expectSilence()
	time.Sleep(silence - time.Since(start))
	if s := h.status(); s != cfwIdleStatus {
		t.Fatalf("status after the reflash = %q, want the CFW idle status", s)
	}
	h.cmd("version")
	h.expect(frame.TypeText, "version = 2.2.0c\n")
}

func TestFakeInjectStatusBadCRC(t *testing.T) {
	m := New(Options{})
	t.Cleanup(m.Close)
	port := m.Port()
	go func() {
		m.InjectStatus([]byte("<Idle|x>\n"), true)
		m.InjectStatus([]byte("<Idle|y>\n"), false)
		time.Sleep(50 * time.Millisecond)
		m.Unplug()
	}()
	out := rawRead(t, port, 0)
	var got []string
	for _, it := range frame.NewScanner(frame.MaxClientLen, true).Feed(out) {
		if it.Frame != nil {
			got = append(got, string(it.Frame.Payload))
		}
	}
	if len(got) != 1 || got[0] != "<Idle|y>\n" {
		t.Fatalf("CRC-checked frames = %q, want only the good one", got)
	}
	if !bytes.Contains(out, []byte("<Idle|x>\n")) {
		t.Fatal("the bad-CRC frame was not written")
	}
}

func TestFakeRecordsTakeoverRequests(t *testing.T) {
	m, h := newMachine(t, cfwOptions())
	h.cmd("baud 921600")
	h.expect(frame.TypeText, "ok\n")
	h.cmd("M485.1")
	h.expect(frame.TypeText, "setting to smoothie communication protocol\n")
	h.expect(frame.TypeText, "ok\r\n")
	if got := m.Requests(); len(got) != 2 || got[0] != "baud 921600" || got[1] != "M485.1" {
		t.Fatalf("Requests() = %q", got)
	}
}

func TestFakeCFWHaltDuringSuspendDrain(t *testing.T) {
	// on_halt aborts the still-playing job first, then the suspend's drain
	// returns (22/.../Player.cpp:148-149,805-806,1328-1329).
	opts := cfwOptions()
	opts.AbortDrain = time.Second
	m, h := newMachine(t, opts)
	m.StartJob("/sd/gcodes/a.nc")
	h.cmd("suspend")
	h.expect(frame.TypeText, "Suspending , waiting for queue to empty...\n")
	waitState(t, m, "Wait", quickReply)
	h.rt(0x18)
	h.expect(frame.TypeText, "ERROR: Abort during cycle\r\n")
	h.expect(frame.TypeText, "Aborted by halt\n")
	h.expect(frame.TypeText, "Suspend aborted by halt\n")
	if s := m.State(); s != "Alarm" {
		t.Fatalf("state = %q, want Alarm", s)
	}
}

func TestFakeCFWHaltEndsDwellAndHold(t *testing.T) {
	cases := []struct {
		name  string
		block func(m *Machine, h *host)
	}{
		{"dwell", func(_ *Machine, h *host) { h.cmd("G4 S1") }},
		{"hold", func(m *Machine, _ *host) { m.HoldConsole(time.Hour) }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			opts := cfwOptions()
			opts.Script = map[string]Reply{"G4 S1": {Delay: time.Second, Frames: []frame.Frame{frame.Text("ok\r\n")}}}
			m, h := newMachine(t, opts)
			c.block(m, h)
			time.Sleep(200 * time.Millisecond)
			// The halt is decoded because no line is held yet; once it
			// returns the dwell, a line runs at once.
			h.rt(0x18)
			h.expect(frame.TypeText, "ERROR: Abort during cycle\r\n")
			start := time.Now()
			h.cmd("version")
			h.expect(frame.TypeText, "version = 2.2.0c\n")
			if el := time.Since(start); el > quickReply {
				t.Fatalf("line after the halt ran after %v, want within %v", el, quickReply)
			}
			if got := m.Freezes(); len(got) != 0 {
				t.Fatalf("Freezes() = %v, want none after the halt freed the main loop", got)
			}
			h.expectSilence()
		})
	}
}

func TestFakeCFWDecompressKeepsFirstFIFOBytes(t *testing.T) {
	opts := cfwOptions()
	opts.RetryIdle = time.Minute
	opts.DecompressTime = decompressTime
	opts.DecompressPoll = decompressPoll
	m, h := newMachine(t, opts)
	h.startUpload("/sd/gcodes/a.nc.lz")
	h.uploadAfterView([]byte("G0"), 128)
	// 0x18 fills 10 of the 16 FIFO bytes; the `?` behind it is cut short
	// and the line is lost.
	h.rt(0x18)
	h.rt('?')
	h.cmd("version")
	for {
		f := h.next()
		if f.Type == frame.TypeText && strings.HasPrefix(string(f.Payload), "#Info: decompart = ") {
			continue
		}
		if string(f.Payload) != "Info: upload success: /sd/gcodes/a.nc.\r\n" {
			t.Fatalf("got %02X %q during decompression, want only progress and the success text", f.Type, f.Payload)
		}
		break
	}
	h.expect(frame.TypeText, "ERROR: Abort during cycle\r\n")
	h.expectSilence()
	if s := m.State(); s != "Alarm" {
		t.Fatalf("state = %q, want Alarm from the 0x18 kept in the FIFO", s)
	}
	for _, f := range m.Received() {
		if f.Type == frame.TypeCtrlMulti || (f.Type == frame.TypeCtrlSingle && f.Payload[0] == '?') {
			t.Fatalf("fake received %02X %q, which the FIFO lost", f.Type, f.Payload)
		}
	}
}

func TestFakeCFW23AbortStopsWithoutWait(t *testing.T) {
	const (
		stop  = 200 * time.Millisecond
		dwell = 400 * time.Millisecond
	)
	m, h := newMachine(t, Options{Firmware: Community230, AbortDrain: stop, AbortDwell: dwell})
	m.StartJob("/sd/gcodes/a.nc")
	start := time.Now()
	h.cmd("abort")
	s := h.status()
	if p := progress(s); len(p) != 5 || p[3] != "0" || strings.HasPrefix(s, "<Wait") {
		t.Fatalf("status after the abort = %q, want is_playing 0 and no Wait", s)
	}
	h.cmd("abort")
	h.expect(frame.TypeText, "Abort already pending\r\n")
	// The M5 dwell blocks the main loop: a line decoded then is held.
	time.Sleep(time.Until(start.Add(stop + dwell/2)))
	h.cmd("version")
	h.expect(frame.TypeText, abortedText)
	if el := time.Since(start); el < stop+dwell-quickReply {
		t.Fatalf("abort text after %v, want after the %v stop and the %v dwell", el, stop, dwell)
	}
	h.expect(frame.TypeText, "version = 2.3.0c\n")
	if f := m.Freezes(); len(f) != 1 || f[0].Cause != "version" {
		t.Fatalf("freezes %+v, want version held by the dwell", f)
	}
	h.cmd("abort")
	h.expect(frame.TypeText, "Not currently playing\r\n")
	if st := m.State(); st != "Idle" {
		t.Fatalf("state after the abort = %q, want Idle", st)
	}
}

func TestFakeCFW23HaltEndsAbortDwell(t *testing.T) {
	m, h := newMachine(t, Options{Firmware: Community230, AbortDwell: time.Hour})
	m.StartJob("/sd/gcodes/a.nc")
	h.cmd("abort")
	h.expectSilence()
	h.rt(0x18)
	h.expect(frame.TypeText, "ERROR: Abort during cycle\r\n")
	h.expect(frame.TypeText, abortedText)
	h.expectSilence()
	if s := m.State(); s != "Alarm" {
		t.Fatalf("state after the halted dwell = %q, want Alarm", s)
	}
}

func TestFakeCFW22AbortDwellsAfterWait(t *testing.T) {
	const (
		drain = 200 * time.Millisecond
		dwell = 400 * time.Millisecond
	)
	m, h := newMachine(t, Options{Firmware: Community220, AbortDrain: drain, AbortDwell: dwell})
	m.StartJob("/sd/gcodes/a.nc")
	start := time.Now()
	h.cmd("abort")
	waitState(t, m, "Wait", quickReply)
	waitState(t, m, "Idle", drain+quickReply)
	h.expectSilence()
	h.expect(frame.TypeText, abortedText)
	if el := time.Since(start); el < drain+dwell-quickReply {
		t.Fatalf("abort text after %v, want after the %v drain and the %v dwell", el, drain, dwell)
	}
}
