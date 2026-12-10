package server

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/files"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/itest"
	"github.com/V2arK/carvera-gateway/internal/machine"
	"github.com/V2arK/carvera-gateway/internal/status"
)

const (
	// eventually bounds waits for events that must happen; generous so the
	// suite stays deterministic under -race on a loaded machine.
	eventually = 10 * time.Second
	// silence is how long a test watches for something that must not happen.
	silence = 300 * time.Millisecond
	// statusWithin is how fast a client's `?` must be answered from cache.
	statusWithin = 50 * time.Millisecond
	// slowLine is a scripted G-code line the fake answers after slowDelay,
	// holding the transaction queue meanwhile.
	slowLine  = "G1 X1 F1"
	slowDelay = time.Second
)

type harness struct {
	t       *testing.T
	m       *fakemachine.Machine
	link    *machine.Link
	cache   *status.Cache
	config  *files.ConfigCopy
	uploads *files.UploadCopies
	srv     *Server
	ln      *stallListener
	addr    string
}

func newHarness(t *testing.T, opts fakemachine.Options) *harness {
	t.Helper()
	return newHarnessTimeout(t, opts, clientWriteTimeout)
}

// newHarnessTimeout builds a harness whose server gives up on a client
// write after writeTimeout.
func newHarnessTimeout(t *testing.T, opts fakemachine.Options, writeTimeout time.Duration) *harness {
	t.Helper()
	return newHarnessConfig(t, opts, writeTimeout)
}

// newHarnessConfig builds a harness whose link config tune adjusts.
func newHarnessConfig(t *testing.T, opts fakemachine.Options, writeTimeout time.Duration, tune ...func(*machine.Config)) *harness {
	t.Helper()
	if opts.Script == nil {
		opts.Script = map[string]fakemachine.Reply{}
	}
	opts.Script[slowLine] = fakemachine.Reply{Delay: slowDelay, Frames: []frame.Frame{frame.Text("ok\r\n")}}
	h := &harness{t: t, m: fakemachine.New(opts), cache: &status.Cache{}}
	cfg := machine.DefaultConfig()
	cfg.Pace = time.Millisecond
	cfg.Reopen = 100 * time.Millisecond
	for _, f := range tune {
		f(&cfg)
	}
	log := slog.New(slog.DiscardHandler)
	open := func() (io.ReadWriteCloser, error) { return h.m.Port(), nil }
	// The server is the link's sink but needs the link first.
	h.link = machine.New(open, cfg, h.cache, nil, log)
	h.config = files.NewConfigCopy(t.TempDir(), log)
	h.uploads = files.NewUploadCopies(t.TempDir(), machine.DefaultConfig().DecompressQuiet, log)
	h.link.SetTextObserver(h.uploads.NoteText)
	srv := New(h.link, files.NewRelay(h.link, h.config, h.uploads, cfg.FirstMD5Wait, log), h.config, h.uploads, h.cache, cfg, log)
	srv.writeTimeout = writeTimeout
	h.srv = srv
	h.link.SetSink(srv)

	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ln := &stallListener{Listener: inner, accepted: make(chan *stallConn, 64)}
	h.ln = ln
	h.addr = ln.Addr().String()
	ctx, cancel := context.WithCancel(context.Background())
	linkDone := make(chan error, 1)
	serveDone := make(chan error, 1)
	go func() { linkDone <- h.link.Run(ctx) }()
	go func() { serveDone <- srv.Serve(ctx, ln) }()
	t.Cleanup(func() {
		cancel()
		if err := <-serveDone; err != nil {
			t.Errorf("Serve: %v", err)
		}
		<-linkDone
		h.m.Close()
	})
	// Clients' `?` get no reply until the first status is cached.
	h.waitFor("cached status", func() bool {
		_, ok := h.cache.Get(time.Now(), cfg.StatusMaxAge)
		return ok
	})
	return h
}

// stallListener hands the server connections whose writes the test can hold
// back, standing in for a peer that stops reading.
type stallListener struct {
	net.Listener
	accepted chan *stallConn
}

func (l *stallListener) Accept() (net.Conn, error) {
	nc, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	c := &stallConn{Conn: nc, closed: make(chan struct{})}
	l.accepted <- c
	return c, nil
}

// next returns the server side of the next accepted connection.
func (h *harness) next() *stallConn {
	h.t.Helper()
	select {
	case c := <-h.ln.accepted:
		return c
	case <-time.After(eventually):
		h.t.Fatal("no connection accepted")
		return nil
	}
}

type stallConn struct {
	net.Conn
	closeOnce sync.Once
	closed    chan struct{}

	mu       sync.Mutex
	gate     chan struct{}
	deadline time.Time
}

// stall holds back every write until release, the write deadline, or Close.
func (c *stallConn) stall() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gate = make(chan struct{})
}

func (c *stallConn) release() {
	c.mu.Lock()
	defer c.mu.Unlock()
	close(c.gate)
	c.gate = nil
}

func (c *stallConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadline = t
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *stallConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	gate, deadline := c.gate, c.deadline
	c.mu.Unlock()
	if gate != nil {
		var expired <-chan time.Time
		if !deadline.IsZero() {
			t := time.NewTimer(time.Until(deadline))
			defer t.Stop()
			expired = t.C
		}
		select {
		case <-gate:
		case <-c.closed:
			return 0, net.ErrClosed
		case <-expired:
			return 0, os.ErrDeadlineExceeded
		}
	}
	return c.Conn.Write(b)
}

func (c *stallConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// client returns the server's state for a connected client.
func (h *harness) client(id uint64) *client {
	h.srv.mu.RLock()
	defer h.srv.mu.RUnlock()
	return h.srv.clients[id]
}

func (h *harness) waitFor(what string, cond func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(eventually)
	for !cond() {
		if time.Now().After(deadline) {
			h.t.Fatalf("timed out after %v waiting for %s", eventually, what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func (h *harness) received(match func(frame.Frame) bool) int {
	n := 0
	for _, f := range h.m.Received() {
		if match(f) {
			n++
		}
	}
	return n
}

// index returns the position of the first frame the fake received that
// matches, or -1.
func (h *harness) index(match func(frame.Frame) bool) int {
	for i, f := range h.m.Received() {
		if match(f) {
			return i
		}
	}
	return -1
}

// dial connects a client and makes it active with a first valid frame.
func (h *harness) dial() *itest.Client {
	h.t.Helper()
	c := itest.Dial(h.t, h.addr)
	c.Send(a2("version"))
	c.Expect(h.t, textPrefix("version = "), eventually)
	return c
}

func a1(b byte) frame.Frame { return frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{b}} }

func a2(text string) frame.Frame {
	return frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte(text)}
}

func textPrefix(prefix string) func(frame.Frame) bool {
	return func(f frame.Frame) bool {
		return f.Type == frame.TypeText && strings.HasPrefix(string(f.Payload), prefix)
	}
}

func isType(t byte) func(frame.Frame) bool {
	return func(f frame.Frame) bool { return f.Type == t }
}

func isA1(b byte) func(frame.Frame) bool {
	return func(f frame.Frame) bool {
		return f.Type == frame.TypeCtrlSingle && len(f.Payload) == 1 && f.Payload[0] == b
	}
}

func isA2(text string) func(frame.Frame) bool {
	return func(f frame.Frame) bool { return f.Type == frame.TypeCtrlMulti && string(f.Payload) == text }
}

func isListing(f frame.Frame) bool {
	return f.Type == frame.TypeLoadInfo || f.Type == frame.TypeLoadFinish || f.Type == frame.TypeLoadError
}

func TestProbeGetsSilence(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			h.m.Emit(frame.Text("ALARM: Hard limit +X\n"))
			select {
			case <-stop:
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
	}()
	c := itest.Dial(t, h.addr)
	got := c.Probe()
	close(stop)
	wg.Wait()
	if len(got) != 0 {
		t.Fatalf("probe read %d bytes %q, want silence", len(got), got)
	}
	c.NoFrame(t, func(frame.Frame) bool { return true }, silence)

	// The same client hears broadcasts once it has sent a valid frame.
	c.Send(a2("version"))
	c.Expect(t, textPrefix("version = "), eventually)
	h.m.Emit(frame.Text("ALARM: Hard limit +X\n"))
	c.Expect(t, textPrefix("ALARM: Hard limit"), eventually)
}

func TestStatusAnsweredFromCache(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	clients := make([]*itest.Client, 10)
	for i := range clients {
		clients[i] = itest.Dial(t, h.addr)
	}
	isPoll := isA1('?')
	before := h.received(isPoll)
	start := time.Now()
	for time.Since(start) < time.Second {
		for _, c := range clients {
			c.Send(a1('?'))
			f := c.Expect(t, isType(frame.TypeStatus), statusWithin)
			if !strings.HasPrefix(string(f.Payload), "<Idle|") {
				t.Fatalf("status reply %q", f.Payload)
			}
		}
	}
	elapsed := time.Since(start)
	polls := h.received(isPoll) - before
	if limit := int(7 * elapsed.Seconds()); polls > limit {
		t.Fatalf("fake got %d `?` in %v, want at most %d", polls, elapsed, limit)
	}
}

func TestStatusStopsWhenLinkDown(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	c := h.dial()
	c.Send(a1('?'))
	c.Expect(t, isType(frame.TypeStatus), eventually)
	h.m.Unplug()
	time.Sleep(2 * time.Second)
	c.Send(a1('?'))
	c.NoFrame(t, isType(frame.TypeStatus), silence)
}

func TestRepliesNotCrossDelivered(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{"/sd/gcodes/a.nc": []byte("G0X0\n")}})
	a := h.dial()
	b := h.dial()
	for range 50 {
		a.Send(a2("ls -e -s /sd/gcodes"))
		b.Send(a2("version"))
		a.Expect(t, isType(frame.TypeLoadFinish), eventually)
		b.Expect(t, textPrefix("version = "), eventually)
	}
	a.NoFrame(t, textPrefix("version = "), silence)
	b.NoFrame(t, isListing, silence)
}

func TestSplitFrameReassembled(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	c := itest.Dial(t, h.addr)
	c.SendSplit(a2("version"), 3)
	c.Expect(t, textPrefix("version = "), eventually)
}

func TestHaltFromAnyClient(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	a := h.dial()
	b := h.dial()
	// A's long command holds the queue; B's halt must not wait behind it.
	a.Send(a2(slowLine))
	h.waitFor("slow line at the fake", func() bool { return h.received(isA2(slowLine)) == 1 })
	b.Send(a1(0x18))
	sent := time.Now()
	h.waitFor("halt at the fake", func() bool { return h.received(isA1(0x18)) >= 1 })
	if d := time.Since(sent); d >= slowDelay {
		t.Fatalf("halt reached the fake after %v, behind the slow line", d)
	}
	a.Expect(t, textPrefix("ALARM: Abort during cycle"), eventually)
	b.Expect(t, textPrefix("ALARM: Abort during cycle"), eventually)
}

func TestAbortJumpsQueue(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	a := h.dial()
	b := h.dial()
	a.Send(a2(slowLine))
	h.waitFor("slow line at the fake", func() bool { return h.received(isA2(slowLine)) == 1 })
	a.Send(a2("model"))
	b.Send(a2("abort"))
	h.waitFor("abort at the fake", func() bool { return h.received(isA2("abort")) >= 1 })
	h.waitFor("model at the fake", func() bool { return h.received(isA2("model")) == 1 })
	if ab, mo := h.index(isA2("abort")), h.index(isA2("model")); ab > mo {
		t.Fatalf("fake got abort at %d after the queued model at %d", ab, mo)
	}
	a.Expect(t, textPrefix("Not currently playing"), eventually)
	b.Expect(t, textPrefix("Not currently playing"), eventually)
	a.Expect(t, textPrefix("model = "), eventually)
}

func TestLongLineRejected(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	a := h.dial()
	b := h.dial()
	long := "G1" + strings.Repeat("X", 253)
	a.Send(a2(long))
	a.Expect(t, textPrefix("error: line too long"), eventually)
	// version after the long line proves the long line was routed already.
	a.Send(a2("version"))
	a.Expect(t, textPrefix("version = "), eventually)
	if n := h.received(func(f frame.Frame) bool { return strings.Contains(string(f.Payload), long) }); n != 0 {
		t.Fatalf("fake received the long line %d times", n)
	}
	b.NoFrame(t, textPrefix("error: line too long"), silence)
}

func TestUploadDownloadThroughServer(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	c := h.dial()
	r := rand.New(rand.NewPCG(1, 2))
	data := make([]byte, 50000)
	for i := range data {
		data[i] = byte(r.Uint32())
	}
	const path = "/sd/gcodes/t.nc"
	if err := c.Upload(path, data); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	c.Expect(t, textPrefix("Info: upload success"), eventually)
	if got, ok := h.m.File(path); !ok || !bytes.Equal(got, data) {
		t.Fatalf("fake file: %d bytes, present %v; want %d bytes", len(got), ok, len(data))
	}
	got, err := c.Download(path)
	if err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("downloaded %d bytes differ from the %d uploaded", len(got), len(data))
	}
	// The link serves commands again once the transfer released it.
	c.Send(a2("version"))
	c.Expect(t, textPrefix("version = "), eventually)
}

func TestClientDisconnectForgetsQueue(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	a := h.dial()
	b := h.dial()
	a.Send(a2(slowLine))
	h.waitFor("slow line at the fake", func() bool { return h.received(isA2(slowLine)) == 1 })
	a.Send(a2("model"))
	a.Close()
	// The slow line ends after slowDelay; B's line runs next, and A's queued
	// model must be gone by then.
	b.Send(a2("ftype"))
	b.Expect(t, textPrefix("ftype = "), eventually)
	if n := h.received(isA2("model")); n != 0 {
		t.Fatalf("fake received the departed client's queued line %d times", n)
	}
	b.NoFrame(t, textPrefix("ok"), silence)
}

func TestStatusAndHaltDuringTransferWithUnreadFrames(t *testing.T) {
	const path = "/sd/gcodes/big.nc"
	// Each machine packet takes this long, so the relay spends seconds
	// assembling the first client packet and reads no client frames.
	h := newHarness(t, fakemachine.Options{
		Files:       map[string][]byte{path: bytes.Repeat([]byte("G0X0\n"), 2000)},
		PacketDelay: 300 * time.Millisecond,
	})
	c := h.dial()
	c.Send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("download " + path + "\n")})
	c.Expect(t, isType(frame.TypeFileMD5), eventually)
	c.Send(frame.Frame{Type: frame.TypeFileView})
	c.Expect(t, isType(frame.TypeFileView), eventually)
	seq1 := frame.Frame{Type: frame.TypeFileData, Payload: []byte{0, 0, 0, 1}}
	c.Send(seq1)
	h.waitFor("relay waiting on machine packets", func() bool { return h.received(isType(frame.TypeFileData)) >= 1 })
	// Far more than the transfer's inbox holds.
	for range 4 * transferInbox {
		c.Send(seq1)
	}
	c.Send(a1('?'))
	c.Expect(t, isType(frame.TypeStatus), time.Second)
	c.Send(a1(0x18))
	sent := time.Now()
	h.waitFor("halt at the fake", func() bool { return h.received(isA1(0x18)) >= 1 })
	if d := time.Since(sent); d > 2*time.Second {
		t.Fatalf("halt reached the fake after %v", d)
	}
	c.Expect(t, isType(frame.TypeFileCancel), eventually)
}

func TestStalledReaderReleasesTransfer(t *testing.T) {
	const path = "/sd/gcodes/b.nc"
	h := newHarnessTimeout(t, fakemachine.Options{Files: map[string][]byte{path: []byte("G0X0\n")}}, 500*time.Millisecond)
	a := itest.Dial(t, h.addr)
	aConn := h.next()
	b := h.dial()
	h.next()
	a.Send(a2("version"))
	a.Expect(t, textPrefix("version = "), eventually)
	// A stops reading, then starts a download: the relay's first frame to
	// it cannot be written, and the relay holds the machine link meanwhile.
	aConn.stall()
	a.Send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("download " + path + "\n")})
	h.waitFor("transfer session", h.link.SessionActive)
	// Lines are refused while the transfer holds the link, not held for later.
	b.Send(a2("version"))
	b.Expect(t, textPrefix("error: Machine is busy. (transfer running)\r\n"), eventually)
	// Well inside the relay's own 40 s client timeout.
	deadline := time.Now().Add(5 * time.Second)
	for h.link.SessionActive() {
		if time.Now().After(deadline) {
			t.Fatal("stalled client's transfer still holds the link")
		}
		time.Sleep(10 * time.Millisecond)
	}
	b.Send(a2("version"))
	b.Expect(t, textPrefix("version = "), eventually)
}

func TestQueueOverflowKeepsConnection(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	c := itest.Dial(t, h.addr)
	sc := h.next()
	c.Send(a2("version"))
	c.Expect(t, textPrefix("version = "), eventually)
	srvClient := h.client(1)
	sc.stall()
	const bursts = 2 * sendQueue
	for range bursts {
		h.m.Emit(frame.Text("ALARM: Hard limit +X\n"))
	}
	h.waitFor("send queue overflow", func() bool { return srvClient.dropped.Load() > 0 })
	h.waitFor("all broadcasts handled", func() bool {
		return int(srvClient.dropped.Load())+len(srvClient.out) >= bursts-1
	})
	sc.release()
	c.Send(a2("version"))
	c.Expect(t, textPrefix("version = "), eventually)
	// NoFrame also fails if the gateway closed the connection.
	c.NoFrame(t, textPrefix("never sent"), silence)
}

// followUpSettle lets the server set (or not set) the follow-up route after
// the client saw its transfer end; the route itself lasts 5 s.
const followUpSettle = 300 * time.Millisecond

func TestDownloadFollowUpGoesToDownloader(t *testing.T) {
	const path = "/sd/gcodes/f.nc"
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{path: []byte("G0X0\n")}})
	a := h.dial()
	b := h.dial()
	if _, err := a.Download(path); err != nil {
		t.Fatalf("Download: %v", err)
	}
	h.waitFor("session released", func() bool { return !h.link.SessionActive() })
	time.Sleep(followUpSettle)
	h.m.Emit(frame.Text("Info: after download\r\n"))
	a.Expect(t, textPrefix("Info: after download"), eventually)
	b.NoFrame(t, textPrefix("Info: after download"), silence)
}

func TestRefusedUploadGetsNoFollowUp(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	a := h.dial()
	b := h.dial()
	// Another transfer holds the link, so A's upload is refused before the
	// machine sees its B0.
	s, err := h.link.OpenIdle(context.Background(), 999)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := a.Upload("/sd/gcodes/r.nc", []byte("G0X0\n")); err == nil {
		t.Fatal("Upload during another transfer succeeded")
	}
	a.Expect(t, textPrefix("error: Machine is busy. (transfer running)\r\n"), eventually)
	s.Close(false)
	time.Sleep(followUpSettle)
	h.m.Emit(frame.Text("Info: unrelated\r\n"))
	a.Expect(t, textPrefix("Info: unrelated"), eventually)
	b.Expect(t, textPrefix("Info: unrelated"), eventually)
}

const configPath = files.ConfigPath

// configData spans several client packets and many machine packets.
var configData = bytes.Repeat([]byte("sd.config_line 1\n"), 20000/len("sd.config_line 1\n"))

func md5Hex(b []byte) string {
	sum := md5.Sum(b)
	return hex.EncodeToString(sum[:])
}

func (h *harness) rememberConfig(data []byte) {
	h.config.Remember(data, md5Hex(data), h.config.Generation())
	if got, ok := h.config.MD5(); !ok || got != md5Hex(data) {
		h.t.Fatal("config copy not remembered")
	}
}

func (h *harness) hasConfigCopy() bool {
	_, ok := h.config.MD5()
	return ok
}

func configB0() frame.Frame {
	return frame.Frame{Type: frame.TypeFileStart, Payload: []byte("download " + configPath + "\n")}
}

func TestConfigPullDoesNotRefuseFollowingLines(t *testing.T) {
	// Each machine packet takes this long, so the pull lasts over a second.
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{configPath: configData}, PacketDelay: 10 * time.Millisecond})
	c := h.dial()
	c.Send(configB0())
	c.Expect(t, isType(frame.TypeFileMD5), eventually)
	// Community sends its next lines right behind the B5.
	c.Send(frame.Frame{Type: frame.TypeFileCancel})
	c.Send(a2("time"))
	c.Expect(t, textPrefix("time = "), eventually)
	if !h.hasConfigCopy() {
		t.Fatal("the pull remembered nothing")
	}
	if i, j := h.index(isA2("time")), h.index(isType(frame.TypeFileEnd)); i < j {
		t.Fatalf("time reached the fake at %d, before the pull's B4 at %d", i, j)
	}
	c.NoFrame(t, textPrefix("error: Machine is busy."), silence)
	c.NoFrame(t, textPrefix("Info: download success"), silence)
}

func TestConfigCancelWithCopyDoesNotRefuseFollowingLines(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{configPath: configData}})
	h.rememberConfig(configData)
	c := h.dial()
	c.Send(configB0())
	c.Expect(t, isType(frame.TypeFileMD5), eventually)
	// The everyday reconnect: both sides hold the file, and Community sends
	// its next line right behind the B5.
	c.Send(frame.Frame{Type: frame.TypeFileCancel})
	c.Send(a2("time"))
	c.Expect(t, textPrefix("time = "), eventually)
	c.NoFrame(t, textPrefix("error: Machine is busy."), silence)
	if n := h.received(isType(frame.TypeFileData)); n != 0 {
		t.Fatalf("fake got %d B3 although the copy matched", n)
	}
}

func TestConfigFallbackWhenMachineBusy(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{configPath: configData}})
	h.rememberConfig(configData)
	h.m.SetState("Run")
	h.waitStatus("Run status", func(s string) bool { return strings.HasPrefix(s, "<Run|") })
	c := h.dial()
	got, err := c.Download(configPath)
	if err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(got, configData) {
		t.Fatalf("fallback served %d bytes, want the %d remembered", len(got), len(configData))
	}
	if n := h.received(isType(frame.TypeFileStart)); n != 0 {
		t.Fatalf("fake got %d B0, want none while status shows a job", n)
	}
	c.Expect(t, textPrefix("Info: download success: /sd/config.txt."), eventually)
	c.NoFrame(t, textPrefix("error: Machine is busy."), silence)
}

func TestConfigFallbackWhenMachineRefusesBusy(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{configPath: configData}, MotionQueueBusy: true})
	h.rememberConfig(configData)
	h.waitStatus("Idle status", func(s string) bool { return strings.HasPrefix(s, "<Idle|") })
	c := h.dial()
	got, err := c.Download(configPath)
	if err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(got, configData) {
		t.Fatalf("fallback served %d bytes, want the %d remembered", len(got), len(configData))
	}
	if n := h.received(isType(frame.TypeFileStart)); n != 1 {
		t.Fatalf("fake got %d B0, want the one it refused", n)
	}
	c.NoFrame(t, textPrefix("error: Machine is busy."), silence)
}

func TestMachineBusyRefusalWithoutCopyKeepsMachineText(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{configPath: configData}, MotionQueueBusy: true})
	h.waitStatus("Idle status", func(s string) bool { return strings.HasPrefix(s, "<Idle|") })
	c := h.dial()
	if _, err := c.Download(configPath); !errors.Is(err, itest.ErrCancelled) {
		t.Fatalf("Download refused by the machine = %v, want B5", err)
	}
	// Exact: the machine's own text, with no gateway reason.
	c.Expect(t, func(f frame.Frame) bool {
		return f.Type == frame.TypeText && string(f.Payload) == "error: Machine is busy.\r\n"
	}, eventually)
}

func TestConfigFallbackDuringOtherTransfer(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{configPath: configData}})
	h.rememberConfig(configData)
	c := h.dial()
	s, err := h.link.OpenIdle(context.Background(), 999)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close(false)
	got, err := c.Download(configPath)
	if err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(got, configData) {
		t.Fatalf("fallback served %d bytes, want the %d remembered", len(got), len(configData))
	}
	c.NoFrame(t, textPrefix("error: Machine is busy."), silence)
}

func TestConfigMissingFileNotMasked(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.rememberConfig(configData)
	c := h.dial()
	if _, err := c.Download(configPath); !errors.Is(err, itest.ErrCancelled) {
		t.Fatalf("Download of a missing file = %v, want B5 before any B1", err)
	}
	c.Expect(t, textPrefix("Error: failed to open file [/sd/config.txt]!"), eventually)
}

func TestConfigNoCopyStillRefused(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{configPath: configData}})
	h.m.SetState("Run")
	c := h.dial()
	if _, err := c.Download(configPath); !errors.Is(err, itest.ErrCancelled) {
		t.Fatalf("Download while running = %v, want B5", err)
	}
	c.Expect(t, textPrefix("error: Machine is busy. (job running)\r\n"), eventually)
	c.NoFrame(t, textPrefix("error: Machine is busy."), silence)
}

func TestConfigRefusalSetsNoFollowUp(t *testing.T) {
	for name, isCopyHeld := range map[string]bool{"refused": false, "served from copy": true} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Files: map[string][]byte{configPath: configData}})
			if isCopyHeld {
				h.rememberConfig(configData)
			}
			h.m.SetState("Run")
			a := h.dial()
			b := h.dial()
			_, err := a.Download(configPath)
			if isCopyHeld != (err == nil) {
				t.Fatalf("Download = %v", err)
			}
			time.Sleep(followUpSettle)
			h.m.Emit(frame.Text("Info: unrelated\r\n"))
			a.Expect(t, textPrefix("Info: unrelated"), eventually)
			b.Expect(t, textPrefix("Info: unrelated"), eventually)
		})
	}
}

func TestConfigCopyFollowsChangedFile(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{configPath: configData}})
	c := h.dial()
	if _, err := c.Download(configPath); err != nil {
		t.Fatalf("Download: %v", err)
	}
	changed := append(bytes.Clone(configData), "sd.extra 1\n"...)
	h.m.SetFile(configPath, changed)
	got, err := c.Download(configPath)
	if err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(got, changed) {
		t.Fatal("second download did not return the changed file")
	}
	if md5, _ := h.config.MD5(); md5 != md5Hex(changed) {
		t.Fatalf("copy MD5 %s, want the changed file's %s", md5, md5Hex(changed))
	}
}

func TestConfigForgetOnConfigSet(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.rememberConfig(configData)
	c := h.dial()
	c.Send(a2("config-set sd a b"))
	c.Expect(t, textPrefix("sd: a has been set to b"), eventually)
	if h.hasConfigCopy() {
		t.Fatal("copy kept after config-set")
	}
}

func TestConfigForgottenAfterQueuedConfigSetRuns(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{configPath: configData}})
	a := h.dial()
	b := h.dial()
	a.Send(a2(slowLine))
	h.waitFor("slow line at the fake", func() bool { return h.received(isA2(slowLine)) == 1 })
	gen := h.config.Generation()
	b.Send(a2("config-set sd a b"))
	// The submit-time forget follows the line's Submit, so once the
	// generation moves the line is queued ahead of A's download B0.
	h.waitFor("submit-time forget", func() bool { return h.config.Generation() > gen })
	// The link goes to the waiting download before the queued line, so the
	// download sees the file as it was before config-set.
	if _, err := a.Download(configPath); err != nil {
		t.Fatalf("Download: %v", err)
	}
	b.Expect(t, textPrefix("sd: a has been set to b"), eventually)
	isConfigSet := func(f frame.Frame) bool {
		return f.Type == frame.TypeCtrlMulti && strings.HasPrefix(string(f.Payload), "config-set sd a b\n")
	}
	if i, j := h.index(isType(frame.TypeFileStart)), h.index(isConfigSet); i < 0 || j < 0 || i > j {
		t.Fatalf("download B0 reached the fake at %d, after config-set at %d", i, j)
	}
	h.waitFor("copy forgotten", func() bool { return !h.hasConfigCopy() })
}

func TestConfigKeptOnOtherLines(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.rememberConfig(configData)
	c := h.dial()
	c.Send(a2("G0 X1"))
	c.Expect(t, textPrefix("ok"), eventually)
	if !h.hasConfigCopy() {
		t.Fatal("copy forgotten after an unrelated line")
	}
}

func TestConfigForgetOnLzUpload(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	h.rememberConfig(configData)
	c := h.dial()
	if err := c.Upload(configPath+".lz", []byte("sd.new 1\n")); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if h.hasConfigCopy() {
		t.Fatal("copy kept after a config.txt.lz upload")
	}
}

func TestUploadRefusedDuringJob(t *testing.T) {
	isUploadB0 := func(f frame.Frame) bool {
		return f.Type == frame.TypeFileStart && strings.HasPrefix(string(f.Payload), "upload ")
	}
	for _, fw := range []struct {
		name string
		fw   fakemachine.Firmware
	}{{"stock", fakemachine.Stock108}, {"cfw", fakemachine.Community220}} {
		for name, setJob := range map[string]func(m *fakemachine.Machine){
			"job":   func(m *fakemachine.Machine) { m.StartJob(jobPath) },
			"Pause": func(m *fakemachine.Machine) { m.SetState("Pause") },
		} {
			t.Run(fw.name+"/"+name, func(t *testing.T) {
				h := newHarness(t, fakemachine.Options{Firmware: fw.fw})
				c := h.dial()
				setJob(h.m)
				h.waitFor("job status", func() bool { return h.cache.State() != "Idle" })
				if err := c.Upload("/sd/gcodes/r.nc", []byte("G0X0\n")); !errors.Is(err, itest.ErrCancelled) {
					t.Fatalf("Upload during a job = %v, want refused with B5", err)
				}
				c.Expect(t, textPrefix("error: Machine is busy. (job running)\r\n"), eventually)
				if n := h.received(isUploadB0); n != 0 {
					t.Fatalf("machine got %d upload B0, want none", n)
				}
			})
		}
	}
}

func TestTakeoverLineRefused(t *testing.T) {
	for _, fw := range []struct {
		name string
		fw   fakemachine.Firmware
	}{{"stock", fakemachine.Stock108}, {"cfw", fakemachine.Community220}} {
		t.Run(fw.name, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Firmware: fw.fw})
			c := h.dial()
			for _, line := range []string{"baud 921600", "G0 X1\nM485.1", "config-set sd protocol smoothie"} {
				c.Send(a2(line))
				c.Expect(t, textPrefix("error: not allowed through the gateway: it would change the serial link"), 100*time.Millisecond)
			}
			c.Send(a2("version"))
			c.Expect(t, textPrefix("version = "), eventually)
			if n := h.received(func(f frame.Frame) bool {
				p := string(f.Payload)
				return strings.Contains(p, "baud") || strings.Contains(p, "M485") || strings.Contains(p, "config-set")
			}); n != 0 {
				t.Fatalf("fake received %d takeover lines", n)
			}
			if got := h.m.Requests(); len(got) != 0 {
				t.Fatalf("Requests() = %q, want none", got)
			}
		})
	}
}
