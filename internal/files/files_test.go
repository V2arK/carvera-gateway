package files

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/machine"
	"github.com/V2arK/carvera-gateway/internal/status"
)

const (
	// eventually bounds waits for events that must happen; generous so the
	// suite stays deterministic under -race on a loaded machine.
	eventually = 10 * time.Second
	// transferLimit bounds a whole 200 000-byte transfer at the default pace.
	transferLimit = 60 * time.Second
	uploadPath    = "/sd/gcodes/a.nc"
	downloadPath  = "/sd/gcodes/b.nc"
	bigFile       = 200000
)

var (
	errGone    = errors.New("test client disconnected")
	errTimeout = errors.New("test client receive timeout")
)

// recSink stands in for the server: it keeps what the link delivers.
type recSink struct {
	mu   sync.Mutex
	recs []sinkRecord
}

type sinkRecord struct {
	client uint64
	f      frame.Frame
}

func (s *recSink) Deliver(clientID uint64, wire []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, it := range frame.NewScanner(frame.MaxClientLen, false).Feed(wire) {
		if it.Frame != nil {
			s.recs = append(s.recs, sinkRecord{client: clientID, f: *it.Frame})
		}
	}
}

func (s *recSink) Broadcast([]byte) {}

func (s *recSink) deliveredText(client uint64, prefix string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.recs {
		if r.client == client && r.f.Type == frame.TypeText && strings.HasPrefix(string(r.f.Payload), prefix) {
			return true
		}
	}
	return false
}

// frameLog records frames crossing the serial port in one direction.
type frameLog struct {
	mu     sync.Mutex
	sc     *frame.Scanner
	frames []frame.Frame
}

func newFrameLog() *frameLog { return &frameLog{sc: frame.NewScanner(frame.MaxClientLen, false)} }

func (w *frameLog) add(p []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, it := range w.sc.Feed(p) {
		if it.Frame != nil {
			w.frames = append(w.frames, *it.Frame)
		}
	}
}

func (w *frameLog) count(match func(frame.Frame) bool) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, f := range w.frames {
		if match(f) {
			n++
		}
	}
	return n
}

// loggedPort logs both directions of the fake's port.
type loggedPort struct {
	io.ReadWriteCloser
	out, in *frameLog
}

func (p *loggedPort) Write(b []byte) (int, error) {
	p.out.add(b)
	return p.ReadWriteCloser.Write(b)
}

func (p *loggedPort) Read(b []byte) (int, error) {
	n, err := p.ReadWriteCloser.Read(b)
	p.in.add(b[:n])
	return n, err
}

type harness struct {
	t       *testing.T
	m       *fakemachine.Machine
	link    *machine.Link
	relay   *Relay
	config  *ConfigCopy
	uploads *UploadCopies
	sink    *recSink
	cache   *status.Cache
	// toMachine and fromMachine log what crossed the port, including
	// frames the fake then discarded.
	toMachine, fromMachine *frameLog
}

func newHarness(t *testing.T, opts fakemachine.Options, mods ...func(*machine.Config)) *harness {
	t.Helper()
	h := &harness{
		t:           t,
		m:           fakemachine.New(opts),
		sink:        &recSink{},
		toMachine:   newFrameLog(),
		fromMachine: newFrameLog(),
	}
	cfg := machine.DefaultConfig()
	cfg.Reopen = 100 * time.Millisecond
	for _, mod := range mods {
		mod(&cfg)
	}
	open := func() (io.ReadWriteCloser, error) {
		return &loggedPort{ReadWriteCloser: h.m.Port(), out: h.toMachine, in: h.fromMachine}, nil
	}
	log := slog.New(slog.DiscardHandler)
	cache := &status.Cache{}
	h.cache = cache
	h.link = machine.New(open, cfg, cache, h.sink, log)
	h.config = NewConfigCopy(t.TempDir(), log)
	h.uploads = NewUploadCopies(t.TempDir(), machine.DefaultConfig().DecompressQuiet, log)
	h.link.SetTextObserver(h.uploads.NoteText)
	h.relay = NewRelay(h.link, h.config, h.uploads, cfg.FirstMD5Wait, log)
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- h.link.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-runDone
		h.m.Close()
	})
	h.waitFor(eventually, "link up", h.link.Up)
	// Downloads are relayed only on a fresh status showing no job.
	h.waitFor(eventually, "fresh status", func() bool {
		_, ok := cache.Get(time.Now(), cfg.StatusMaxAge)
		return ok
	})
	return h
}

func (h *harness) waitFor(within time.Duration, what string, cond func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			h.t.Fatalf("timed out after %v waiting for %s", within, what)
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

// versionWorks checks the link serves commands again after a transfer.
func (h *harness) versionWorks(client uint64) {
	h.t.Helper()
	select {
	case <-h.link.Submit(client, "version"):
	case <-time.After(eventually):
		h.t.Fatal("version transaction did not end")
	}
	if !h.sink.deliveredText(client, "version = ") {
		h.t.Fatal("version was not answered after the transfer")
	}
}

// firstIndex returns the index of the first frame from start that matches.
func firstIndex(fs []frame.Frame, start int, match func(frame.Frame) bool) int {
	for i := start; i < len(fs); i++ {
		if match(fs[i]) {
			return i
		}
	}
	return -1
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

func testData(n int) []byte {
	r := rand.New(rand.NewPCG(1, uint64(n)))
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

func seqOf(f frame.Frame) uint32 {
	if len(f.Payload) < 4 {
		return 0
	}
	return binary.BigEndian.Uint32(f.Payload)
}

// gotFrame is one frame the relay sent to the test client.
type gotFrame struct {
	f  frame.Frame
	at time.Time
}

// testClient plays the Community controller's side of protocol.md §3 over
// an in-memory ClientIO. Its replies are queued for the relay's Recv.
type testClient struct {
	isUpload bool
	in       chan frame.Frame
	gone     chan struct{}
	goneOnce sync.Once
	ended    chan struct{}
	endOnce  sync.Once

	mu  sync.Mutex
	got []gotFrame

	// Upload role.
	data      []byte
	packet    int
	served    int
	failAfter int // disconnect instead of serving packet number failAfter+1
	stallFrom int // stop answering instead of serving packet number stallFrom+1
	isStalled bool

	// Download role.
	cachedMD5 string
	retrySeq  uint32
	isRetried bool
	total     uint32
	next      uint32
	file      []byte
	onMD5     func()
	// afterCancel is pushed right after the client's B5, as frames a
	// client sends late.
	afterCancel []frame.Frame
}

func newUploadClient(data []byte, packet int) *testClient {
	c := &testClient{
		isUpload: true,
		in:       make(chan frame.Frame, 16),
		gone:     make(chan struct{}),
		ended:    make(chan struct{}),
		data:     data,
		packet:   packet,
	}
	// Community sends B1 right after B0 without waiting (§3 upload step 1).
	c.in <- frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(md5Hex(data))}
	return c
}

func newDownloadClient() *testClient {
	return &testClient{
		in:    make(chan frame.Frame, 16),
		gone:  make(chan struct{}),
		ended: make(chan struct{}),
	}
}

func (c *testClient) push(f frame.Frame) { c.in <- f }

func (c *testClient) disconnect() { c.goneOnce.Do(func() { close(c.gone) }) }

func (c *testClient) end() { c.endOnce.Do(func() { close(c.ended) }) }

func (c *testClient) Recv(timeout time.Duration) (frame.Frame, error) {
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case <-c.gone:
		return frame.Frame{}, errGone
	case f := <-c.in:
		return f, nil
	case <-t.C:
		return frame.Frame{}, errTimeout
	}
}

func (c *testClient) Send(f frame.Frame) error {
	select {
	case <-c.gone:
		return errGone
	default:
	}
	f.Payload = append([]byte(nil), f.Payload...)
	c.mu.Lock()
	c.got = append(c.got, gotFrame{f: f, at: time.Now()})
	c.mu.Unlock()
	if f.Type == frame.TypeFileEnd || f.Type == frame.TypeFileCancel {
		c.end()
		return nil
	}
	if c.isUpload {
		c.answerUpload(f)
	} else {
		c.answerDownload(f)
	}
	return nil
}

func (c *testClient) answerUpload(f frame.Frame) {
	switch f.Type {
	case frame.TypeFileView:
		total := (len(c.data) + c.packet - 1) / c.packet
		view := binary.BigEndian.AppendUint32(nil, uint32(total))
		c.push(frame.Frame{Type: frame.TypeFileView, Payload: binary.BigEndian.AppendUint16(view, uint16(c.packet))})
	case frame.TypeFileData:
		c.mu.Lock()
		served := c.served
		switch {
		case c.failAfter > 0 && served >= c.failAfter:
			c.mu.Unlock()
			c.disconnect()
			return
		case c.stallFrom > 0 && served >= c.stallFrom:
			c.isStalled = true
			c.mu.Unlock()
			return
		}
		c.served++
		c.mu.Unlock()
		// The client seeks to whichever packet is requested (§3 upload step 6).
		start := (int(seqOf(f)) - 1) * c.packet
		c.push(seqFrame(frame.TypeFileData, seqOf(f), c.data[start:min(start+c.packet, len(c.data))]))
	}
}

func (c *testClient) answerDownload(f frame.Frame) {
	switch f.Type {
	case frame.TypeFileMD5:
		if c.onMD5 != nil {
			c.onMD5()
		}
		if c.cachedMD5 != "" && string(f.Payload) == c.cachedMD5 {
			c.push(frame.Frame{Type: frame.TypeFileCancel})
			for _, f := range c.afterCancel {
				c.push(f)
			}
			c.end()
			return
		}
		c.push(frame.Frame{Type: frame.TypeFileView})
	case frame.TypeFileView:
		c.total = binary.BigEndian.Uint32(f.Payload)
		c.next = 1
		c.requestNext()
	case frame.TypeFileData:
		seq := seqOf(f)
		if seq == c.next {
			c.file = append(c.file, f.Payload[4:]...)
			c.next++
		}
		if seq == c.retrySeq && !c.isRetried {
			c.isRetried = true
			c.push(frame.Frame{Type: frame.TypeFileRetry})
			return
		}
		c.requestNext()
	}
}

func (c *testClient) requestNext() {
	if c.next > c.total {
		c.push(frame.Frame{Type: frame.TypeFileEnd})
		return
	}
	c.push(seqFrame(frame.TypeFileData, c.next, nil))
}

func (c *testClient) frames() []gotFrame {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]gotFrame(nil), c.got...)
}

func (c *testClient) gotType(t byte) int {
	n := 0
	for _, g := range c.frames() {
		if g.f.Type == t {
			n++
		}
	}
	return n
}

func (c *testClient) gotText(prefix string) bool {
	for _, g := range c.frames() {
		if g.f.Type == frame.TypeText && strings.HasPrefix(string(g.f.Payload), prefix) {
			return true
		}
	}
	return false
}

func (c *testClient) stalled() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.isStalled
}

func uploadB0(path string) frame.Frame {
	return frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload " + path + "\n")}
}

func downloadB0(path string) frame.Frame {
	return frame.Frame{Type: frame.TypeFileStart, Payload: []byte("download " + path + "\n")}
}

// start runs a transfer in the background; the channel yields its result.
func start(fn func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- fn() }()
	return done
}

func wait(t *testing.T, done <-chan error, within time.Duration, what string) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(within):
		t.Fatalf("%s did not return within %v", what, within)
		return nil
	}
}

func (h *harness) upload(c *testClient, client uint64) error {
	h.t.Helper()
	done := start(func() error {
		_, err := h.relay.Upload(context.Background(), client, c, uploadB0(uploadPath))
		return err
	})
	return wait(h.t, done, transferLimit, "Upload")
}

func checkUploaded(t *testing.T, h *harness, want []byte) {
	t.Helper()
	got, ok := h.m.File(uploadPath)
	if !ok {
		t.Fatal("fake has no uploaded file")
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("uploaded file differs: got %d bytes, want %d", len(got), len(want))
	}
}

func TestUploadStreams128(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	data := testData(bigFile)
	c := newUploadClient(data, 8192)
	if err := h.upload(c, 1); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	checkUploaded(t, h, data)
	for _, f := range h.m.Received() {
		if f.Type == frame.TypeFileData && len(f.Payload)-4 > 128 {
			t.Fatalf("machine got a B3 with %d data bytes", len(f.Payload)-4)
		}
	}
	got := c.frames()
	end := -1
	for i, g := range got {
		if g.f.Type == frame.TypeFileEnd && string(g.f.Payload) == "ok\r\n" {
			end = i
		}
	}
	if end < 0 {
		t.Fatal("client got no B4 ok")
	}
	isInfoAfter := false
	for _, g := range got[end+1:] {
		if g.f.Type == frame.TypeText && strings.HasPrefix(string(g.f.Payload), "Info: upload success") {
			isInfoAfter = true
		}
	}
	if !isInfoAfter {
		t.Fatal("client got no `Info: upload success` after B4")
	}
	if h.link.SessionActive() {
		t.Fatal("session still held after Upload returned")
	}
}

func TestUploadClientSeesFramesWithin40s(t *testing.T) {
	h := newHarness(t, fakemachine.Options{PacketDelay: 2 * time.Millisecond})
	data := testData(bigFile)
	c := newUploadClient(data, 8192)
	begin := time.Now()
	if err := h.upload(c, 1); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	checkUploaded(t, h, data)
	last := begin
	var maxGap time.Duration
	for _, g := range c.frames() {
		maxGap = max(maxGap, g.at.Sub(last))
		last = g.at
	}
	if maxGap >= 5*time.Second {
		t.Fatalf("client waited %v between frames", maxGap)
	}
}

func TestUploadOddSize(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	data := testData(8193)
	c := newUploadClient(data, 8192)
	if err := h.upload(c, 1); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	checkUploaded(t, h, data)
	idx := firstIndex(h.m.Received(), 0, isType(frame.TypeFileView))
	if idx < 0 {
		t.Fatal("machine got no B2")
	}
	view := h.m.Received()[idx].Payload
	if total, size := binary.BigEndian.Uint32(view), binary.BigEndian.Uint16(view[4:]); total != 65 || size != 128 {
		t.Fatalf("machine B2 = %d,%d, want 65,128", total, size)
	}
}

func TestUploadHonoursClientPacketSize(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	data := testData(50000)
	c := newUploadClient(data, 4096)
	if err := h.upload(c, 1); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	checkUploaded(t, h, data)
	for _, g := range c.frames() {
		if g.f.Type == frame.TypeFileData && seqOf(g.f) > 13 {
			t.Fatalf("relay asked for client packet %d of 13", seqOf(g.f))
		}
	}
}

func TestUploadEmptyFileRejected(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	c := newUploadClient(nil, 8192)
	if err := h.upload(c, 1); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if c.gotType(frame.TypeFileCancel) != 1 || !c.gotText("error: empty file") {
		t.Fatalf("client got %v, want B5 and `error: empty file`", c.frames())
	}
	time.Sleep(300 * time.Millisecond)
	if n := h.received(isType(frame.TypeFileStart)); n != 0 {
		t.Fatalf("machine got %d B0 frames for an empty file", n)
	}
	h.versionWorks(2)
}

func TestUploadRecoversLostB1(t *testing.T) {
	h := newHarness(t, fakemachine.Options{SDOpenDelay: 300 * time.Millisecond, RetryIdle: 100 * time.Millisecond})
	data := testData(1000)
	c := newUploadClient(data, 8192)
	if err := h.upload(c, 1); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	checkUploaded(t, h, data)
	if n := h.fromMachine.count(isType(frame.TypeFileRetry)); n == 0 {
		t.Fatal("fake never sent B6")
	}
	if n := h.toMachine.count(isType(frame.TypeFileMD5)); n != 2 {
		t.Fatalf("link wrote B1 %d times, want 2", n)
	}
}

func TestUploadClientDisconnect(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	c := newUploadClient(testData(bigFile), 8192)
	c.failAfter = 2
	// The link writes one B5 when it opens the port.
	cancels := h.toMachine.count(isType(frame.TypeFileCancel))
	if err := h.upload(c, 1); err == nil {
		t.Fatal("Upload returned nil after the client went away")
	}
	h.waitFor(eventually, "B5 to the machine", func() bool { return h.toMachine.count(isType(frame.TypeFileCancel)) == cancels+1 })
	h.versionWorks(2)
}

func (h *harness) download(c *testClient, client uint64) error {
	h.t.Helper()
	done := start(func() error {
		_, err := h.relay.Download(context.Background(), client, c, downloadB0(downloadPath))
		return err
	})
	return wait(h.t, done, transferLimit, "Download")
}

func TestDownloadStreams8192(t *testing.T) {
	data := testData(bigFile)
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{downloadPath: data}})
	c := newDownloadClient()
	b3BeforeMD5 := -1
	c.onMD5 = func() { b3BeforeMD5 = h.received(isType(frame.TypeFileData)) }
	if err := h.download(c, 1); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(c.file, data) {
		t.Fatalf("client reassembled %d bytes, want %d identical", len(c.file), len(data))
	}
	got := c.frames()
	if got[0].f.Type != frame.TypeFileMD5 || string(got[0].f.Payload) != md5Hex(data) {
		t.Fatalf("first client frame %x %q, want B1 with the file MD5", got[0].f.Type, got[0].f.Payload)
	}
	if b3BeforeMD5 != 0 {
		t.Fatalf("machine got %d B3 before the client saw B1", b3BeforeMD5)
	}
	view := got[1].f
	if view.Type != frame.TypeFileView {
		t.Fatalf("second client frame %x, want B2", view.Type)
	}
	machinePackets := (bigFile + 127) / 128
	if total, size := binary.BigEndian.Uint32(view.Payload), binary.BigEndian.Uint16(view.Payload[4:]); int(total) != (machinePackets+63)/64 || size != 8192 {
		t.Fatalf("client B2 = %d,%d, want %d,8192", total, size, (machinePackets+63)/64)
	}
	if c.gotType(frame.TypeFileEnd) != 1 {
		t.Fatal("client got no B4")
	}
	if h.link.SessionActive() {
		t.Fatal("session still held after Download returned")
	}
}

func TestDownloadMD5MatchCancel(t *testing.T) {
	data := testData(5000)
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{downloadPath: data}})
	c := newDownloadClient()
	c.cachedMD5 = md5Hex(data)
	// The link writes one B5 when it opens the port.
	cancels := h.toMachine.count(isType(frame.TypeFileCancel))
	if err := h.download(c, 1); err != nil {
		t.Fatalf("Download: %v", err)
	}
	h.waitFor(eventually, "B5 to the machine", func() bool { return h.toMachine.count(isType(frame.TypeFileCancel)) == cancels+1 })
	if n := h.received(isType(frame.TypeFileData)); n != 0 {
		t.Fatalf("machine got %d B3 after an MD5 match", n)
	}
	h.versionWorks(2)
}

func TestDownloadClientRetry(t *testing.T) {
	data := testData(30000)
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{downloadPath: data}})
	c := newDownloadClient()
	c.retrySeq = 2
	if err := h.download(c, 1); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(c.file, data) {
		t.Fatalf("client reassembled %d bytes, want %d identical", len(c.file), len(data))
	}
	var seq2 []frame.Frame
	for _, g := range c.frames() {
		if g.f.Type == frame.TypeFileData && seqOf(g.f) == 2 {
			seq2 = append(seq2, g.f)
		}
	}
	if len(seq2) != 2 || !bytes.Equal(seq2[0].Payload, seq2[1].Payload) {
		t.Fatalf("client got B3 seq 2 %d times (want the same frame twice)", len(seq2))
	}
}

func TestDownloadWaitsForFirstMD5Hash(t *testing.T) {
	data := testData(30000)
	h := newHarness(t, fakemachine.Options{
		Firmware:    fakemachine.Community230,
		MD5HashTime: machineTimeout + time.Second,
		Files:       map[string][]byte{downloadPath: data},
	})
	c := newDownloadClient()
	if err := h.download(c, 1); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(c.file, data) {
		t.Fatalf("client reassembled %d bytes, want %d identical", len(c.file), len(data))
	}
}

func TestDownloadFirstMD5WaitBounded(t *testing.T) {
	const firstMD5Wait = 300 * time.Millisecond
	h := newHarness(t, fakemachine.Options{
		Firmware:    fakemachine.Community230,
		MD5HashTime: 3 * firstMD5Wait,
		Files:       map[string][]byte{downloadPath: testData(300)},
	}, func(c *machine.Config) { c.FirstMD5Wait = firstMD5Wait })
	c := newDownloadClient()
	done := start(func() error {
		_, err := h.relay.Download(context.Background(), 1, c, downloadB0(downloadPath))
		return err
	})
	h.waitFor(eventually, "machine B0", func() bool { return h.received(isType(frame.TypeFileStart)) == 1 })
	sent := time.Now()
	if err := wait(t, done, transferLimit, "Download"); !errors.Is(err, errMachineTimeout) {
		t.Fatalf("Download: %v, want %v", err, errMachineTimeout)
	}
	got := c.frames()
	if len(got) != 1 || got[0].f.Type != frame.TypeFileCancel {
		t.Fatalf("client got %d frames, want B5 alone", len(got))
	}
	if took := got[0].at.Sub(sent); took >= 3*firstMD5Wait {
		t.Fatalf("client B5 %v after the machine B0, want about %v", took, firstMD5Wait)
	}
}

func TestBusySecondTransfer(t *testing.T) {
	h := newHarness(t, fakemachine.Options{PacketDelay: 2 * time.Millisecond})
	data := testData(bigFile)
	first := newUploadClient(data, 8192)
	firstDone := start(func() error {
		_, err := h.relay.Upload(context.Background(), 1, first, uploadB0(uploadPath))
		return err
	})
	h.waitFor(eventually, "first transfer under way", func() bool {
		return h.received(isType(frame.TypeFileData)) > 0
	})

	second := newUploadClient(testData(100), 8192)
	secondDone := start(func() error {
		_, err := h.relay.Upload(context.Background(), 2, second, uploadB0("/sd/gcodes/c.nc"))
		return err
	})
	if err := wait(t, secondDone, eventually, "second Upload"); err != nil {
		t.Fatalf("second Upload: %v", err)
	}
	got := second.frames()
	if len(got) != 2 || got[0].f.Type != frame.TypeFileCancel ||
		got[1].f.Type != frame.TypeText || string(got[1].f.Payload) != "error: Machine is busy. (transfer running)\r\n" {
		t.Fatalf("second client got %v, want B5 then the transfer-running refusal", got)
	}
	if err := wait(t, firstDone, transferLimit, "first Upload"); err != nil {
		t.Fatalf("first Upload: %v", err)
	}
	checkUploaded(t, h, data)
}

func TestHaltDuringUpload(t *testing.T) {
	h := newHarness(t, fakemachine.Options{PacketDelay: 2 * time.Millisecond})
	c := newUploadClient(testData(bigFile), 8192)
	done := start(func() error {
		_, err := h.relay.Upload(context.Background(), 1, c, uploadB0(uploadPath))
		return err
	})
	h.waitFor(eventually, "upload under way", func() bool { return h.received(isType(frame.TypeFileData)) >= 10 })
	mark := len(h.m.Received())
	h.link.Realtime(machine.Origin{Client: 1}, 0x18)
	if err := wait(t, done, eventually, "Upload"); err == nil {
		t.Fatal("Upload returned nil after a halt")
	}
	h.waitFor(eventually, "fake in Alarm", func() bool { return h.m.State() == "Alarm" })
	got := h.m.Received()
	cancel := firstIndex(got, mark, isType(frame.TypeFileCancel))
	halt := firstIndex(got, mark, isA1(0x18))
	if cancel < 0 || halt < 0 || cancel > halt {
		t.Fatalf("fake got B5 at %d and 0x18 at %d; want B5 first", cancel, halt)
	}
	h.waitFor(eventually, "client B5", func() bool { return c.gotType(frame.TypeFileCancel) == 1 })
}

func TestHaltWhileClientStalls(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	c := newUploadClient(testData(bigFile), 8192)
	c.stallFrom = 2
	done := start(func() error {
		_, err := h.relay.Upload(context.Background(), 1, c, uploadB0(uploadPath))
		return err
	})
	h.waitFor(eventually, "client stalled", c.stalled)
	mark := len(h.m.Received())
	h.link.Realtime(machine.Origin{Client: 1}, 0x18)
	h.waitFor(300*time.Millisecond, "B5 then 0x18 at the fake", func() bool {
		got := h.m.Received()
		cancel := firstIndex(got, mark, isType(frame.TypeFileCancel))
		halt := firstIndex(got, mark, isA1(0x18))
		return cancel >= 0 && halt > cancel
	})
	c.disconnect()
	if err := wait(t, done, eventually, "Upload"); err == nil {
		t.Fatal("Upload returned nil after a halt")
	}
}

func TestAbortDuringDownload(t *testing.T) {
	data := testData(bigFile)
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{downloadPath: data}, PacketDelay: 2 * time.Millisecond})
	c := newDownloadClient()
	done := start(func() error {
		_, err := h.relay.Download(context.Background(), 1, c, downloadB0(downloadPath))
		return err
	})
	h.waitFor(eventually, "download under way", func() bool { return h.received(isType(frame.TypeFileData)) >= 10 })
	mark := len(h.m.Received())
	h.link.Priority(machine.Origin{Client: 1}, "abort")
	if err := wait(t, done, eventually, "Download"); err == nil {
		t.Fatal("Download returned nil after an abort")
	}
	h.waitFor(eventually, "abort at the fake", func() bool { return h.received(isA2("abort")) == 1 })
	got := h.m.Received()
	cancel := firstIndex(got, mark, isType(frame.TypeFileCancel))
	abort := firstIndex(got, mark, isA2("abort"))
	if cancel < 0 || cancel > abort {
		t.Fatalf("fake got B5 at %d and abort at %d; want B5 first", cancel, abort)
	}
	if c.gotType(frame.TypeFileCancel) != 1 {
		t.Fatal("client got no B5")
	}
}

func (h *harness) downloadConfig(c *testClient, client uint64) (bool, error) {
	h.t.Helper()
	var isStarted bool
	done := start(func() error {
		var err error
		isStarted, err = h.relay.Download(context.Background(), client, c, downloadB0(ConfigPath))
		return err
	})
	err := wait(h.t, done, transferLimit, "Download")
	return isStarted, err
}

func TestConfigRememberedOnCompletedDownload(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{ConfigPath: configData}})
	c := newDownloadClient()
	if _, err := h.downloadConfig(c, 1); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if !bytes.Equal(c.file, configData) {
		t.Fatalf("client got %d bytes, want the %d config bytes", len(c.file), len(configData))
	}
	checkCopy(t, h.config, configData)
}

func TestConfigForgottenWhenMachineMD5Differs(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{ConfigPath: configData}})
	remember(h.config, []byte("old config\n"))
	c := newDownloadClient()
	isHeldAtB1 := true
	c.onMD5 = func() { _, isHeldAtB1 = h.config.MD5() }
	if _, err := h.downloadConfig(c, 1); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if isHeldAtB1 {
		t.Fatal("the old copy was still held when the client saw the machine's different B1")
	}
	checkCopy(t, h.config, configData)
}

func TestConfigNoPullWhenCopyMatches(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{ConfigPath: configData}})
	remember(h.config, configData)
	c := newDownloadClient()
	c.cachedMD5 = md5Hex(configData)
	if _, err := h.downloadConfig(c, 1); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if n := h.received(isType(frame.TypeFileData)); n != 0 {
		t.Fatalf("machine got %d B3 although the copy matched", n)
	}
	checkCopy(t, h.config, configData)
}

func TestConfigPulledAfterClientMD5Cancel(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{ConfigPath: configData}})
	c := newDownloadClient()
	c.cachedMD5 = md5Hex(configData)
	isStarted, err := h.downloadConfig(c, 1)
	if err != nil {
		t.Fatalf("Download: %v", err)
	}
	if isStarted {
		t.Fatal("Download asked for a follow-up route after the pull")
	}
	checkCopy(t, h.config, configData)
	if got := c.frames(); len(got) != 1 || got[0].f.Type != frame.TypeFileMD5 {
		t.Fatalf("client got %v, want only B1", got)
	}
	if h.link.SessionActive() {
		t.Fatal("session still held after the pull")
	}
	time.Sleep(trailingQuiet)
	if h.sink.deliveredText(1, "Info: download success") {
		t.Fatal("the pull's success text reached the client")
	}
	h.versionWorks(2)
}

func TestConfigPullIgnoresClientFrames(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{ConfigPath: configData}})
	c := newDownloadClient()
	c.cachedMD5 = md5Hex(configData)
	c.afterCancel = []frame.Frame{{Type: frame.TypeFileView}, seqFrame(frame.TypeFileData, 1, nil), {Type: frame.TypeFileEnd}}
	if _, err := h.downloadConfig(c, 1); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if n := len(c.in); n != len(c.afterCancel) {
		t.Fatalf("%d of the client's %d late frames are left unread", n, len(c.afterCancel))
	}
	checkCopy(t, h.config, configData)
	if got := c.frames(); len(got) != 1 {
		t.Fatalf("client got %v, want only B1", got)
	}
}

func TestConfigPullCancelledRemembersNothing(t *testing.T) {
	for name, interrupt := range map[string]func(*harness){
		"halt":          func(h *harness) { h.link.Realtime(machine.Origin{Client: 1}, 0x18) },
		"priority line": func(h *harness) { h.link.Priority(machine.Origin{Client: 2}, "abort") },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Files: map[string][]byte{ConfigPath: configData}, PacketDelay: 5 * time.Millisecond})
			c := newDownloadClient()
			c.cachedMD5 = md5Hex(configData)
			done := start(func() error {
				_, err := h.relay.Download(context.Background(), 1, c, downloadB0(ConfigPath))
				return err
			})
			h.waitFor(eventually, "pull under way", func() bool { return h.received(isType(frame.TypeFileData)) >= 10 })
			interrupt(h)
			if err := wait(t, done, eventually, "Download"); err != nil {
				t.Fatalf("Download: %v", err)
			}
			checkCopy(t, h.config, nil)
			if got := c.frames(); len(got) != 1 {
				t.Fatalf("client got %v, want only B1", got)
			}
			if h.link.SessionActive() {
				t.Fatal("session still held after the interruption")
			}
		})
	}
}

func TestConfigDownloadRefusedSilently(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{ConfigPath: configData}})
	h.m.SetState("Run")
	c := newDownloadClient()
	if _, err := h.downloadConfig(c, 1); !errors.Is(err, ErrRefused) {
		t.Fatalf("Download while running = %v, want ErrRefused", err)
	}
	if got := c.frames(); len(got) != 0 {
		t.Fatalf("client got %v, want nothing", got)
	}
	h.m.SetState("Idle")
	h.waitFor(eventually, "Idle status", func() bool { return h.cache.State() == "Idle" })
	s, err := h.link.OpenIdle(context.Background(), 999)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close(false)
	if _, err := h.downloadConfig(c, 1); !errors.Is(err, ErrRefused) {
		t.Fatalf("Download during another transfer = %v, want ErrRefused", err)
	}
	if got := c.frames(); len(got) != 0 {
		t.Fatalf("client got %v, want nothing", got)
	}
	if h.sink.deliveredText(1, "error: Machine is busy.") {
		t.Fatal("the machine's busy text reached the client")
	}
}

func TestRefusedTransferBusyText(t *testing.T) {
	cases := []struct {
		name  string
		cause error
		want  string
	}{
		{"gateway reason", fmt.Errorf("%w: %w", ErrRefused, &machine.BusyError{Reason: "drain hold"}), "error: Machine is busy. (drain hold)\r\n"},
		{"job may be active", fmt.Errorf("%w: %w", ErrRefused, machine.ErrJobActive), "error: Machine is busy. (job running)\r\n"},
		{"link stopping", machine.ErrBusy, "error: Machine is busy. (queue wait)\r\n"},
		{"machine's own refusal", ErrRefused, "error: Machine is busy.\r\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newDownloadClient()
			RefuseBusy(c, slog.New(slog.DiscardHandler), tc.cause)
			got := c.frames()
			if len(got) != 2 || got[0].f.Type != frame.TypeFileCancel ||
				got[1].f.Type != frame.TypeText || string(got[1].f.Payload) != tc.want {
				t.Fatalf("client got %v, want B5 then %q", got, tc.want)
			}
		})
	}
}

func TestUploadRefusedWhileJobMayBeActive(t *testing.T) {
	for _, state := range []string{"Run", "Pause", "Alarm"} {
		t.Run(state, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{})
			h.m.SetState(state)
			h.waitFor(eventually, state+" status", func() bool { return h.cache.State() == state })
			c := newUploadClient(testData(100), 8192)
			isStarted, err := h.relay.Upload(context.Background(), 1, c, uploadB0(uploadPath))
			if err != nil || isStarted {
				t.Fatalf("Upload = %v, %v; want refused in protocol", isStarted, err)
			}
			if c.gotType(frame.TypeFileCancel) != 1 || !c.gotText("error: Machine is busy. (job running)\r\n") {
				t.Fatalf("client got %v, want B5 and the job-running refusal", c.frames())
			}
			if n := h.toMachine.count(isType(frame.TypeFileStart)); n != 0 {
				t.Fatalf("machine got %d B0, want none", n)
			}
		})
	}
}
