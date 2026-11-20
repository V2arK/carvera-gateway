// Package itest holds helpers shared by tests that talk to the gateway over
// TCP the way the controller apps do.
package itest

import (
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

const (
	// probeLine and probeCount are Community's protocol probe (protocol.md §6).
	probeLine  = "echo echo\n"
	probeCount = 3
	// probeSettle and probeRead are its sleep and getc window.
	probeSettle = 100 * time.Millisecond
	probeRead   = 100 * time.Millisecond
	// probeLen is how many bytes the probe reads.
	probeLen = 10
	// splitGap separates the pieces of a split frame so the server sees
	// them in separate reads.
	splitGap = 5 * time.Millisecond
	// packetSize is the TCP clients' transfer packet size (protocol.md §3).
	packetSize = 8192
	// frameTimeout is how long the stock clients wait per transfer frame.
	frameTimeout = 40 * time.Second
	seqLen       = 4
	viewLen      = 6
	// heldPreview is how much of each payload a failure message shows.
	heldPreview = 40
	// jogStopByte (Ctrl+Y) stops a continuous jog; jogKeepAliveByte
	// (Ctrl+Z) keeps it going.
	jogStopByte      = 0x19
	jogKeepAliveByte = 0x1A
)

var (
	// ErrCancelled reports a transfer the gateway ended with B5.
	ErrCancelled = errors.New("itest: transfer cancelled by the gateway")
	// ErrTimeout reports a frame that never came.
	ErrTimeout = errors.New("itest: frame timeout")
	errClosed  = errors.New("itest: connection closed")
	// errUnexpected reports a transfer frame the client's state does not allow.
	errUnexpected = errors.New("itest: unexpected transfer frame")
)

// Client is one TCP controller connection. Received frames are kept until a
// caller takes them, so frames another caller is not looking for (status,
// broadcast ALARMs) never get in the way.
type Client struct {
	conn net.Conn
	done chan struct{}

	mu     sync.Mutex
	frames []frame.Frame
	raw    []byte
	isEOF  bool
	// isClosing marks a Close by the test, as opposed to the gateway's.
	isClosing bool
	// changed is closed and replaced whenever frames, raw or isEOF change.
	changed chan struct{}
	// sent holds the payload of every A2 and B0 frame sent, in order.
	sent []string
}

// Dial connects to addr; the connection is closed when the test ends.
func Dial(t *testing.T, addr string) *Client {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	c := &Client{conn: conn, done: make(chan struct{}), changed: make(chan struct{})}
	go c.read()
	t.Cleanup(c.Close)
	return c
}

func (c *Client) read() {
	defer close(c.done)
	// Clients verify the CRC of what they receive (protocol.md "Gateway
	// implications" 4).
	sc := frame.NewScanner(frame.MaxClientLen, true)
	buf := make([]byte, 16384)
	for {
		n, err := c.conn.Read(buf)
		c.mu.Lock()
		c.raw = append(c.raw, buf[:n]...)
		for _, it := range sc.Feed(buf[:n]) {
			if it.Frame != nil {
				c.frames = append(c.frames, *it.Frame)
			}
		}
		if err != nil {
			c.isEOF = true
		}
		close(c.changed)
		c.changed = make(chan struct{})
		c.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// Close closes the connection and waits for the reader.
func (c *Client) Close() {
	c.mu.Lock()
	c.isClosing = true
	c.mu.Unlock()
	c.conn.Close()
	<-c.done
}

// Probe sends Community's raw `echo echo` probe and returns what arrived in
// its read window, at most 10 bytes like the real probe.
func (c *Client) Probe() []byte {
	c.mu.Lock()
	start := len(c.raw)
	c.mu.Unlock()
	for range probeCount {
		if _, err := c.conn.Write([]byte(probeLine)); err != nil {
			return nil
		}
	}
	time.Sleep(probeSettle + probeRead)
	c.mu.Lock()
	defer c.mu.Unlock()
	got := c.raw[start:]
	return bytes.Clone(got[:min(len(got), probeLen)])
}

// Send writes one frame.
func (c *Client) Send(f frame.Frame) {
	if f.Type == frame.TypeCtrlMulti || f.Type == frame.TypeFileStart {
		c.mu.Lock()
		c.sent = append(c.sent, string(f.Payload))
		c.mu.Unlock()
	}
	// A write error means the gateway closed the connection; the caller's
	// next Expect reports what is missing.
	_, _ = c.conn.Write(frame.Encode(f))
}

// Sent returns the payload of every A2 and B0 frame sent, in order.
func (c *Client) Sent() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.sent...)
}

// SendSplit writes one frame in pieces of chunk bytes, pausing between them.
func (c *Client) SendSplit(f frame.Frame, chunk int) {
	wire := frame.Encode(f)
	for len(wire) > 0 {
		n := min(chunk, len(wire))
		if _, err := c.conn.Write(wire[:n]); err != nil {
			return
		}
		wire = wire[n:]
		time.Sleep(splitGap)
	}
}

// take removes and returns the first held frame matching pred, waiting up
// to within for one to arrive.
func (c *Client) take(pred func(frame.Frame) bool, within time.Duration) (frame.Frame, error) {
	timer := time.NewTimer(within)
	defer timer.Stop()
	for {
		c.mu.Lock()
		for i, f := range c.frames {
			if pred(f) {
				c.frames = append(c.frames[:i], c.frames[i+1:]...)
				c.mu.Unlock()
				return f, nil
			}
		}
		if c.isEOF {
			c.mu.Unlock()
			return frame.Frame{}, errClosed
		}
		changed := c.changed
		c.mu.Unlock()
		select {
		case <-changed:
		case <-timer.C:
			return frame.Frame{}, ErrTimeout
		}
	}
}

// Expect returns the first frame matching pred, failing the test if none
// arrives within the given time.
func (c *Client) Expect(t *testing.T, pred func(frame.Frame) bool, within time.Duration) frame.Frame {
	t.Helper()
	f, err := c.take(pred, within)
	if err != nil {
		t.Fatalf("no frame matching the predicate within %v (%v); held unmatched frames: %s", within, err, c.held())
	}
	return f
}

// held describes the frames received and not yet taken, so a failed Expect
// shows what arrived instead.
func (c *Client) held() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.frames) == 0 {
		return "none"
	}
	parts := make([]string, len(c.frames))
	for i, f := range c.frames {
		parts[i] = fmt.Sprintf("%#x %q", f.Type, f.Payload[:min(len(f.Payload), heldPreview)])
	}
	return strings.Join(parts, ", ")
}

// NoFrame fails the test if a frame matching pred was received and not yet
// taken, or arrives within the given time.
func (c *Client) NoFrame(t *testing.T, pred func(frame.Frame) bool, within time.Duration) {
	t.Helper()
	f, err := c.take(pred, within)
	switch {
	case err == nil:
		t.Fatalf("unexpected frame type %#x payload %q", f.Type, f.Payload)
	case errors.Is(err, errClosed) && c.closedByGateway():
		t.Fatal("the gateway closed the connection")
	}
}

func (c *Client) closedByGateway() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.isEOF && !c.isClosing
}

func isTransfer(f frame.Frame) bool {
	return f.Type >= frame.TypeFileStart && f.Type <= frame.TypeFileRetry
}

// recvTransfer takes the next transfer frame; B5 ends the transfer.
func (c *Client) recvTransfer() (frame.Frame, error) {
	f, err := c.take(isTransfer, frameTimeout)
	if err != nil {
		return f, err
	}
	if f.Type == frame.TypeFileCancel {
		return f, ErrCancelled
	}
	return f, nil
}

func seqFrame(seq uint32, data []byte) frame.Frame {
	payload := binary.BigEndian.AppendUint32(make([]byte, 0, seqLen+len(data)), seq)
	return frame.Frame{Type: frame.TypeFileData, Payload: append(payload, data...)}
}

// Upload sends data to path as Community does over TCP (protocol.md §3):
// B0 and B1 back to back, 8192-byte packets, seeking to any requested seq.
func (c *Client) Upload(path string, data []byte) error {
	sum := md5.Sum(data)
	c.Send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload " + path + "\n")})
	c.Send(frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(hex.EncodeToString(sum[:]))})
	total := uint32((len(data) + packetSize - 1) / packetSize)
	for {
		f, err := c.recvTransfer()
		if err != nil {
			return err
		}
		switch f.Type {
		case frame.TypeFileView:
			view := binary.BigEndian.AppendUint32(make([]byte, 0, viewLen), total)
			c.Send(frame.Frame{Type: frame.TypeFileView, Payload: binary.BigEndian.AppendUint16(view, packetSize)})
		case frame.TypeFileData:
			if len(f.Payload) < seqLen {
				return fmt.Errorf("itest: B3 request of %d bytes", len(f.Payload))
			}
			seq := binary.BigEndian.Uint32(f.Payload)
			if seq < 1 || seq > total {
				return fmt.Errorf("itest: B3 request for packet %d of %d", seq, total)
			}
			start := int(seq-1) * packetSize
			c.Send(seqFrame(seq, data[start:min(start+packetSize, len(data))]))
		case frame.TypeFileEnd:
			return nil
		default:
			return fmt.Errorf("%w: %#x during upload", errUnexpected, f.Type)
		}
	}
}

// Download fetches path as Community does over TCP (protocol.md §3) and
// checks the content against the advertised MD5.
func (c *Client) Download(path string) ([]byte, error) {
	c.Send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("download " + path + "\n")})
	md5f, err := c.recvTransferType(frame.TypeFileMD5)
	if err != nil {
		return nil, err
	}
	c.Send(frame.Frame{Type: frame.TypeFileView})
	view, err := c.recvTransferType(frame.TypeFileView)
	if err != nil {
		return nil, err
	}
	if len(view.Payload) < viewLen {
		return nil, fmt.Errorf("itest: B2 view of %d bytes", len(view.Payload))
	}
	total := binary.BigEndian.Uint32(view.Payload)
	var data []byte
	for seq := uint32(1); seq <= total; seq++ {
		c.Send(seqFrame(seq, nil))
		f, err := c.recvTransferType(frame.TypeFileData)
		if err != nil {
			return nil, err
		}
		if len(f.Payload) < seqLen || binary.BigEndian.Uint32(f.Payload) != seq {
			return nil, fmt.Errorf("itest: got B3 %x, want packet %d", f.Payload[:min(len(f.Payload), seqLen)], seq)
		}
		data = append(data, f.Payload[seqLen:]...)
	}
	c.Send(frame.Frame{Type: frame.TypeFileEnd})
	if _, err := c.recvTransferType(frame.TypeFileEnd); err != nil {
		return nil, err
	}
	sum := md5.Sum(data)
	if want := strings.TrimSpace(string(md5f.Payload)); want != hex.EncodeToString(sum[:]) {
		return nil, fmt.Errorf("itest: downloaded MD5 %x, advertised %s", sum, want)
	}
	return data, nil
}

func (c *Client) recvTransferType(want byte) (frame.Frame, error) {
	f, err := c.recvTransfer()
	if err == nil && f.Type != want {
		return f, fmt.Errorf("%w: %#x, want %#x", errUnexpected, f.Type, want)
	}
	return f, err
}

// ContinuousJog is Community Controller's continuous-jog button
// (CC/Controller.py:1703-1712,1797-1837,2083-2096): a press is sent only
// while neither continuous_jog_active nor _continuous_jog_stopping is set,
// and only a received ^Y (or the firmware's stop-request texts) clears them,
// so a tap that never gets its ^Y leaves the button dead.
type ContinuousJog struct {
	c          *Client
	isActive   bool
	isStopping bool
}

// ContinuousJog returns the button of this client.
func (c *Client) ContinuousJog() *ContinuousJog { return &ContinuousJog{c: c} }

// Press sends line unless a jog is still active or stopping, and reports
// whether it sent it.
func (j *ContinuousJog) Press(line string) bool {
	j.sync()
	if j.isActive || j.isStopping {
		return false
	}
	j.isActive = true
	j.c.Send(frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte(line)})
	return true
}

// Poll is the app's status poll: `?`, followed by the keepalive 0x1A while
// a jog is active and not stopping.
func (j *ContinuousJog) Poll() {
	j.sync()
	j.c.Send(frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{'?'}})
	if j.isActive && !j.isStopping {
		j.c.Send(frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{jogKeepAliveByte}})
	}
}

// Release sends the jog stop 0x19 once per active jog.
func (j *ContinuousJog) Release() {
	j.sync()
	if !j.isActive || j.isStopping {
		return
	}
	j.isStopping = true
	j.c.Send(frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{jogStopByte}})
}

// IsCleared reports whether the button would send the next press.
func (j *ContinuousJog) IsCleared() bool {
	j.sync()
	return !j.isActive && !j.isStopping
}

// sync takes every received text that clears the button's flags.
func (j *ContinuousJog) sync() {
	for {
		if _, err := j.c.take(clearsContinuousJog, 0); err != nil {
			return
		}
		j.isActive, j.isStopping = false, false
	}
}

func clearsContinuousJog(f frame.Frame) bool {
	if f.Type != frame.TypeText {
		return false
	}
	for _, line := range strings.Split(string(f.Payload), "\n") {
		if strings.HasPrefix(line, "^Y") || strings.Contains(line, "Stop request timeout") || strings.Contains(line, "Internal stop request reset") {
			return true
		}
	}
	return false
}
