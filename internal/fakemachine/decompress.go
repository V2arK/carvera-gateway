package fakemachine

import (
	"fmt"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

const (
	// defaultDecompressPoll is the gap between progress texts unless
	// Options.DecompressPoll sets it.
	defaultDecompressPoll = 100 * time.Millisecond
	// blocksPerProgress is how many blocks decompress handles between idle
	// calls (stock 1.0.9 Player.cpp:1093-1101, 22/.../Player.cpp:1550-1560).
	blocksPerProgress = 11
	// decompressFailDelay is the upload error path's safe_delay_ms before
	// it prints the failure text (stock 1.0.9 Player.cpp:1426-1431,
	// 22/.../Player.cpp:2023-2027).
	decompressFailDelay = time.Second
	// decompressErrorText is the error decompress prints when the file's
	// sum does not check (stock 1.0.9 Player.cpp:1106, 22/.../Player.cpp:1567).
	decompressErrorText  = "Error: decompress file sum check error."
	decompressFailedText = "error: error in decompressing file!\r\n"
)

// decompression is an .lz upload being decompressed after its B4: the main
// loop is busy in decompress, which calls the idle loop only at each
// progress text (stock 1.0.9 Player.cpp:1050-1124). Owned by the run
// goroutine.
type decompression struct {
	path   string
	data   []byte
	end    time.Time
	blocks int
	// a1 holds the A1 bytes stock reads at its next idle call.
	a1 []byte
	// fifo holds the bytes CFW's 16-byte UART FIFO kept while the receive
	// interrupt was detached (cfw23/Player.cpp:2059-2062,2470-2485).
	fifo []byte
}

func progressText(blocks int) string { return fmt.Sprintf("#Info: decompart = %d\r\n", blocks) }

func uploadSuccessText(path string) string { return "Info: upload success: " + path + ".\r\n" }

// startDecompress leaves the transfer, which the firmware ends before it
// decompresses (stock 1.0.9 Player.cpp:1441), and decompresses for
// DecompressTime; lines received meanwhile wait (processLines).
func (m *Machine) startDecompress(path string, data []byte) {
	m.xfer = nil
	m.retry.Stop()
	m.dec = &decompression{path: path, data: data, end: time.Now().Add(m.opts.DecompressTime)}
	m.decTimer.Reset(m.opts.DecompressPoll)
}

// decompressTick is one idle call inside decompress: stock reads the A1
// bytes that came since the last one, then decompress prints its progress.
func (m *Machine) decompressTick() {
	d := m.dec
	if d == nil {
		return
	}
	m.serveDecompressA1(d)
	if !time.Now().Before(d.end) {
		m.finishDecompress()
		return
	}
	d.blocks += blocksPerProgress
	m.send(frame.Text(progressText(d.blocks)))
	m.decTimer.Reset(m.opts.DecompressPoll)
}

// serveDecompressA1 acts on the A1 bytes stock read since its last idle
// call; a `?` only sets the query flag, so several get one reply.
func (m *Machine) serveDecompressA1(d *decompression) {
	isAnswered := false
	for _, b := range d.a1 {
		if b == '?' {
			if isAnswered {
				continue
			}
			isAnswered = true
		}
		m.realtime(b)
	}
	d.a1 = nil
}

// finishDecompress prints the last progress and the success text, then
// lets the main loop run again: stock runs the lines that waited, and CFW
// re-attaches its receive interrupt, so its parser gets what the FIFO kept,
// a truncated frame included (the parser's wait for the rest of one is not
// modelled; its bytes are dropped).
func (m *Machine) finishDecompress() {
	d := m.dec
	m.dec = nil
	m.decTimer.Stop()
	m.mu.Lock()
	m.files[storedPath(d.path)] = d.data
	m.mu.Unlock()
	m.send(frame.Text(progressText(d.blocks + 1)))
	m.send(frame.Text(uploadSuccessText(d.path)))
	m.runDeferred()
	for _, it := range frame.NewScanner(maxTransferLen, false).Feed(d.fifo) {
		if it.Frame != nil {
			m.accept(toInput(it, time.Now()))
		}
	}
}

// keepInFIFO takes input CFW receives while it decompresses: only the first
// uartFIFOLen bytes stay in the UART FIFO, the rest are lost.
func (m *Machine) keepInFIFO(in input) bool {
	if m.dec == nil || !m.isCFW() {
		return false
	}
	room := uartFIFOLen - len(m.dec.fifo)
	m.dec.fifo = append(m.dec.fifo, in.wire[:min(room, len(in.wire))]...)
	return true
}

// failDecompress models a failed decompression right after the B4: the error
// text, then the upload error path. CFW drops all input until its failure
// text (closeAfterBlackout); stock's delay pumps the idle loop, so it answers
// status and halt while lines wait for the failure text.
func (m *Machine) failDecompress() {
	m.xfer = nil
	m.retry.Stop()
	m.send(frame.Text(decompressErrorText))
	if m.isCFW() {
		m.closeAfterBlackout(decompressFailedText, m.opts.Blackout)
		return
	}
	m.notice = decompressFailedText
	m.noticeTimer.Reset(decompressFailDelay)
}
