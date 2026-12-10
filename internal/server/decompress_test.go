package server

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/itest"
)

const (
	// decompressTime outlasts StatusMaxAge; decompressPoll outlasts the
	// relay's 200 ms wait for closing text, so the upload's session ends
	// while the machine still decompresses.
	decompressTime = 3 * time.Second
	decompressPoll = 300 * time.Millisecond
)

var decompressFirmwares = []struct {
	name string
	fw   fakemachine.Firmware
}{{"stock", fakemachine.Stock108}, {"cfw", fakemachine.Community220}}

// uploadLZ uploads a short .lz file through c and waits until its session
// has ended while the machine decompresses.
func (h *harness) uploadLZ(c *itest.Client) {
	h.t.Helper()
	if err := c.Upload("/sd/gcodes/a.nc.lz", []byte("not really QuickLZ")); err != nil {
		h.t.Fatalf("Upload: %v", err)
	}
	h.waitFor("session over while decompressing", func() bool {
		return !h.link.SessionActive() && h.link.Decompressing()
	})
}

func TestConfigFallbackDuringDecompress(t *testing.T) {
	for _, fw := range decompressFirmwares {
		t.Run(fw.name, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{
				Firmware: fw.fw, Files: map[string][]byte{configPath: configData},
				DecompressTime: decompressTime, DecompressPoll: decompressPoll,
			})
			h.rememberConfig(configData)
			uploader, c := h.dial(), h.dial()
			h.uploadLZ(uploader)
			got, err := c.Download(configPath)
			if err != nil {
				t.Fatalf("Download: %v", err)
			}
			if !bytes.Equal(got, configData) {
				t.Fatalf("download during the decompression served %d bytes, want the %d remembered", len(got), len(configData))
			}
			if !h.link.Decompressing() {
				t.Fatal("decompression over before the download was served")
			}
			if n := h.received(isType(frame.TypeFileStart)); n != 1 {
				t.Fatalf("fake got %d B0, want only the upload's", n)
			}
			c.NoFrame(t, textPrefix("error: Machine is busy."), silence)
		})
	}
}

func TestStatusAnsweredDuringDecompress(t *testing.T) {
	for _, fw := range decompressFirmwares {
		t.Run(fw.name, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Firmware: fw.fw, DecompressTime: decompressTime, DecompressPoll: decompressPoll})
			uploader, c := h.dial(), h.dial()
			h.uploadLZ(uploader)
			// No `?` is written during the decompression, so the cache ages.
			h.waitFor("cached status stale", func() bool {
				_, ok := h.cache.Get(time.Now(), h.srv.cfg.StatusMaxAge)
				return !ok
			})
			if !h.link.Decompressing() {
				t.Fatal("decompression over before the status went stale")
			}
			c.Send(a1('?'))
			f := c.Expect(t, isType(frame.TypeStatus), statusWithin)
			if !strings.HasPrefix(string(f.Payload), "<Idle|") {
				t.Fatalf("status reply %q", f.Payload)
			}
		})
	}
}
