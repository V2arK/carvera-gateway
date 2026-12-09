package server

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/files"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/itest"
	"github.com/V2arK/carvera-gateway/internal/machine"
)

const (
	jobPath     = "/sd/gcodes/job.nc"
	playingText = "Playing " + jobPath
	// refusedAtOnce bounds a refusal that must not wait for the link.
	refusedAtOnce = time.Second
)

var jobData = bytes.Repeat([]byte("G1 X10 Y10 F500\n"), 1500)

func syncOn(c *machine.Config) { c.SyncClients = true }

func isDownloadB0(f frame.Frame) bool {
	return f.Type == frame.TypeFileStart && strings.HasPrefix(string(f.Payload), "download ")
}

// uploadKept uploads data to path through the gateway and waits until the
// gateway keeps its copy.
func (h *harness) uploadKept(c *itest.Client, path string, data []byte) {
	h.t.Helper()
	if err := c.Upload(path, data); err != nil {
		h.t.Fatalf("Upload: %v", err)
	}
	c.Expect(h.t, textPrefix("Info: upload success"), eventually)
	h.waitFor("upload copy kept", func() bool { return h.isKept(files.NormalizePath(path, true)) })
}

// md5Probe cancels a download at its B1, so Serve tells whether a copy is
// kept, and with which MD5, without sending the file.
type md5Probe struct{ md5 string }

func (p *md5Probe) Send(f frame.Frame) error {
	if f.Type == frame.TypeFileMD5 {
		p.md5 = string(f.Payload)
	}
	return nil
}

func (p *md5Probe) Recv(time.Duration) (frame.Frame, error) {
	return frame.Frame{Type: frame.TypeFileCancel}, nil
}

// keptMD5 returns the MD5 a download of path is served with from its copy.
func (h *harness) keptMD5(path string) (string, bool) {
	h.t.Helper()
	p := &md5Probe{}
	served, err := h.uploads.Serve(context.Background(), p, path)
	if err != nil {
		h.t.Fatalf("Serve(%s): %v", path, err)
	}
	return p.md5, served
}

func (h *harness) isKept(path string) bool {
	h.t.Helper()
	_, ok := h.keptMD5(path)
	return ok
}

// waitStatus waits until the cached status satisfies cond.
func (h *harness) waitStatus(what string, cond func(string) bool) {
	h.t.Helper()
	h.waitFor(what, func() bool {
		p, ok := h.cache.Get(time.Now(), h.srv.cfg.StatusMaxAge)
		return ok && cond(string(p))
	})
}

func TestPlayingTextThenImmediateDownloadNotRelayed(t *testing.T) {
	h := newHarnessConfig(t, fakemachine.Options{}, clientWriteTimeout, syncOn)
	b := h.dial()
	h.m.Emit(frame.Text(playingText + "\r\n"))
	b.Expect(t, textPrefix(playingText), eventually)
	// Status still reads Idle without P:, as before the first poll after play.
	if _, err := b.Download("/sd/gcodes/other.nc"); !errors.Is(err, itest.ErrCancelled) {
		t.Fatalf("Download right after Playing = %v, want refused with B5", err)
	}
	b.Expect(t, textPrefix("error: Machine is busy. (job running)\r\n"), eventually)
	if n := h.received(isDownloadB0); n != 0 {
		t.Fatalf("machine got %d download B0 while a job may be starting", n)
	}
}

func TestDownloadNotRelayedWithoutFreshStatus(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Files: map[string][]byte{jobPath: jobData}})
	c := h.dial()
	h.m.DropNext(isA1('?'), 1<<20)
	h.waitFor("status stale", func() bool {
		_, ok := h.cache.Get(time.Now(), h.srv.cfg.StatusMaxAge)
		return !ok
	})
	start := time.Now()
	if _, err := c.Download(jobPath); !errors.Is(err, itest.ErrCancelled) {
		t.Fatalf("Download with stale status = %v, want refused with B5", err)
	}
	// Not after the link's 5 s wait for the unanswered `?`.
	if d := time.Since(start); d > refusedAtOnce {
		t.Fatalf("refusal took %v, want at once", d)
	}
	c.Expect(t, textPrefix("error: Machine is busy. (job running)\r\n"), eventually)
	if n := h.received(isDownloadB0); n != 0 {
		t.Fatalf("machine got %d download B0 without a fresh status", n)
	}
}

func TestDownloadDuringJobNeverReachesMachine(t *testing.T) {
	for name, setJob := range map[string]func(h *harness){
		"Idle with P": func(h *harness) {
			h.m.SetPlaying(true)
			h.waitStatus("P: in status", func(s string) bool { return strings.Contains(s, "|P:") })
		},
		"Run": func(h *harness) {
			h.m.SetState("Run")
			h.waitStatus("Run status", func(s string) bool { return strings.HasPrefix(s, "<Run|") })
		},
		"Alarm": func(h *harness) {
			h.m.SetState("Alarm")
			h.waitStatus("Alarm status", func(s string) bool { return strings.HasPrefix(s, "<Alarm|") })
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, fakemachine.Options{Files: map[string][]byte{configPath: configData}})
			c := h.dial()
			h.uploadKept(c, jobPath, jobData)
			h.rememberConfig(configData)
			setJob(h)
			before := h.received(isDownloadB0)

			got, err := c.Download(jobPath)
			if err != nil || !bytes.Equal(got, jobData) {
				t.Fatalf("Download of the kept file = %d bytes, %v; want the %d uploaded", len(got), err, len(jobData))
			}
			c.Expect(t, textPrefix("Info: download success: "+jobPath+"."), eventually)
			got, err = c.Download(configPath)
			if err != nil || !bytes.Equal(got, configData) {
				t.Fatalf("config Download = %d bytes, %v; want the copy", len(got), err)
			}
			if _, err := c.Download("/sd/gcodes/unknown.nc"); !errors.Is(err, itest.ErrCancelled) {
				t.Fatalf("Download without a copy = %v, want refused with B5", err)
			}
			c.Expect(t, textPrefix("error: Machine is busy. (job running)\r\n"), eventually)
			if n := h.received(isDownloadB0) - before; n != 0 {
				t.Fatalf("machine got %d download B0 during the job", n)
			}
		})
	}
}

func TestUploadThroughGatewayKeptWithClientMD5(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	c := h.dial()
	h.uploadKept(c, jobPath, jobData)
	if md5, _ := h.keptMD5(jobPath); md5 != md5Hex(jobData) {
		t.Fatalf("copy served with MD5 %q, want the client's %s", md5, md5Hex(jobData))
	}
	// An .lz upload is kept under the name the firmware stores it as.
	compressed := []byte("\x00\x00 not really QuickLZ")
	h.uploadKept(c, "/sd/gcodes/my\x01job.nc.lz", compressed)
	// During a job a download is served only from the copy.
	h.m.SetState("Run")
	h.waitStatus("Run status", func(s string) bool { return strings.HasPrefix(s, "<Run|") })
	got, err := c.Download("/sd/gcodes/my\x01job.nc")
	if err != nil || !bytes.Equal(got, compressed) {
		t.Fatalf("Download of the lz copy = %q, %v; want the %d uploaded bytes", got, err, len(compressed))
	}
}

func TestUploadCopyForgottenOnReuploadB0(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	c := h.dial()
	h.uploadKept(c, jobPath, jobData)
	c.Send(frame.Frame{Type: frame.TypeFileStart, Payload: []byte("upload " + jobPath + ".lz\n")})
	h.waitFor("copy forgotten", func() bool { return !h.isKept(jobPath) })
}

func TestUploadCopyForgottenOnRm(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	c := h.dial()
	h.uploadKept(c, jobPath, jobData)
	c.Send(a2("rm job.nc"))
	h.waitFor("copy forgotten", func() bool { return !h.isKept(jobPath) })
}

func TestUploadCopyForgottenWhenMachineMD5Differs(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	c := h.dial()
	h.uploadKept(c, jobPath, jobData)
	changed := append(bytes.Clone(jobData), "M30\n"...)
	h.m.SetFile(jobPath, changed)
	got, err := c.Download(jobPath)
	if err != nil || !bytes.Equal(got, changed) {
		t.Fatalf("relayed Download = %d bytes, %v; want the machine's changed file", len(got), err)
	}
	if h.isKept(jobPath) {
		t.Fatal("copy kept although the machine's MD5 differs")
	}
}

func TestPlayingAnnouncedToOtherClients(t *testing.T) {
	h := newHarnessConfig(t, fakemachine.Options{}, clientWriteTimeout, syncOn)
	probe := itest.Dial(t, h.addr)
	a := h.dial()
	b := h.dial()
	a.Send(a2("play " + jobPath))
	a.Expect(t, textPrefix(playingText), eventually)
	b.Expect(t, textPrefix(playingText), eventually)
	a.NoFrame(t, textPrefix("Playing"), silence)
	h.waitStatus("P: in status", func(s string) bool { return strings.Contains(s, "|P:") })

	late := itest.Dial(t, h.addr)
	late.Send(a2("version"))
	late.Expect(t, textPrefix(playingText), eventually)
	late.Expect(t, textPrefix("version = "), eventually)
	probe.NoFrame(t, func(frame.Frame) bool { return true }, silence)

	// Once status shows the job over, joining clients hear nothing of it.
	a.Send(a2("abort"))
	a.Expect(t, textPrefix("Aborted"), eventually)
	h.waitStatus("P: gone", func(s string) bool { return !strings.Contains(s, "|P:") })
	time.Sleep(2 * h.srv.cfg.Poll)
	after := h.dial()
	after.NoFrame(t, textPrefix("Playing"), silence)
}

func TestPlayingNotAnnouncedWithoutSync(t *testing.T) {
	h := newHarness(t, fakemachine.Options{})
	a := h.dial()
	b := h.dial()
	a.Send(a2("play " + jobPath))
	a.Expect(t, textPrefix(playingText), eventually)
	b.NoFrame(t, textPrefix("Playing"), silence)
	late := h.dial()
	late.NoFrame(t, textPrefix("Playing"), silence)
}

func TestUploadCopyForgottenWhenQueuedRmRunsAfterUpload(t *testing.T) {
	const rmLine = "rm " + jobPath
	h := newHarness(t, fakemachine.Options{Script: map[string]fakemachine.Reply{
		rmLine: {Frames: []frame.Frame{{Type: frame.TypeLoadFinish, Payload: []byte("ok\r\n")}}},
	}})
	a := h.dial()
	b := h.dial()
	up := h.dial()
	a.Send(a2(slowLine))
	h.waitFor("slow line at the fake", func() bool { return h.received(isA2(slowLine)) == 1 })
	b.Send(a2(rmLine))
	time.Sleep(50 * time.Millisecond)
	// The link goes to the waiting upload before the queued rm.
	if err := up.Upload(jobPath, jobData); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	up.Expect(t, textPrefix("Info: upload success"), eventually)
	h.waitFor("rm at the fake", func() bool { return h.received(isA2(rmLine)) == 1 })
	if i, j := h.index(isType(frame.TypeFileStart)), h.index(isA2(rmLine)); i < 0 || i > j {
		t.Fatalf("upload B0 reached the fake at %d, after rm at %d; the test proves nothing", i, j)
	}
	h.waitFor("copy forgotten once rm ran", func() bool { return !h.isKept(jobPath) })
}
