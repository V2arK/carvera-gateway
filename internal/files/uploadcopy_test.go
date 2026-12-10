package files

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/fakemachine"
	"github.com/V2arK/carvera-gateway/internal/frame"
	"github.com/V2arK/carvera-gateway/internal/machine"
)

// keepWait bounds the asynchronous keep after the success text.
const keepWait = 5 * time.Second

func newTestUploads(t *testing.T, dir string) *UploadCopies {
	t.Helper()
	c := NewUploadCopies(dir, machine.DefaultConfig().DecompressQuiet, slog.New(slog.DiscardHandler))
	c.quiet = 200 * time.Millisecond
	return c
}

// stage writes data through a copy writer as the relay does, in packets of
// packet bytes written last-first (clients seek), and arms it.
func stage(t *testing.T, c *UploadCopies, path string, data []byte, md5 string, packet int) *copyWriter {
	t.Helper()
	total := uint32((len(data) + packet - 1) / packet)
	w := c.newWriter(path, md5, len(data), packet, total)
	if w == nil {
		t.Fatal("no writer for an upload that fits")
	}
	for seq := total; seq >= 1; seq-- {
		start := int(seq-1) * packet
		w.write(seq, data[start:min(start+packet, len(data))])
	}
	c.arm(w)
	return w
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
func keptMD5(t *testing.T, c *UploadCopies, path string) (string, bool) {
	t.Helper()
	p := &md5Probe{}
	served, err := c.Serve(context.Background(), p, path)
	if err != nil {
		t.Fatalf("Serve(%s): %v", path, err)
	}
	return p.md5, served
}

func isKept(t *testing.T, c *UploadCopies, path string) bool {
	t.Helper()
	_, ok := keptMD5(t, c, path)
	return ok
}

func waitKept(t *testing.T, c *UploadCopies, path string) {
	t.Helper()
	deadline := time.Now().Add(keepWait)
	for !isKept(t, c, path) {
		if time.Now().After(deadline) {
			t.Fatalf("%s not kept", path)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func serveCopy(t *testing.T, c *UploadCopies, path string) *testClient {
	t.Helper()
	cl := newDownloadClient()
	if served, err := c.Serve(context.Background(), cl, path); !served || err != nil {
		t.Fatalf("Serve(%s) = %v, %v; want served", path, served, err)
	}
	return cl
}

func TestUploadCopyKeptOnlyAfterSuccessText(t *testing.T) {
	c := newTestUploads(t, t.TempDir())
	data := testData(20000)
	const path = "/sd/gcodes/a.nc"
	stage(t, c, path, data, md5Hex(data), 8192)
	time.Sleep(50 * time.Millisecond)
	if isKept(t, c, path) {
		t.Fatal("kept before the machine confirmed the upload")
	}
	c.NoteText([]byte("Info: upload success: " + path + ".\r\n"))
	waitKept(t, c, path)
	cl := serveCopy(t, c, path)
	if got := cl.frames()[0].f; string(got.Payload) != md5Hex(data) {
		t.Fatalf("served B1 %q, want the client's MD5 %s", got.Payload, md5Hex(data))
	}
	if !bytes.Equal(cl.file, data) {
		t.Fatalf("served %d bytes, want the %d uploaded", len(cl.file), len(data))
	}
	if !cl.gotText("Info: download success: " + path + ".") {
		t.Fatal("no download success text after serving the copy")
	}
}

func TestUploadCopyNotKeptWithoutSuccess(t *testing.T) {
	c := newTestUploads(t, t.TempDir())
	data := testData(1000)
	const path = "/sd/gcodes/a.nc"
	stage(t, c, path, data, md5Hex(data), 8192)
	// Decompression failed: progress, an error, never the success text.
	c.NoteText([]byte("#Info: decompart = 1\r\n"))
	c.NoteText([]byte("error: decompress failed\r\n"))
	c.NoteText([]byte("Info: upload success: /sd/gcodes/other.nc.\r\n"))
	time.Sleep(3 * c.quiet)
	c.NoteText([]byte("Info: upload success: " + path + ".\r\n"))
	time.Sleep(100 * time.Millisecond)
	if isKept(t, c, path) {
		t.Fatal("kept an upload the machine never confirmed in time")
	}
	if names := dataFiles(t, c); len(names) != 0 {
		t.Fatalf("files dir holds %v, want nothing", names)
	}
}

func TestUploadCopyKeptAfterLongProgressGap(t *testing.T) {
	// Longer than the old fixed 5 s wait, shorter than DecompressQuiet: the
	// link still counts the upload as decompressing.
	const gap = 6 * time.Second
	if quiet := machine.DefaultConfig().DecompressQuiet; gap >= quiet {
		t.Fatalf("gap %v not below DecompressQuiet %v", gap, quiet)
	}
	c := NewUploadCopies(t.TempDir(), machine.DefaultConfig().DecompressQuiet, slog.New(slog.DiscardHandler))
	data := testData(1000)
	const path = "/sd/gcodes/a.nc"
	stage(t, c, path, data, md5Hex(data), 8192)
	c.NoteText([]byte("#Info: decompart = 11\r\n"))
	time.Sleep(gap)
	c.NoteText([]byte("Info: upload success: " + path + ".\r\n"))
	waitKept(t, c, path)
}

func TestUploadCopyIncompleteNotKept(t *testing.T) {
	c := newTestUploads(t, t.TempDir())
	data := testData(20000)
	w := c.newWriter("/sd/gcodes/a.nc", md5Hex(data), len(data), 8192, 3)
	w.write(3, data[16384:])
	w.write(1, data[:8192])
	if w.complete() {
		t.Fatal("writer complete with packet 2 missing")
	}
	c.discard(w)
	if names := dataFiles(t, c); len(names) != 0 {
		t.Fatalf("files dir holds %v after discard", names)
	}
}

func dataFiles(t *testing.T, c *UploadCopies) []string {
	t.Helper()
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		if e.Name() != indexFile {
			names = append(names, e.Name())
		}
	}
	return names
}

func TestUploadCopyLzReloadedAfterRestart(t *testing.T) {
	dir := t.TempDir()
	c := newTestUploads(t, dir)
	compressed := testData(9000)
	plainMD5 := md5Hex([]byte("the uncompressed G-code"))
	// The client uploads x.nc.lz; the firmware announces the name without .lz.
	w := c.newWriter(NormalizePath("/sd/gcodes/x\x01y.nc.lz", true), plainMD5, len(compressed), 8192, 2)
	w.write(1, compressed[:8192])
	w.write(2, compressed[8192:])
	c.arm(w)
	c.NoteText([]byte("Info: upload success: /sd/gcodes/x y.nc.\r\n"))
	waitKept(t, c, "/sd/gcodes/x y.nc")

	again := newTestUploads(t, dir)
	cl := serveCopy(t, again, NormalizePath("/sd/gcodes/x\x01y.nc", false))
	if !bytes.Equal(cl.file, compressed) {
		t.Fatal("restarted copy served other bytes than uploaded")
	}
	if got := cl.frames()[0].f; string(got.Payload) != plainMD5 {
		t.Fatalf("served B1 %q, want the stored MD5 %s", got.Payload, plainMD5)
	}
}

func TestUploadCopyCorruptedFileDroppedAtLoad(t *testing.T) {
	dir := t.TempDir()
	c := newTestUploads(t, dir)
	good, bad := testData(3000), testData(4000)
	for path, data := range map[string][]byte{"/sd/gcodes/good.nc": good, "/sd/gcodes/bad.nc": bad} {
		stage(t, c, path, data, md5Hex(data), 8192)
		c.NoteText([]byte("Info: upload success: " + path + ".\r\n"))
		waitKept(t, c, path)
	}
	name := c.entries[c.find("/sd/gcodes/bad.nc")].File
	if err := os.WriteFile(filepath.Join(c.dir, name), []byte("bit rot"), 0o600); err != nil {
		t.Fatal(err)
	}
	// A temp file a power cut left behind is cleaned up too.
	if err := os.WriteFile(filepath.Join(c.dir, "upload-123"+tmpSuffix), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	again := newTestUploads(t, dir)
	if isKept(t, again, "/sd/gcodes/bad.nc") {
		t.Fatal("corrupted copy kept after load")
	}
	if !isKept(t, again, "/sd/gcodes/good.nc") {
		t.Fatal("intact copy dropped at load")
	}
	if names := dataFiles(t, again); len(names) != 1 {
		t.Fatalf("files dir holds %v, want only the intact copy", names)
	}
}

func TestUploadCopyFilesPrivate(t *testing.T) {
	c := newTestUploads(t, t.TempDir())
	data := testData(100)
	stage(t, c, "/sd/gcodes/a.nc", data, md5Hex(data), 8192)
	c.NoteText([]byte("Info: upload success: /sd/gcodes/a.nc.\r\n"))
	waitKept(t, c, "/sd/gcodes/a.nc")
	st, err := os.Stat(c.dir)
	if err != nil || st.Mode().Perm() != 0o700 {
		t.Fatalf("files dir mode %v, %v; want 0700", st.Mode().Perm(), err)
	}
	entries, _ := os.ReadDir(c.dir)
	for _, e := range entries {
		info, err := e.Info()
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("%s mode %v, %v; want 0600", e.Name(), info.Mode().Perm(), err)
		}
	}
}

func TestNormalizePath(t *testing.T) {
	for _, tc := range []struct {
		in       string
		isUpload bool
		want     string
	}{
		{"/sd/gcodes/a\x01b\x02c\x04d\x05e.nc", false, "/sd/gcodes/a b?c!d~e.nc"},
		{"/sd/gcodes/a.nc.lz", true, "/sd/gcodes/a.nc"},
		{"/sd/gcodes/a.nc.lz", false, "/sd/gcodes/a.nc.lz"},
		{"/sd/gcodes/my\x01job.nc.lz", true, "/sd/gcodes/my job.nc"},
	} {
		if got := NormalizePath(tc.in, tc.isUpload); got != tc.want {
			t.Errorf("NormalizePath(%q, %v) = %q, want %q", tc.in, tc.isUpload, got, tc.want)
		}
	}
}

func keepAll(t *testing.T, c *UploadCopies, paths ...string) {
	t.Helper()
	for _, p := range paths {
		data := []byte("G0 X1 ; " + p)
		stage(t, c, p, data, md5Hex(data), 8192)
		c.NoteText([]byte("Info: upload success: " + p + ".\r\n"))
		waitKept(t, c, p)
	}
}

func TestUploadCopyForgetLine(t *testing.T) {
	const (
		target = "/sd/gcodes/job one.nc"
		other  = "/sd/gcodes/keep.nc"
		nested = "/sd/gcodes/sub/deep.nc"
	)
	for _, tc := range []struct {
		line   string
		forget []string
	}{
		{"rm /sd/gcodes/job\x01one.nc", []string{target}},
		{"mv /sd/gcodes/job\x01one.nc /sd/gcodes/renamed.nc", []string{target}},
		{"RM /sd/gcodes/sub", []string{nested}},
		{"rm /sd/gcodes", []string{target, other, nested}},
		{"rm job\x01one.nc", []string{target}},
		{"mv deep.nc x.nc", []string{nested}},
		{"time\nrm /sd/gcodes/keep.nc", []string{other}},
		{"rm /SD/GCODES/JOB\x01ONE.NC", []string{target}},
		{"rm /sd/GCodes/Sub", []string{nested}},
		{"rm KEEP.NC", []string{other}},
		{"rm /sd/gcodes/job", nil},
		{"ls /sd/gcodes/job\x01one.nc", nil},
		{"echo rm /sd/gcodes/keep.nc", nil},
	} {
		t.Run(tc.line, func(t *testing.T) {
			c := newTestUploads(t, t.TempDir())
			keepAll(t, c, target, other, nested)
			c.ForgetLine(tc.line)
			for _, p := range []string{target, other, nested} {
				ok := isKept(t, c, p)
				if want := !strings.Contains(strings.Join(tc.forget, "|"), p); ok != want {
					t.Errorf("after %q, %s kept = %v, want %v", tc.line, p, ok, want)
				}
			}
		})
	}
}

func TestUploadCopyForgetRemovesFile(t *testing.T) {
	c := newTestUploads(t, t.TempDir())
	keepAll(t, c, "/sd/gcodes/a.nc")
	c.Forget("/sd/gcodes/a.nc")
	if names := dataFiles(t, c); len(names) != 0 {
		t.Fatalf("files dir holds %v after forget", names)
	}
	if isKept(t, newTestUploads(t, filepath.Dir(c.dir)), "/sd/gcodes/a.nc") {
		t.Fatal("forgotten copy back after restart")
	}
}

func TestUploadCopyForgetUnlessMD5(t *testing.T) {
	c := newTestUploads(t, t.TempDir())
	keepAll(t, c, "/sd/gcodes/a.nc")
	md5, _ := keptMD5(t, c, "/sd/gcodes/a.nc")
	c.forgetUnlessMD5("/sd/gcodes/a.nc", strings.ToUpper(md5))
	if !isKept(t, c, "/sd/gcodes/a.nc") {
		t.Fatal("forgotten although the machine's MD5 matches")
	}
	c.forgetUnlessMD5("/sd/gcodes/a.nc", md5Hex([]byte("changed elsewhere")))
	if isKept(t, c, "/sd/gcodes/a.nc") {
		t.Fatal("kept although the machine's MD5 differs")
	}
}

func TestUploadCopyCapEvictsOldestFirst(t *testing.T) {
	c := newTestUploads(t, t.TempDir())
	c.limit = 10000
	for i, p := range []string{"/sd/gcodes/1.nc", "/sd/gcodes/2.nc", "/sd/gcodes/3.nc"} {
		data := testData(4000 + i)
		stage(t, c, p, data, md5Hex(data), 8192)
		c.NoteText([]byte("Info: upload success: " + p + ".\r\n"))
		waitKept(t, c, p)
	}
	if isKept(t, c, "/sd/gcodes/1.nc") {
		t.Fatal("oldest copy kept beyond the cap")
	}
	for _, p := range []string{"/sd/gcodes/2.nc", "/sd/gcodes/3.nc"} {
		if !isKept(t, c, p) {
			t.Fatalf("%s evicted, want only the oldest gone", p)
		}
	}
	if w := c.newWriter("/sd/gcodes/huge.nc", md5Hex(nil), 10001, 8192, 2); w != nil {
		c.discard(w)
		t.Fatal("writer made for a file larger than the cap")
	}
	if names := dataFiles(t, c); len(names) != 2 {
		t.Fatalf("files dir holds %v, want the two kept copies", names)
	}
}

func TestUploadCopyConfigPathNotKept(t *testing.T) {
	c := newTestUploads(t, t.TempDir())
	if w := c.newWriter(ConfigPath, md5Hex(configData), len(configData), 8192, 3); w != nil {
		c.discard(w)
		t.Fatal("writer made for config.txt, which the config copy covers")
	}
}

func TestUploadCopyUnusableDirKeepsNothing(t *testing.T) {
	file := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	c := newTestUploads(t, file)
	if w := c.newWriter("/sd/gcodes/a.nc", md5Hex(nil), 10, 8192, 1); w != nil {
		t.Fatal("writer made without a usable state dir")
	}
	cl := newDownloadClient()
	if served, err := c.Serve(context.Background(), cl, "/sd/gcodes/a.nc"); served || err != nil {
		t.Fatalf("Serve = %v, %v; want not served", served, err)
	}
}

func TestUploadCopyLookupIgnoresCase(t *testing.T) {
	c := newTestUploads(t, t.TempDir())
	keepAll(t, c, "/sd/gcodes/Job.nc")
	if !isKept(t, c, "/SD/gcodes/job.NC") {
		t.Fatal("copy not found under another case; the SD card ignores case")
	}
	serveCopy(t, c, "/sd/gcodes/JOB.nc")
}

func TestUploadCopyAmbiguousEscapeNotKept(t *testing.T) {
	c := newTestUploads(t, t.TempDir())
	// 0x03 is & for Community and * for the official controller.
	if w := c.newWriter(NormalizePath("/sd/gcodes/a\x03b.nc", true), md5Hex(nil), 10, 8192, 1); w != nil {
		c.discard(w)
		t.Fatal("writer made for a path whose name the controllers disagree on")
	}
}

func TestUploadCopyWriteFailureRemovesTempFile(t *testing.T) {
	c := newTestUploads(t, t.TempDir())
	data := testData(20000)
	w := c.newWriter("/sd/gcodes/a.nc", md5Hex(data), len(data), 8192, 3)
	w.write(1, data[:8192])
	// The disk goes away mid-upload.
	if err := w.f.Close(); err != nil {
		t.Fatal(err)
	}
	w.write(2, data[8192:16384])
	if names := dataFiles(t, c); len(names) != 0 {
		t.Fatalf("files dir holds %v after a failed write, want the temp file gone", names)
	}
	w.write(3, data[16384:])
	if w.complete() {
		t.Fatal("writer complete after a failed write")
	}
}

func TestUploadCopyKeptWhenSuccessTextHasNewline(t *testing.T) {
	h := newHarness(t, fakemachine.Options{Firmware: fakemachine.Community220})
	data := testData(1000)
	// The B0 ends in `\n`, which Community Firmware echoes in its success
	// text before the `.`.
	if err := h.upload(newUploadClient(data, 8192), 1); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	waitKept(t, h.uploads, uploadPath)
	h.m.StartJob(uploadPath)
	h.waitFor(eventually, "Run status", func() bool { return h.cache.State() == "Run" })
	cl := newDownloadClient()
	if _, err := h.relay.Download(context.Background(), 2, cl, downloadB0(uploadPath)); !errors.Is(err, ErrRefused) {
		t.Fatalf("Download during the job = %v, want ErrRefused", err)
	}
	if served := serveCopy(t, h.uploads, uploadPath); !bytes.Equal(served.file, data) {
		t.Fatalf("served %d bytes, want the %d uploaded", len(served.file), len(data))
	}
}
