package trace

import (
	"bufio"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

var fixedTime = time.Date(2026, 11, 18, 10, 20, 30, 123456000, time.UTC)

func openTest(t *testing.T, path string, maxSize int64) *Tracer {
	t.Helper()
	tr, err := open(path, slog.New(slog.DiscardHandler), maxSize)
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	return lines
}

func TestLineFormat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.log")
	tr := openTest(t, path, DefaultMaxSize)
	tr.Frame(fixedTime, DirWrite, "7", frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte("G28\n")})
	tr.Frame(fixedTime, DirRead, OriginMachine, frame.Text("ok \"x\"\r\n"))
	tr.Frame(fixedTime, DirWrite, OriginGateway, frame.Frame{Type: frame.TypeCtrlSingle, Payload: []byte{'?'}})
	tr.Close()

	want := []string{
		`2026-11-18T10:20:30.123456000Z > 7 A2 4 "G28\n"`,
		`2026-11-18T10:20:30.123456000Z < machine 90 8 "ok \"x\"\r\n"`,
		`2026-11-18T10:20:30.123456000Z > gateway A1 1 "?"`,
	}
	got := readLines(t, path)
	if len(got) != len(want) {
		t.Fatalf("got %d lines %q, want %d", len(got), got, len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("line %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestEveryBFramePayloadIsHex(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.log")
	tr := openTest(t, path, DefaultMaxSize)
	for typ := byte(frame.TypeFileStart); typ <= frame.TypeFileRetry; typ++ {
		tr.Frame(fixedTime, DirRead, OriginMachine, frame.Frame{Type: typ, Payload: []byte{0x01, 0xab, 'A'}})
	}
	tr.Close()

	got := readLines(t, path)
	if len(got) != 7 {
		t.Fatalf("got %d lines, want 7: %q", len(got), got)
	}
	for _, l := range got {
		if !strings.HasSuffix(l, " 3 01ab41") {
			t.Errorf("B-frame line %q does not end with a hex payload", l)
		}
	}
}

func TestEmptyBFramePayloadIsMarked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.log")
	tr := openTest(t, path, DefaultMaxSize)
	tr.Frame(fixedTime, DirWrite, OriginGateway, frame.Frame{Type: frame.TypeFileCancel})
	tr.Close()

	got := readLines(t, path)
	want := `2026-11-18T10:20:30.123456000Z > gateway B5 0 -`
	if len(got) != 1 || got[0] != want {
		t.Fatalf("got %q, want [%q]", got, want)
	}
}

func TestRawLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.log")
	tr := openTest(t, path, DefaultMaxSize)
	tr.Raw(fixedTime, DirRead, OriginMachine, []byte("echo\x00\n"))
	tr.Close()

	got := readLines(t, path)
	want := `2026-11-18T10:20:30.123456000Z < machine RAW 6 "echo\x00\n"`
	if len(got) != 1 || got[0] != want {
		t.Fatalf("got %q, want [%q]", got, want)
	}
}

func TestFileModeIs0600(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.log")
	tr := openTest(t, path, DefaultMaxSize)
	tr.Close()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v, want 0600", st.Mode().Perm())
	}
}

func TestRotationKeepsOneOldFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "trace.log")
	const limit = 400
	tr := openTest(t, path, limit)
	for range 100 {
		tr.Frame(fixedTime, DirWrite, "1", frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte("G1 X1\n")})
	}
	tr.Close()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("files = %v, want trace.log and trace.log.1", entries)
	}
	for _, p := range []string{path, path + ".1"} {
		st, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if st.Size() > limit {
			t.Errorf("%s is %d bytes, over the %d limit", p, st.Size(), limit)
		}
		if st.Mode().Perm() != 0o600 {
			t.Errorf("%s mode = %v, want 0600", p, st.Mode().Perm())
		}
	}
	if len(readLines(t, path)) == 0 {
		t.Error("current file is empty after rotation")
	}
}

func TestOffIsANilTracer(t *testing.T) {
	tr, err := Open("", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if tr != nil {
		t.Fatalf("Open(\"\") = %v, want nil tracer", tr)
	}
	tr.Frame(fixedTime, DirWrite, OriginGateway, frame.Text("x"))
	tr.FailedWrite(fixedTime, OriginGateway, frame.Text("x"))
	tr.Raw(fixedTime, DirRead, OriginMachine, []byte("x"))
	tr.Close()
}

func TestFailedWriteIsMarked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.log")
	tr := openTest(t, path, DefaultMaxSize)
	tr.FailedWrite(fixedTime, "3", frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte("G0\n")})
	tr.Close()

	got := readLines(t, path)
	want := `2026-11-18T10:20:30.123456000Z > 3 A2 3 "G0\n" ERR`
	if len(got) != 1 || got[0] != want {
		t.Fatalf("got %q, want [%q]", got, want)
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	tr := openTest(t, filepath.Join(t.TempDir(), "trace.log"), DefaultMaxSize)
	tr.Close()
	tr.Close()
}

func TestExistingFileIsTightenedTo0600(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.log")
	if err := os.WriteFile(path, []byte("old\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	tr := openTest(t, path, DefaultMaxSize)
	tr.Close()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v, want 0600", st.Mode().Perm())
	}
}

// countLog counts the records it receives.
type countLog struct {
	slog.Handler
	n *atomic.Int64
}

func (c countLog) Enabled(context.Context, slog.Level) bool { return true }
func (c countLog) Handle(context.Context, slog.Record) error {
	c.n.Add(1)
	return nil
}

func TestLostDirectoryDoesNotFloodTheLog(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "gone")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "trace.log")
	var records atomic.Int64
	tr, err := open(path, slog.New(countLog{n: &records}), 200)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	const total = 500
	for range total {
		tr.Frame(fixedTime, DirWrite, "1", frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte("G1 X1\n")})
	}
	tr.Close()

	if n := records.Load(); n > 8 {
		t.Errorf("%d log records for one lost directory, want a handful", n)
	}
	if lost := tr.WriteFailures(); lost == 0 || lost >= total {
		t.Errorf("WriteFailures() = %d, want some but not all of %d lines", lost, total)
	}
}

func TestFailedRotationDoesNotFloodTheLogOrExceedTheLimit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "trace.log")
	// A directory at path.1 makes every rename of the file fail.
	if err := os.Mkdir(path+rotatedSuffix, 0o700); err != nil {
		t.Fatal(err)
	}
	const limit = 200
	var records atomic.Int64
	tr, err := open(path, slog.New(countLog{n: &records}), limit)
	if err != nil {
		t.Fatal(err)
	}
	const total = 500
	for range total {
		tr.Frame(fixedTime, DirWrite, "1", frame.Frame{Type: frame.TypeCtrlMulti, Payload: []byte("G1 X1\n")})
	}
	tr.Close()

	if n := records.Load(); n > 8 {
		t.Errorf("%d log records for a failing rotation, want a handful", n)
	}
	if lost := tr.WriteFailures(); lost == 0 || lost >= total {
		t.Errorf("WriteFailures() = %d, want some but not all of %d lines", lost, total)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() > limit {
		t.Errorf("file is %d bytes, over the %d limit", st.Size(), limit)
	}
}

func TestFullChannelDropsAndCounts(t *testing.T) {
	// No writer goroutine, so the channel stays full.
	tr := &Tracer{lines: make(chan entry, 2)}
	for range 5 {
		tr.Frame(fixedTime, DirWrite, OriginGateway, frame.Text("x"))
	}
	if got := tr.Dropped(); got != 3 {
		t.Fatalf("Dropped() = %d, want 3", got)
	}
}

func TestOpenFailsOnUnwritablePath(t *testing.T) {
	if _, err := Open(filepath.Join(t.TempDir(), "missing", "trace.log"), slog.New(slog.DiscardHandler)); err == nil {
		t.Fatal("Open succeeded in a missing directory")
	}
}
