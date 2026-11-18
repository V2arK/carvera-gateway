package files

import (
	"bytes"
	"context"
	"encoding/binary"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

// configData spans three 8192-byte client packets.
var configData = bytes.Repeat([]byte("sd.config_line 1\n"), 20000/len("sd.config_line 1\n"))

func newTestCopy(t *testing.T, dir string) *ConfigCopy {
	t.Helper()
	return NewConfigCopy(dir, slog.New(slog.DiscardHandler))
}

func remember(c *ConfigCopy, data []byte) {
	c.Remember(data, md5Hex(data), c.Generation())
}

func checkCopy(t *testing.T, c *ConfigCopy, want []byte) {
	t.Helper()
	got, ok := c.MD5()
	if want == nil {
		if ok {
			t.Fatalf("copy holds MD5 %s, want none", got)
		}
		return
	}
	if !ok || got != md5Hex(want) {
		t.Fatalf("copy MD5 = %q, %v; want %s", got, ok, md5Hex(want))
	}
}

func TestConfigCopyPersistsAcrossInstances(t *testing.T) {
	dir := t.TempDir()
	remember(newTestCopy(t, dir), configData)
	raw, err := os.ReadFile(filepath.Join(dir, configCopyFile))
	if err != nil {
		t.Fatalf("read persisted copy: %v", err)
	}
	if want := append([]byte(md5Hex(configData)+"\n"), configData...); !bytes.Equal(raw, want) {
		t.Fatalf("persisted file is %d bytes, want MD5 line then the %d config bytes", len(raw), len(configData))
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Fatalf("state dir holds %d entries, want only the copy", len(entries))
	}
	c := newTestCopy(t, dir)
	checkCopy(t, c, configData)
	cl := newDownloadClient()
	if served, err := c.Serve(context.Background(), cl); !served || err != nil {
		t.Fatalf("Serve = %v, %v; want served", served, err)
	}
	if !bytes.Equal(cl.file, configData) {
		t.Fatalf("loaded copy served %d bytes, want the %d remembered", len(cl.file), len(configData))
	}
}

func TestConfigCopyIgnoresBadFile(t *testing.T) {
	for name, raw := range map[string][]byte{
		"header mismatch": append([]byte(md5Hex([]byte("other"))+"\n"), configData...),
		"corrupt bytes":   append([]byte(md5Hex(configData)+"\n"), configData[:len(configData)-1]...),
		"no header":       configData,
		"empty file":      []byte(md5Hex(nil) + "\n"),
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, configCopyFile), raw, 0o600); err != nil {
				t.Fatal(err)
			}
			checkCopy(t, newTestCopy(t, dir), nil)
		})
	}
}

func TestConfigCopyUnusableDirKeepsMemory(t *testing.T) {
	notDir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notDir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, dir := range map[string]string{"not a directory": notDir, "empty": ""} {
		t.Run(name, func(t *testing.T) {
			c := newTestCopy(t, dir)
			remember(c, configData)
			checkCopy(t, c, configData)
			c.Forget()
			checkCopy(t, c, nil)
		})
	}
}

func TestConfigCopyForgetClearsMemoryWhenFileStays(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	dir := t.TempDir()
	c := newTestCopy(t, dir)
	remember(c, configData)
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	c.Forget()
	checkCopy(t, c, nil)
	cl := newDownloadClient()
	if served, _ := c.Serve(context.Background(), cl); served {
		t.Fatal("forgotten copy was served")
	}
}

func TestConfigCopyForgetRemovesFile(t *testing.T) {
	dir := t.TempDir()
	c := newTestCopy(t, dir)
	remember(c, configData)
	c.Forget()
	if _, err := os.Stat(filepath.Join(dir, configCopyFile)); !os.IsNotExist(err) {
		t.Fatalf("copy file after Forget: %v", err)
	}
	checkCopy(t, newTestCopy(t, dir), nil)
}

func TestConfigCopyDropsStaleRemember(t *testing.T) {
	c := newTestCopy(t, t.TempDir())
	gen := c.Generation()
	c.Forget()
	c.Remember(configData, md5Hex(configData), gen)
	checkCopy(t, c, nil)
}

func TestConfigCopyRejectsEmptyOrMismatchedBytes(t *testing.T) {
	c := newTestCopy(t, t.TempDir())
	c.Remember(nil, md5Hex(nil), c.Generation())
	checkCopy(t, c, nil)
	c.Remember(configData, md5Hex([]byte("other")), c.Generation())
	checkCopy(t, c, nil)
}

func TestIsConfigPath(t *testing.T) {
	for _, tc := range []struct {
		path     string
		isUpload bool
		want     bool
	}{
		{"/sd/config.txt", false, true},
		{"/sd/config.txt", true, true},
		{"/sd/config.txt.lz", true, true},
		{"/sd/config.txt.lz", false, false},
		{"/sd/config.txt.lz.lz", true, false},
		{"/sd/gcodes/config.txt", false, false},
		{"/sd/config.txt.bak", false, false},
		// Escaped spaces (0x01) and `?` (0x02) are other names.
		{"/sd/config.txt\x01", false, false},
		{"/sd/\x02config.txt", false, false},
		{"/sd/config\x01.txt", false, false},
	} {
		if got := IsConfigPath(tc.path, tc.isUpload); got != tc.want {
			t.Errorf("IsConfigPath(%q, %v) = %v, want %v", tc.path, tc.isUpload, got, tc.want)
		}
	}
}

func TestForgetsConfig(t *testing.T) {
	for _, tc := range []struct {
		line string
		want bool
	}{
		{"config-set sd a b", true},
		{"CONFIG-SET x y", true},
		{"config-restore", true},
		{"enable_4th_hd", true},
		{"disable_4th_hd", true},
		{"mv /sd/x /sd/config.txt -e", true},
		{"rm /sd/config.txt", true},
		{"config-default", false},
		{"config-get sd a", false},
		{"rm /sd/gcodes/a.nc", false},
		{"G0 X1", false},
		// The firmware runs every line of a multi-line A2.
		{"G0 X1\nconfig-set sd a b", true},
		{"mv /sd/a /sd/b\nrm /sd/config.txt", true},
		{"rm /sd/gcodes/a.nc\nconfig.txt", false},
	} {
		if got := ForgetsConfig(tc.line); got != tc.want {
			t.Errorf("ForgetsConfig(%q) = %v, want %v", tc.line, got, tc.want)
		}
	}
}

func TestConfigCopyServe(t *testing.T) {
	c := newTestCopy(t, t.TempDir())
	remember(c, configData)
	cl := newDownloadClient()
	cl.retrySeq = 2
	if served, err := c.Serve(context.Background(), cl); !served || err != nil {
		t.Fatalf("Serve = %v, %v; want served", served, err)
	}
	if !bytes.Equal(cl.file, configData) {
		t.Fatalf("client reassembled %d bytes, want %d identical", len(cl.file), len(configData))
	}
	got := cl.frames()
	if got[0].f.Type != frame.TypeFileMD5 || string(got[0].f.Payload) != md5Hex(configData) {
		t.Fatalf("first frame %x %q, want B1 with the copy's MD5", got[0].f.Type, got[0].f.Payload)
	}
	view := got[1].f
	if view.Type != frame.TypeFileView || binary.BigEndian.Uint32(view.Payload) != 3 || binary.BigEndian.Uint16(view.Payload[4:]) != 8192 {
		t.Fatalf("second frame %x %x, want B2 3,8192", view.Type, view.Payload)
	}
	seq2 := 0
	for _, g := range got {
		if g.f.Type == frame.TypeFileData && seqOf(g.f) == 2 {
			seq2++
		}
	}
	if seq2 != 2 {
		t.Fatalf("client got B3 seq 2 %d times, want twice after its B6", seq2)
	}
	last := got[len(got)-2:]
	if last[0].f.Type != frame.TypeFileEnd || string(last[0].f.Payload) != "ok\r\n" ||
		last[1].f.Type != frame.TypeText || string(last[1].f.Payload) != "Info: download success: /sd/config.txt.\r\n" {
		t.Fatalf("client's last frames %v, want B4 ok then the success text", last)
	}
}

func TestConfigCopyServeEndsOnClientCancel(t *testing.T) {
	c := newTestCopy(t, t.TempDir())
	remember(c, configData)
	cl := newDownloadClient()
	cl.cachedMD5 = md5Hex(configData)
	if served, err := c.Serve(context.Background(), cl); !served || err != nil {
		t.Fatalf("Serve = %v, %v; want served", served, err)
	}
	if got := cl.frames(); len(got) != 1 || got[0].f.Type != frame.TypeFileMD5 {
		t.Fatalf("client got %v, want only B1", got)
	}
}

func TestConfigCopyServeWithoutCopy(t *testing.T) {
	cl := newDownloadClient()
	if served, err := newTestCopy(t, t.TempDir()).Serve(context.Background(), cl); served || err != nil {
		t.Fatalf("Serve = %v, %v; want not served", served, err)
	}
	if got := cl.frames(); len(got) != 0 {
		t.Fatalf("client got %v, want nothing", got)
	}
}

func TestConfigCopyRemovesLeftoverTempFiles(t *testing.T) {
	dir := t.TempDir()
	remember(newTestCopy(t, dir), configData)
	for _, name := range []string{configCopyFile + ".tmp123", configCopyFile + ".probe456"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("partial"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	checkCopy(t, newTestCopy(t, dir), configData)
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != configCopyFile {
		t.Fatalf("state dir holds %v, want only %s", entries, configCopyFile)
	}
}

func TestConfigCopyServeFailureCancelsClient(t *testing.T) {
	c := newTestCopy(t, t.TempDir())
	remember(c, configData)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cl := newDownloadClient()
	if served, err := c.Serve(ctx, cl); !served || err == nil {
		t.Fatalf("Serve = %v, %v; want served with an error", served, err)
	}
	got := cl.frames()
	if len(got) != 2 || got[0].f.Type != frame.TypeFileMD5 || got[1].f.Type != frame.TypeFileCancel {
		t.Fatalf("client got %v, want B1 then B5", got)
	}
}
