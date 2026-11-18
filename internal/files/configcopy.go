package files

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/V2arK/carvera-gateway/internal/frame"
)

// ConfigPath is the file every controller downloads when it connects.
const ConfigPath = "/sd/config.txt"

const (
	// configCopyFile holds the MD5 line, a newline and the bytes.
	configCopyFile = "config.txt.copy"
	// tmpSuffix and probeSuffix name the temp files beside configCopyFile.
	tmpSuffix   = ".tmp"
	probeSuffix = ".probe"
	// lzSuffix marks a compressed upload; the firmware stores it under the
	// name without the suffix once decompressed (protocol.md §3).
	lzSuffix = ".lz"
	// configSuccessText is what the firmware prints after a completed
	// download of ConfigPath (Player.cpp:1689).
	configSuccessText = "Info: download success: " + ConfigPath + ".\r\n"
)

// ConfigCopy is the last config.txt seen in a relayed download, served only
// when a config download would otherwise be refused (design.md "Config
// file"). It is safe for concurrent use.
type ConfigCopy struct {
	log *slog.Logger
	// dir is the state directory, or "" when the copy lives in memory only.
	dir string

	mu   sync.Mutex
	data []byte
	md5  string
	// gen counts Forget calls, so a download that began before a forget
	// cannot remember the content the forget was about.
	gen uint64
}

// NewConfigCopy loads the copy persisted in dir. If dir cannot be used the
// copy is kept in memory only.
func NewConfigCopy(dir string, log *slog.Logger) *ConfigCopy {
	c := &ConfigCopy{log: log}
	if err := probeDir(dir); err != nil {
		log.Warn("state dir unusable; config copy kept in memory only", "dir", dir, "err", err)
		return c
	}
	c.dir = dir
	c.removeLeftovers()
	c.load()
	return c
}

// removeLeftovers deletes temp and probe files a crash or power cut left
// behind; nothing else ever cleans them up.
func (c *ConfigCopy) removeLeftovers() {
	for _, pattern := range []string{configCopyFile + tmpSuffix + "*", configCopyFile + probeSuffix + "*"} {
		names, err := filepath.Glob(filepath.Join(c.dir, pattern))
		if err != nil {
			c.log.Warn("cannot list leftover config copy files", "err", err)
			continue
		}
		for _, name := range names {
			if err := os.Remove(name); err != nil {
				c.log.Warn("cannot delete leftover config copy file", "path", name, "err", err)
			}
		}
	}
}

// probeDir checks that dir exists, or can be created, and takes a file. A
// copy that could be read but not deleted would outlive a Forget, so a
// read-only dir is not used at all.
func probeDir(dir string) error {
	if dir == "" {
		return errors.New("no state dir given")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, configCopyFile+probeSuffix+"*")
	if err != nil {
		return err
	}
	f.Close()
	return os.Remove(f.Name())
}

func (c *ConfigCopy) path() string { return filepath.Join(c.dir, configCopyFile) }

func (c *ConfigCopy) load() {
	raw, err := os.ReadFile(c.path())
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return
	case err != nil:
		c.log.Warn("cannot read config copy", "err", err)
		return
	}
	header, data, _ := bytes.Cut(raw, []byte("\n"))
	if len(data) == 0 || !strings.EqualFold(string(header), md5Hex(data)) {
		c.log.Warn("ignoring config copy whose bytes do not match its MD5", "path", c.path())
		return
	}
	c.data, c.md5 = data, string(header)
	c.log.Info("config copy loaded", "md5", c.md5, "bytes", len(data))
}

// Generation returns the current forget generation; capture it before the
// download's B0 reaches the machine and pass it to Remember.
func (c *ConfigCopy) Generation() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gen
}

// Remember stores data as the copy, unless a Forget happened since gen was
// captured, data is empty, or data does not have the MD5 the machine sent.
func (c *ConfigCopy) Remember(data []byte, md5 string, gen uint64) {
	if len(data) == 0 {
		return
	}
	// The firmware computes this MD5 fresh for config.txt; bytes that do not
	// match it were mangled on the way and would be served under its name.
	if !strings.EqualFold(md5, md5Hex(data)) {
		c.log.Warn("not remembering config whose bytes do not match the machine's MD5", "md5", md5)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if gen != c.gen {
		c.log.Info("not remembering config downloaded before it may have changed")
		return
	}
	if c.data != nil && strings.EqualFold(c.md5, md5) {
		// Every controller downloads config.txt on connect; rewriting the
		// same bytes would only wear the Pi's SD card.
		return
	}
	c.data, c.md5 = bytes.Clone(data), md5
	c.log.Info("config copy remembered", "md5", md5, "bytes", len(data))
	if c.dir == "" {
		return
	}
	if err := c.persist(); err != nil {
		c.log.Warn("cannot persist config copy; kept in memory", "err", err)
	}
}

// persist replaces the file atomically, so a power cut leaves the old copy
// or the new one, never a torn file.
func (c *ConfigCopy) persist() error {
	tmp, err := os.CreateTemp(c.dir, configCopyFile+tmpSuffix+"*")
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			tmp.Close()
			os.Remove(tmp.Name())
		}
	}()
	if _, err := tmp.WriteString(c.md5 + "\n"); err != nil {
		return err
	}
	if _, err := tmp.Write(c.data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), c.path()); err != nil {
		return err
	}
	committed = true
	return syncDir(c.dir)
}

// syncDir makes a rename in dir durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Forget drops the copy from memory and disk; the memory copy goes even if
// the file cannot be removed.
func (c *ConfigCopy) Forget() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gen++
	c.clear()
}

// forgetUnlessMD5 drops a copy that the machine's B1 shows is outdated. It
// keeps the generation: the download that saw the B1 may remember the
// content it is about to fetch.
func (c *ConfigCopy) forgetUnlessMD5(md5 string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.data != nil && !strings.EqualFold(c.md5, md5) {
		c.log.Info("config changed on the machine; forgetting the copy", "old", c.md5, "new", md5)
		c.clear()
	}
}

// clear drops the copy; c.mu must be held.
func (c *ConfigCopy) clear() {
	if c.data == nil {
		return
	}
	c.data, c.md5 = nil, ""
	c.log.Info("config copy forgotten")
	if c.dir == "" {
		return
	}
	err := os.Remove(c.path())
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		c.log.Warn("cannot delete config copy file; forgotten in memory only", "err", err)
	default:
		// Without this a power cut could bring the forgotten copy back.
		if err := syncDir(c.dir); err != nil {
			c.log.Warn("cannot make config copy deletion durable", "err", err)
		}
	}
}

// MD5 returns the copy's MD5, if a copy is held.
func (c *ConfigCopy) MD5() (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.md5, c.data != nil
}

// holds reports whether the copy is the content with md5.
func (c *ConfigCopy) holds(md5 string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.data != nil && strings.EqualFold(c.md5, md5)
}

func (c *ConfigCopy) snapshot() ([]byte, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.data, c.md5
}

// Serve answers a client's config download from the copy without the
// machine, as the firmware would over TCP (protocol.md §3 download). It
// reports false, having sent nothing, when no copy is held.
func (c *ConfigCopy) Serve(ctx context.Context, cl ClientIO) (bool, error) {
	data, md5 := c.snapshot()
	if data == nil {
		return false, nil
	}
	log := c.log.With("md5", md5)
	log.Info("serving config download from the copy")
	return true, serveStored(ctx, cl, log, bytes.NewReader(data), int64(len(data)), md5, configSuccessText)
}

// serveStored answers a download from stored bytes with the stored MD5. A
// client cancel (its own copy matched) is a success.
func serveStored(ctx context.Context, cl ClientIO, log *slog.Logger, src io.ReaderAt, size int64, md5, successText string) error {
	t := &transfer{c: cl, log: log}
	err := t.serveCopy(ctx, src, size, md5, successText)
	switch {
	case errors.Is(err, errClientCancelled):
		return nil
	case err != nil:
		// As the relay's finish does, so the client stops waiting at once;
		// a client that is gone just fails the send, which is logged.
		sendCancel(cl, log)
	}
	return err
}

func (t *transfer) serveCopy(ctx context.Context, src io.ReaderAt, size int64, md5, successText string) error {
	if err := t.sendClient(frame.Frame{Type: frame.TypeFileMD5, Payload: []byte(md5)}); err != nil {
		return err
	}
	total := uint32((size + clientPacket - 1) / clientPacket)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, err := t.recvClient()
		if err != nil {
			return err
		}
		switch f.Type {
		case frame.TypeFileView:
			err = t.sendClient(viewFrame(total, clientPacket))
		case frame.TypeFileData:
			n := uint32(0)
			if len(f.Payload) >= seqLen {
				n = binary.BigEndian.Uint32(f.Payload)
			}
			if n < 1 || n > total {
				t.log.Warn("ignoring client request outside the file", "seq", n, "total", total)
				continue
			}
			start := int64(n-1) * clientPacket
			chunk := make([]byte, min(clientPacket, size-start))
			// ReaderAt may report io.EOF with a full read at the end.
			if got, err := src.ReadAt(chunk, start); got != len(chunk) {
				return fmt.Errorf("reading stored copy at %d: %w", start, err)
			}
			err = t.sendClient(seqFrame(frame.TypeFileData, n, chunk))
		case frame.TypeFileEnd:
			if err := t.sendClient(frame.Frame{Type: frame.TypeFileEnd, Payload: fwOK}); err != nil {
				return err
			}
			return t.forward(frame.Text(successText))
		default:
			t.log.Debug("ignoring unexpected client frame", "type", f.Type)
		}
		if err != nil {
			return err
		}
	}
}

// IsConfigPath reports whether a B0 path names ConfigPath. An upload may
// carry the .lz suffix of a compressed file. ConfigPath contains none of the
// characters clients escape (protocol.md §2), so the escaped path equals it
// exactly when the unescaped one does.
func IsConfigPath(escapedPath string, isUpload bool) bool {
	if isUpload {
		escapedPath = strings.TrimSuffix(escapedPath, lzSuffix)
	}
	return escapedPath == ConfigPath
}

// configWriters are the commands that rewrite config.txt; config-default
// writes only config.default.
var configWriters = []string{"config-set", "config-restore", "enable_4th_hd", "disable_4th_hd"}

// ForgetsConfig reports whether line may change config.txt on the machine.
// The firmware runs every `\n`-separated line of an A2, so each is checked.
func ForgetsConfig(line string) bool {
	for l := range strings.SplitSeq(line, "\n") {
		fields := strings.Fields(l)
		if len(fields) == 0 {
			continue
		}
		cmd := strings.ToLower(fields[0])
		if slices.Contains(configWriters, cmd) ||
			((cmd == "mv" || cmd == "rm") && strings.Contains(l, "config.txt")) {
			return true
		}
	}
	return false
}

func md5Hex(b []byte) string {
	sum := md5.Sum(b)
	return hex.EncodeToString(sum[:])
}
