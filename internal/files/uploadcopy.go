package files

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// An app that did not start a job has no copy of the playing file, and the
// machine cannot be asked for it while the job runs, so the gateway keeps a
// copy of every file uploaded through it (docs/design.md "Files uploaded
// through the gateway").

const (
	// copiesDir is the subdirectory of the state dir holding the copies.
	copiesDir = "files"
	// indexFile lists the copies, oldest first.
	indexFile = "index.json"
	// dataSuffix names a kept copy's bytes; temp files use tmpSuffix.
	dataSuffix     = ".copy"
	uploadTempName = "upload-*" + tmpSuffix
	// copiesLimit caps the bytes kept on the Pi's SD card.
	copiesLimit = 200 << 20
	// successQuiet is how long an upload's bytes wait for the firmware's
	// success text, counted from the last packet or decompression progress
	// line: the link's follow-up route allows as long between them.
	successQuiet = 5 * time.Second
	// uploadSuccessPrefix and decompartPrefix are the firmware's texts after
	// an upload (Player.cpp:1444-1464,1094-1116).
	uploadSuccessPrefix = "Info: upload success: "
	decompartPrefix     = "#Info: decompart"
	successPathEnd      = ".\r\n"
	// ambiguousEscape is a path byte Community decodes as & and the official
	// controller as *, so the remote name it stands for is unknown.
	ambiguousEscape = '\x03'
)

// pathEscapes decodes the bytes clients put in place of characters the
// firmware's command parser would split on (protocol.md §2).
var pathEscapes = strings.NewReplacer("\x01", " ", "\x02", "?", "\x04", "!", "\x05", "~")

// NormalizePath decodes a client's escaped remote path; an upload's .lz
// suffix is removed, as the firmware stores the file under the plain name.
func NormalizePath(escaped string, isUpload bool) string {
	p := pathEscapes.Replace(escaped)
	if isUpload {
		p = strings.TrimSuffix(p, lzSuffix)
	}
	return p
}

// CopyInfo describes a kept copy.
type CopyInfo struct {
	MD5    string
	SHA256 string
	Size   int64
}

// copyRecord is one index entry; File is the copy's name in the dir.
type copyRecord struct {
	Path   string `json:"path"`
	MD5    string `json:"md5"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
	File   string `json:"file"`
}

// UploadCopies keeps the files uploaded through the gateway on disk. It is
// safe for concurrent use.
type UploadCopies struct {
	log *slog.Logger
	// dir is <state dir>/files, or "" when no copies can be kept.
	dir string
	// limit and quiet are copiesLimit and successQuiet; tests shrink them.
	limit int64
	quiet time.Duration

	mu      sync.Mutex
	entries []copyRecord
	next    uint64
	// pending is the finished upload waiting for the success text.
	pending *copyWriter
	timer   *time.Timer
}

// NewUploadCopies loads the copies kept under stateDir. If the dir cannot
// be used, no copies are kept: they are served from disk, never memory.
func NewUploadCopies(stateDir string, log *slog.Logger) *UploadCopies {
	c := &UploadCopies{log: log, limit: copiesLimit, quiet: successQuiet}
	dir := filepath.Join(stateDir, copiesDir)
	if err := probeDir(dir); err != nil {
		log.Warn("state dir unusable; uploaded files are not kept", "dir", dir, "err", err)
		return c
	}
	c.dir = dir
	c.load()
	return c
}

func (c *UploadCopies) load() {
	raw, err := os.ReadFile(filepath.Join(c.dir, indexFile))
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		c.log.Warn("cannot read upload copy index", "err", err)
	default:
		var recs []copyRecord
		if err := json.Unmarshal(raw, &recs); err != nil {
			c.log.Warn("ignoring unreadable upload copy index", "err", err)
		}
		for _, r := range recs {
			if err := c.verify(r); err != nil {
				c.log.Warn("dropping upload copy that fails its check", "path", r.Path, "err", err)
				continue
			}
			c.entries = append(c.entries, r)
		}
	}
	c.removeUnlisted()
	c.evict()
	if err := c.persist(); err != nil {
		c.log.Warn("cannot rewrite upload copy index", "err", err)
	}
	if len(c.entries) != 0 {
		c.log.Info("upload copies loaded", "count", len(c.entries))
	}
}

// verify checks a record's bytes against its size and SHA-256.
func (c *UploadCopies) verify(r copyRecord) error {
	if r.File == "" || filepath.Base(r.File) != r.File || !strings.HasSuffix(r.File, dataSuffix) {
		return fmt.Errorf("bad file name %q", r.File)
	}
	sum, size, err := hashFile(filepath.Join(c.dir, r.File))
	if err != nil {
		return err
	}
	if size != r.Size || sum != r.SHA256 {
		return errors.New("bytes do not match the recorded SHA-256")
	}
	var n uint64
	if _, err := fmt.Sscanf(r.File, "%d"+dataSuffix, &n); err == nil && n >= c.next {
		c.next = n + 1
	}
	return nil
}

func hashFile(name string) (string, int64, error) {
	f, err := os.Open(name)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// removeUnlisted deletes files no record names: temp files a crash left
// behind, copies dropped at load, and copies whose record never landed.
func (c *UploadCopies) removeUnlisted() {
	names, err := os.ReadDir(c.dir)
	if err != nil {
		c.log.Warn("cannot list upload copies", "err", err)
		return
	}
	for _, e := range names {
		if e.Name() == indexFile || c.isListed(e.Name()) {
			continue
		}
		c.removeFile(e.Name())
	}
}

func (c *UploadCopies) isListed(name string) bool {
	return slices.ContainsFunc(c.entries, func(r copyRecord) bool { return r.File == name })
}

func (c *UploadCopies) removeFile(name string) {
	if err := os.Remove(filepath.Join(c.dir, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		c.log.Warn("cannot delete upload copy file", "file", name, "err", err)
	}
}

// persist rewrites the index atomically; c.mu must be held or c unshared.
func (c *UploadCopies) persist() error {
	raw, err := json.Marshal(c.entries)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(c.dir, indexFile+"-*"+tmpSuffix)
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
	if _, err := tmp.Write(raw); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(c.dir, indexFile)); err != nil {
		return err
	}
	committed = true
	return syncDir(c.dir)
}

// find returns the index of path's record, or -1; c.mu must be held.
func (c *UploadCopies) find(p string) int {
	return slices.IndexFunc(c.entries, func(r copyRecord) bool { return samePath(r.Path, p) })
}

// Info describes the copy kept for a normalised path.
func (c *UploadCopies) Info(p string) (CopyInfo, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	i := c.find(p)
	if i < 0 {
		return CopyInfo{}, false
	}
	r := c.entries[i]
	return CopyInfo{MD5: r.MD5, SHA256: r.SHA256, Size: r.Size}, true
}

// Forget drops the copy of a normalised path and an upload of it still
// waiting for the success text.
func (c *UploadCopies) Forget(p string) {
	c.forgetMatching("forgotten", func(q string) bool { return samePath(q, p) })
}

// forgetUnlessMD5 drops path's copy when the machine's B1 for it differs:
// the file was changed by other means.
func (c *UploadCopies) forgetUnlessMD5(p, md5 string) {
	c.mu.Lock()
	i := c.find(p)
	isStale := i >= 0 && !strings.EqualFold(c.entries[i].MD5, md5)
	c.mu.Unlock()
	if isStale {
		c.forgetMatching("changed on the machine", func(q string) bool { return samePath(q, p) })
	}
}

// samePath compares remote paths as the SD card's FAT file system does,
// ignoring case; a false match only forgets more.
func samePath(a, b string) bool { return strings.EqualFold(a, b) }

// fileLines returns the fields of each `\n` line of text that is an mv or
// rm; the firmware runs every line.
func fileLines(text string) [][]string {
	var out [][]string
	for line := range strings.SplitSeq(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		if cmd := strings.ToLower(fields[0]); cmd == "mv" || cmd == "rm" {
			out = append(out, fields)
		}
	}
	return out
}

// MovesOrRemoves reports whether text has an mv or rm line.
func MovesOrRemoves(text string) bool { return len(fileLines(text)) != 0 }

// ForgetLine drops the copies an mv or rm line may move or delete: the path
// named, any file under a directory named, or, for a relative name, every
// copy with that file base name (the firmware resolves it against a current
// directory the gateway does not track).
func (c *UploadCopies) ForgetLine(text string) {
	for _, fields := range fileLines(text) {
		for _, arg := range fields[1:] {
			p := NormalizePath(arg, false)
			c.forgetMatching("named by "+fields[0], func(q string) bool {
				if !strings.HasPrefix(p, "/") {
					return samePath(path.Base(q), path.Base(p))
				}
				dir := strings.ToLower(strings.TrimSuffix(p, "/")) + "/"
				return samePath(q, p) || strings.HasPrefix(strings.ToLower(q), dir)
			})
		}
	}
}

func (c *UploadCopies) forgetMatching(reason string, match func(string) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if w := c.pending; w != nil && match(w.path) {
		c.dropPending()
		w.remove()
	}
	kept := c.entries[:0]
	var dropped []copyRecord
	for _, r := range c.entries {
		if match(r.Path) {
			dropped = append(dropped, r)
			continue
		}
		kept = append(kept, r)
	}
	if len(dropped) == 0 {
		return
	}
	clear(c.entries[len(kept):])
	c.entries = kept
	// The record goes first, so a crash leaves an unlisted file that the
	// next load deletes, never a record without its bytes.
	if err := c.persist(); err != nil {
		c.log.Warn("cannot persist upload copy index; forgotten in memory", "err", err)
	}
	for _, r := range dropped {
		c.log.Info("upload copy dropped", "path", r.Path, "reason", reason)
		c.removeFile(r.File)
	}
}

// Serve answers a download of a normalised path from its copy, as the
// firmware would. It reports false, having sent nothing, when no copy is
// kept.
func (c *UploadCopies) Serve(ctx context.Context, cl ClientIO, p string) (bool, error) {
	c.mu.Lock()
	i := c.find(p)
	if i < 0 {
		c.mu.Unlock()
		return false, nil
	}
	r := c.entries[i]
	// Open under the lock: a forget may delete the file right after, and
	// the open file stays readable until it is closed.
	f, err := os.Open(filepath.Join(c.dir, r.File))
	c.mu.Unlock()
	if err != nil {
		c.log.Warn("cannot open upload copy", "path", p, "err", err)
		return false, nil
	}
	defer f.Close()
	log := c.log.With("path", p, "md5", r.MD5)
	log.Info("serving download from the upload copy")
	return true, serveStored(ctx, cl, log, f, r.Size, r.MD5, downloadSuccessText(p))
}

func downloadSuccessText(p string) string { return "Info: download success: " + p + ".\r\n" }

// NoteText takes every machine text line. The success text keeps the
// upload waiting for it; decompression progress gives it more time. It runs
// on the link's goroutine, so the disk work goes elsewhere.
func (c *UploadCopies) NoteText(payload []byte) {
	switch {
	case bytes.HasPrefix(payload, []byte(uploadSuccessPrefix)):
		p := strings.TrimSuffix(string(payload[len(uploadSuccessPrefix):]), successPathEnd)
		go c.keep(p)
	case bytes.HasPrefix(payload, []byte(decompartPrefix)):
		go c.extend()
	}
}

func (c *UploadCopies) extend() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending != nil {
		c.timer.Reset(c.quiet)
	}
}

// keep turns the pending upload of p into a copy.
func (c *UploadCopies) keep(p string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	w := c.pending
	if w == nil || !samePath(w.path, p) {
		return
	}
	c.dropPending()
	r, err := w.commit(c.next)
	if err != nil {
		c.log.Warn("cannot keep upload copy", "path", p, "err", err)
		w.remove()
		return
	}
	c.next++
	if i := c.find(p); i >= 0 {
		c.removeFile(c.entries[i].File)
		c.entries = slices.Delete(c.entries, i, i+1)
	}
	c.entries = append(c.entries, r)
	c.evict()
	if err := c.persist(); err != nil {
		c.log.Warn("cannot persist upload copy index", "err", err)
	}
	c.log.Info("upload copy kept", "path", p, "md5", r.MD5, "bytes", r.Size)
}

// evict drops the oldest copies until the total fits the limit.
func (c *UploadCopies) evict() {
	var total int64
	for _, r := range c.entries {
		total += r.Size
	}
	for total > c.limit && len(c.entries) != 0 {
		r := c.entries[0]
		c.entries = slices.Delete(c.entries, 0, 1)
		total -= r.Size
		c.log.Info("upload copy evicted", "path", r.Path, "bytes", r.Size)
		c.removeFile(r.File)
	}
}

// arm makes w the upload waiting for the success text. A different upload
// still waiting has lost its text: only one transfer runs at a time.
func (c *UploadCopies) arm(w *copyWriter) {
	if w == nil || !w.complete() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if old := c.pending; old != nil && old != w {
		c.dropPending()
		old.remove()
	}
	if c.pending == w {
		c.timer.Reset(c.quiet)
		return
	}
	c.pending = w
	c.timer = time.AfterFunc(c.quiet, func() { c.expire(w) })
}

func (c *UploadCopies) expire(w *copyWriter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending != w {
		return
	}
	c.dropPending()
	c.log.Info("upload not confirmed by the machine; no copy kept", "path", w.path)
	w.remove()
}

// dropPending forgets the pending upload; c.mu must be held.
func (c *UploadCopies) dropPending() {
	c.pending = nil
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
}

// discard drops w unless it was kept; the relay calls it when an upload
// ends without the machine's B4.
func (c *UploadCopies) discard(w *copyWriter) {
	if w == nil {
		return
	}
	c.mu.Lock()
	if c.pending == w {
		c.dropPending()
	}
	c.mu.Unlock()
	w.remove()
}

// copyWriter writes one relayed upload into a temp file by offset, because
// clients send whichever packet is asked for.
type copyWriter struct {
	c      *UploadCopies
	path   string
	md5    string
	size   int64
	packet int

	mu      sync.Mutex
	f       *os.File
	written []bool
	missing int
	// isDone is set once the copy is kept or its temp file removed.
	isDone bool
}

// newWriter starts a copy of an upload of size bytes in total packets of
// packet bytes, or returns nil when it will not be kept: no usable dir, a
// file over the limit, config.txt, which the config copy covers, or a path
// with 0x03, which the two controllers decode differently (protocol.md §2).
func (c *UploadCopies) newWriter(p, md5 string, size, packet int, total uint32) *copyWriter {
	if c.dir == "" || size <= 0 || packet <= 0 || total == 0 || samePath(p, ConfigPath) ||
		strings.ContainsRune(p, ambiguousEscape) {
		return nil
	}
	if int64(size) > c.limit {
		c.log.Info("upload larger than the copy limit; not kept", "path", p, "bytes", size)
		return nil
	}
	f, err := os.CreateTemp(c.dir, uploadTempName)
	if err != nil {
		c.log.Warn("cannot start upload copy", "path", p, "err", err)
		return nil
	}
	return &copyWriter{c: c, path: p, md5: md5, size: int64(size), packet: packet, f: f,
		written: make([]bool, total), missing: int(total)}
}

// write stores client packet seq at its offset.
func (w *copyWriter) write(seq uint32, data []byte) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.isDone || seq < 1 || int(seq) > len(w.written) {
		return
	}
	if _, err := w.f.WriteAt(data, int64(seq-1)*int64(w.packet)); err != nil {
		w.c.log.Warn("cannot write upload copy; not kept", "path", w.path, "err", err)
		// Removed now: the copy can no longer be kept, and the relay goes on
		// with the upload for minutes.
		w.removeLocked()
		return
	}
	if !w.written[seq-1] {
		w.written[seq-1] = true
		w.missing--
	}
}

// complete reports whether every packet has been written.
func (w *copyWriter) complete() bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.isDone && w.missing == 0
}

// commit makes the temp file copy number n and returns its record.
func (w *copyWriter) commit(n uint64) (copyRecord, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.isDone || w.missing != 0 {
		return copyRecord{}, errors.New("upload copy incomplete")
	}
	if err := w.f.Sync(); err != nil {
		return copyRecord{}, err
	}
	if err := w.f.Close(); err != nil {
		return copyRecord{}, err
	}
	sum, size, err := hashFile(w.f.Name())
	if err != nil {
		return copyRecord{}, err
	}
	if size != w.size {
		return copyRecord{}, fmt.Errorf("copy holds %d bytes, upload had %d", size, w.size)
	}
	name := fmt.Sprintf("%d%s", n, dataSuffix)
	if err := os.Rename(w.f.Name(), filepath.Join(w.c.dir, name)); err != nil {
		return copyRecord{}, err
	}
	w.isDone = true
	if err := syncDir(w.c.dir); err != nil {
		w.c.log.Warn("cannot make upload copy durable", "err", err)
	}
	return copyRecord{Path: w.path, MD5: w.md5, SHA256: sum, Size: size, File: name}, nil
}

// remove deletes the temp file unless the copy was kept.
func (w *copyWriter) remove() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.removeLocked()
}

// removeLocked is remove with w.mu held.
func (w *copyWriter) removeLocked() {
	if w.isDone {
		return
	}
	w.isDone = true
	if err := w.f.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
		w.c.log.Debug("closing upload copy temp file", "err", err)
	}
	if err := os.Remove(w.f.Name()); err != nil && !errors.Is(err, fs.ErrNotExist) {
		w.c.log.Warn("cannot delete upload copy temp file", "file", w.f.Name(), "err", err)
	}
}
