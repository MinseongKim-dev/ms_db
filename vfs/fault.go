package vfs

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
)

// Op names a file operation a Rule can make fail.
type Op int

const (
	OpWrite    Op = iota + 1 // WriteAt and Write
	OpSync                   // File.Sync
	OpTruncate               // File.Truncate
	OpRename                 // FS.Rename
	OpSyncDir                // FS.SyncDir
)

func (o Op) String() string {
	switch o {
	case OpWrite:
		return "write"
	case OpSync:
		return "fsync"
	case OpTruncate:
		return "truncate"
	case OpRename:
		return "rename"
	case OpSyncDir:
		return "fsync-dir"
	}
	return fmt.Sprintf("op%d", int(o))
}

var (
	// ErrInjected is the default error of a Rule.
	ErrInjected = errors.New("vfs: injected I/O error")
	// ErrCrashed is returned by every handle opened before a simulated
	// crash: the process that owned it is dead, so it can write no more.
	ErrCrashed = errors.New("vfs: file handle from before a simulated crash")
)

// Rule makes matching operations fail.
type Rule struct {
	Op    Op
	File  string // filepath.Match pattern on the base name; "" matches every file
	After int    // let this many matching operations succeed first
	Times int    // fail this many, then succeed again; 0: fail every one from then on
	Short bool   // OpWrite: write the first half of the data, then fail
	Err   error  // nil: ErrInjected

	seen, failed int
}

// Fault records one injected failure.
type Fault struct {
	Op   Op
	File string // base name
	Err  error
}

// FaultFS is a file system for tests that injects failures and simulates
// crashes. It sits on real files, which play the part of the kernel's page
// cache: reads see every write at once. What a crash keeps is modeled
// separately. For each file FaultFS remembers the content a crash is sure
// to keep (base) and every change since, tagged:
//
//   - synced: a later fsync of the file succeeded; a crash keeps it.
//   - pending: not fsynced yet; a crash may keep it, drop it, or tear it.
//   - failed: an fsync of the file failed while it was pending.
//
// A failed fsync follows Linux: the kernel reports the error once, marks
// the dirty pages clean, and the next fsync succeeds without writing them
// ("fsyncgate"). So a failed change stays in the page cache, where the
// running process still reads it, but no later fsync makes it durable; a
// crash keeps it only by chance, like a pending one.
//
// Simplifications: a rename and a file creation are durable at once (no
// lost directory entries), and the real fsync is skipped (durability is
// what this model says, not what the test machine's disk does).
type FaultFS struct {
	mu     sync.Mutex
	files  map[string]*tracked // by cleaned path
	rules  []*Rule
	faults []Fault
	epoch  uint64
	open   map[*faultFile]bool
}

type opState uint8

const (
	pending opState = iota
	synced
	failed
)

type change struct {
	off   int64
	data  []byte // nil: a truncate to off
	state opState
}

type tracked struct {
	path string // current path (renames move it)
	base []byte
	hist []change
}

// NewFaultFS returns a FaultFS with no rules.
func NewFaultFS() *FaultFS {
	return &FaultFS{files: map[string]*tracked{}, open: map[*faultFile]bool{}}
}

// Inject adds a rule. Rules are checked in the order added; the first that
// fires decides the error.
func (fs *FaultFS) Inject(r *Rule) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.rules = append(fs.rules, r)
}

// ClearRules removes every rule (the faulty disk is replaced).
func (fs *FaultFS) ClearRules() {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.rules = nil
}

// Faults lists the failures injected so far, oldest first.
func (fs *FaultFS) Faults() []Fault {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return append([]Fault(nil), fs.faults...)
}

// Fired counts the failures injected so far.
func (fs *FaultFS) Fired() int {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return len(fs.faults)
}

// fire reports the error of the first rule op on path triggers, if any.
// Caller holds mu.
func (fs *FaultFS) fire(op Op, path string) (*Rule, error) {
	base := filepath.Base(path)
	for _, r := range fs.rules {
		if r.Op != op {
			continue
		}
		if r.File != "" {
			if ok, _ := filepath.Match(r.File, base); !ok {
				continue
			}
		}
		r.seen++
		if r.seen <= r.After || (r.Times > 0 && r.failed >= r.Times) {
			continue
		}
		r.failed++
		err := r.Err
		if err == nil {
			err = ErrInjected
		}
		fs.faults = append(fs.faults, Fault{Op: op, File: base, Err: err})
		return r, &os.PathError{Op: op.String(), Path: path, Err: err}
	}
	return nil, nil
}

// track returns the state of path, starting from its content on disk.
// Caller holds mu.
func (fs *FaultFS) track(path string) (*tracked, error) {
	if t := fs.files[path]; t != nil {
		return t, nil
	}
	b, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	t := &tracked{path: path, base: b}
	fs.files[path] = t
	return t, nil
}

// OpenFile opens a real file and tracks its durable state.
func (fs *FaultFS) OpenFile(name string, flag int, perm os.FileMode) (File, error) {
	path := filepath.Clean(name)
	fs.mu.Lock()
	defer fs.mu.Unlock()
	t, err := fs.track(path)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, flag, perm)
	if err != nil {
		return nil, err
	}
	if flag&os.O_TRUNC != 0 {
		t.hist = append(t.hist, change{off: 0})
	}
	ff := &faultFile{fs: fs, f: f, t: t, epoch: fs.epoch}
	fs.open[ff] = true
	return ff, nil
}

// Rename moves a file and its tracked state. It is durable at once.
func (fs *FaultFS) Rename(oldpath, newpath string) error {
	oldpath, newpath = filepath.Clean(oldpath), filepath.Clean(newpath)
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if _, err := fs.fire(OpRename, newpath); err != nil {
		return err
	}
	if err := os.Rename(oldpath, newpath); err != nil {
		return err
	}
	t := fs.files[oldpath]
	delete(fs.files, oldpath)
	delete(fs.files, newpath) // handles still open on the replaced file keep its orphaned state
	if t != nil {
		t.path = newpath
		fs.files[newpath] = t
	}
	return nil
}

// SyncDir only checks the rules: renames are already durable here.
func (fs *FaultFS) SyncDir(dir string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	_, err := fs.fire(OpSyncDir, filepath.Clean(dir))
	return err
}

// CrashReport counts what a Crash did to changes that were not durable.
type CrashReport struct {
	Kept, Dropped, Torn int
}

// Crash simulates power loss. Every open handle dies (ErrCrashed from now
// on) and every tracked file is rewritten to what a crash could leave:
// its durable content plus, in order, each non-durable change kept with
// probability keep. A kept write is torn (only a prefix of whole 512-byte
// sectors survives) with probability tear. r makes the outcome
// reproducible. Rules stay; ClearRules removes them.
func (fs *FaultFS) Crash(r *rand.Rand, keep, tear float64) (CrashReport, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.epoch++
	for ff := range fs.open {
		ff.f.Close()
	}
	fs.open = map[*faultFile]bool{}
	var rep CrashReport
	for _, t := range fs.files {
		content := append([]byte(nil), t.base...)
		for _, c := range t.hist {
			if c.state != synced {
				if r.Float64() >= keep {
					rep.Dropped++
					continue
				}
				rep.Kept++
				if c.data != nil && len(c.data) > 512 && r.Float64() < tear {
					sectors := len(c.data) / 512
					c.data = c.data[:512*r.Intn(sectors)]
					rep.Torn++
				}
			}
			content = apply(content, c)
		}
		if err := os.WriteFile(t.path, content, 0o644); err != nil {
			return rep, err
		}
		t.base, t.hist = content, nil
	}
	return rep, nil
}

func apply(b []byte, c change) []byte {
	if c.data == nil {
		if int64(len(b)) > c.off {
			return b[:c.off]
		}
		return append(b, make([]byte, c.off-int64(len(b)))...)
	}
	end := c.off + int64(len(c.data))
	if int64(len(b)) < end {
		b = append(b, make([]byte, end-int64(len(b)))...)
	}
	copy(b[c.off:], c.data)
	return b
}

type faultFile struct {
	fs    *FaultFS
	f     *os.File
	t     *tracked
	epoch uint64
}

// check fails a handle from before a crash. Caller holds fs.mu.
func (ff *faultFile) check() error {
	if ff.epoch != ff.fs.epoch {
		return ErrCrashed
	}
	return nil
}

func (ff *faultFile) ReadAt(p []byte, off int64) (int, error) {
	ff.fs.mu.Lock()
	defer ff.fs.mu.Unlock()
	if err := ff.check(); err != nil {
		return 0, err
	}
	return ff.f.ReadAt(p, off)
}

func (ff *faultFile) Stat() (os.FileInfo, error) {
	ff.fs.mu.Lock()
	defer ff.fs.mu.Unlock()
	if err := ff.check(); err != nil {
		return nil, err
	}
	return ff.f.Stat()
}

func (ff *faultFile) WriteAt(p []byte, off int64) (int, error) {
	ff.fs.mu.Lock()
	defer ff.fs.mu.Unlock()
	return ff.write(p, off, false)
}

// Write appends (the file was opened with os.O_APPEND).
func (ff *faultFile) Write(p []byte) (int, error) {
	ff.fs.mu.Lock()
	defer ff.fs.mu.Unlock()
	fi, err := ff.f.Stat()
	if err != nil {
		return 0, err
	}
	return ff.write(p, fi.Size(), true)
}

// write does WriteAt (or, with appending, Write) and records the change.
// Caller holds fs.mu.
func (ff *faultFile) write(p []byte, off int64, appending bool) (int, error) {
	if err := ff.check(); err != nil {
		return 0, err
	}
	r, ferr := ff.fs.fire(OpWrite, ff.t.path)
	if ferr != nil && !r.Short {
		return 0, ferr
	}
	data := p
	if ferr != nil {
		data = p[:len(p)/2]
	}
	var n int
	var err error
	if appending {
		n, err = ff.f.Write(data)
	} else {
		n, err = ff.f.WriteAt(data, off)
	}
	if n > 0 {
		ff.t.hist = append(ff.t.hist, change{off: off, data: append([]byte(nil), data[:n]...)})
	}
	if ferr != nil {
		return n, ferr
	}
	return n, err
}

func (ff *faultFile) Truncate(size int64) error {
	ff.fs.mu.Lock()
	defer ff.fs.mu.Unlock()
	if err := ff.check(); err != nil {
		return err
	}
	if _, err := ff.fs.fire(OpTruncate, ff.t.path); err != nil {
		return err
	}
	if err := ff.f.Truncate(size); err != nil {
		return err
	}
	ff.t.hist = append(ff.t.hist, change{off: size})
	return nil
}

// Sync makes the file's pending changes durable, or, if a rule fires,
// marks them failed: no later Sync will make them durable.
func (ff *faultFile) Sync() error {
	ff.fs.mu.Lock()
	defer ff.fs.mu.Unlock()
	if err := ff.check(); err != nil {
		return err
	}
	_, ferr := ff.fs.fire(OpSync, ff.t.path)
	to := synced
	if ferr != nil {
		to = failed
	}
	t := ff.t
	clean := true
	for i := range t.hist {
		if t.hist[i].state == pending {
			t.hist[i].state = to
		}
		clean = clean && t.hist[i].state == synced
	}
	if clean { // fold durable history into base
		for _, c := range t.hist {
			t.base = apply(t.base, c)
		}
		t.hist = nil
	}
	return ferr
}

func (ff *faultFile) Close() error {
	ff.fs.mu.Lock()
	defer ff.fs.mu.Unlock()
	if ff.epoch != ff.fs.epoch {
		return nil // already closed by the crash
	}
	delete(ff.fs.open, ff)
	return ff.f.Close()
}
