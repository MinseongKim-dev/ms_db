// Package vfs is the file layer under MS_DB's durable files (table pages,
// the write-ahead log, the transaction status log). Production code uses
// OS, a thin wrapper around package os; tests swap in FaultFS to make a
// write or an fsync fail on cue and to simulate a crash that loses what was
// never made durable.
//
// It is a leaf package like telemetry: it imports nothing from the engine,
// so any layer may take an FS without breaking the dependency order.
package vfs

import (
	"io"
	"os"
)

// File is the subset of *os.File the engine uses on durable files.
type File interface {
	io.ReaderAt
	io.WriterAt
	io.Writer // appends (files opened with os.O_APPEND)
	Sync() error
	Truncate(size int64) error
	Stat() (os.FileInfo, error)
	Close() error
}

// FS opens files and changes directory entries.
type FS interface {
	OpenFile(name string, flag int, perm os.FileMode) (File, error)
	// Rename replaces newpath with oldpath atomically.
	Rename(oldpath, newpath string) error
	// SyncDir fsyncs a directory, making renames and creations in it
	// durable.
	SyncDir(dir string) error
}

// OS is the real file system.
var OS FS = osFS{}

type osFS struct{}

func (osFS) OpenFile(name string, flag int, perm os.FileMode) (File, error) {
	f, err := os.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err // a nil *os.File must not become a non-nil File
	}
	return f, nil
}

func (osFS) Rename(oldpath, newpath string) error { return os.Rename(oldpath, newpath) }

func (osFS) SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Or returns fs, or OS when fs is nil.
func Or(fs FS) FS {
	if fs == nil {
		return OS
	}
	return fs
}
