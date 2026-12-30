package vfs

import (
	"bytes"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func readAll(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func openRW(t *testing.T, fs FS, path string) File {
	t.Helper()
	f, err := fs.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

var never = rand.New(rand.NewSource(1))

// A crash keeps what was fsynced and, with keep=0, nothing else.
func TestCrashKeepsOnlySynced(t *testing.T) {
	fs := NewFaultFS()
	path := filepath.Join(t.TempDir(), "f")
	f := openRW(t, fs, path)
	f.WriteAt([]byte("durable"), 0)
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	f.WriteAt([]byte("-lost"), 7)
	if got := readAll(t, path); got != "durable-lost" {
		t.Fatalf("page cache view %q", got)
	}
	rep, err := fs.Crash(never, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, path); got != "durable" {
		t.Fatalf("after crash %q (report %+v)", got, rep)
	}
	if _, err := f.WriteAt([]byte("x"), 0); !errors.Is(err, ErrCrashed) {
		t.Fatalf("write through a dead handle: %v", err)
	}
}

// fsyncgate: after a failed fsync the next one succeeds, but the change it
// failed on never becomes durable.
func TestFailedSyncLosesItsChanges(t *testing.T) {
	fs := NewFaultFS()
	path := filepath.Join(t.TempDir(), "f")
	f := openRW(t, fs, path)
	fs.Inject(&Rule{Op: OpSync, Times: 1})
	f.WriteAt([]byte("aaaa"), 0)
	if err := f.Sync(); !errors.Is(err, ErrInjected) {
		t.Fatalf("first sync: %v", err)
	}
	f.WriteAt([]byte("bb"), 4)
	if err := f.Sync(); err != nil {
		t.Fatalf("second sync: %v", err)
	}
	if got := readAll(t, path); got != "aaaabb" {
		t.Fatalf("page cache view %q", got)
	}
	fs.Crash(never, 0, 0)
	if got := readAll(t, path); got != "\x00\x00\x00\x00bb" {
		t.Fatalf("after crash %q: the change of the failed sync survived", got)
	}
	if n := fs.Fired(); n != 1 {
		t.Fatalf("fired %d", n)
	}
}

func TestRuleAfterTimesAndFileMatch(t *testing.T) {
	fs := NewFaultFS()
	dir := t.TempDir()
	a := openRW(t, fs, filepath.Join(dir, "a.tbl"))
	b := openRW(t, fs, filepath.Join(dir, "WAL"))
	fs.Inject(&Rule{Op: OpWrite, File: "*.tbl", After: 2, Times: 2})
	var errs []bool
	for i := 0; i < 5; i++ {
		_, err := a.WriteAt([]byte("x"), int64(i))
		errs = append(errs, err != nil)
		if _, err := b.WriteAt([]byte("y"), int64(i)); err != nil {
			t.Fatal("rule hit a file it does not match")
		}
	}
	want := []bool{false, false, true, true, false}
	for i := range want {
		if errs[i] != want[i] {
			t.Fatalf("failures %v, want %v", errs, want)
		}
	}
}

func TestShortWrite(t *testing.T) {
	fs := NewFaultFS()
	path := filepath.Join(t.TempDir(), "log")
	f, err := fs.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte("c 1 1\n"))
	fs.Inject(&Rule{Op: OpWrite, Short: true})
	n, err := f.Write([]byte("c 2 2\n"))
	if err == nil || n != 3 {
		t.Fatalf("short write: n=%d err=%v", n, err)
	}
	if got := readAll(t, path); got != "c 1 1\nc 2" {
		t.Fatalf("file %q", got)
	}
}

// A file written under a temporary name and renamed keeps its history.
func TestRenameMovesState(t *testing.T) {
	fs := NewFaultFS()
	dir := t.TempDir()
	path, tmp := filepath.Join(dir, "WAL"), filepath.Join(dir, "WAL.tmp")
	old := openRW(t, fs, path)
	old.WriteAt([]byte("old"), 0)
	old.Sync()
	nf, err := fs.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	nf.WriteAt([]byte("new"), 0)
	nf.Sync()
	if err := fs.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
	old.Close()
	nf.WriteAt([]byte("+unsynced"), 3)
	fs.Crash(never, 0, 0)
	if got := readAll(t, path); got != "new" {
		t.Fatalf("after crash %q", got)
	}
	if _, err := os.Stat(tmp); !os.IsNotExist(err) {
		t.Fatalf("temporary file came back: %v", err)
	}
}

// keep=1, tear=1 keeps every change but cuts each write to whole sectors.
func TestTornWriteKeepsWholeSectors(t *testing.T) {
	fs := NewFaultFS()
	path := filepath.Join(t.TempDir(), "f")
	f := openRW(t, fs, path)
	data := bytes.Repeat([]byte{7}, 4096)
	f.WriteAt(data, 0)
	rep, _ := fs.Crash(rand.New(rand.NewSource(3)), 1, 1)
	got := readAll(t, path)
	if rep.Torn != 1 || len(got)%512 != 0 || len(got) >= 4096 {
		t.Fatalf("torn write left %d bytes (report %+v)", len(got), rep)
	}
}
