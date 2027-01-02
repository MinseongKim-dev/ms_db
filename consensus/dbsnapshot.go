package consensus

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/MinseongKim-dev/ms_db/engine"
)

// A Replicated node's Raft snapshot is a physical copy of its database
// directory, taken right after a checkpoint, between two applied entries.
//
// Why physical and not a logical dump of the current rows: replicated
// reads include SELECT ... AS OF <csn>, so the state machine is not only
// the latest rows but every row version and the CSN history. A dump would
// lose the old versions and renumber commits, and a node that caught up
// from it would answer AS OF differently and assign different CSNs from
// then on. The copy keeps all of it. TxnIDs inside it are the producing
// node's, which is fine: rows, the TXNLOG and the ID reservation in it are
// consistent with each other.
//
// The copy includes the WAL (empty after the checkpoint) because it
// carries the LSN counter: heap pages store pageLSNs, and a fresh WAL
// starting again from a low LSN would make redo skip new records on those
// pages after a crash.

// indexFile, in the database directory, holds the Raft index up to which
// the directory is known to contain every committed entry. It is written
// before a local snapshot is handed to Raft and inside every installed
// snapshot. It is a lower bound: entries applied after it are covered too.
const indexFile = "RAFTINDEX"

// lockFile is engine's flock file, never copied.
const lockFile = "LOCK"

type dbSnapshot struct {
	Index int               // Raft index the copy covers
	Files map[string][]byte // file name -> contents
}

// takeDBSnapshot checkpoints db and copies its directory. The caller
// guarantees no write transaction runs meanwhile: Replicated calls it from
// the apply loop, the only writer; local reads (DB.Query) write nothing.
func takeDBSnapshot(db *engine.DB, dir string, index int) ([]byte, error) {
	if err := db.Checkpoint(); err != nil {
		return nil, err
	}
	snap := dbSnapshot{Index: index, Files: map[string][]byte{}}
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range ents {
		name := e.Name()
		if name == lockFile || name == indexFile || !e.Type().IsRegular() {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		snap.Files[name] = b
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(&snap); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeDBSnapshot(data []byte) (*dbSnapshot, error) {
	var s dbSnapshot
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&s); err != nil {
		return nil, fmt.Errorf("consensus: corrupt database snapshot: %w", err)
	}
	for name := range s.Files {
		if name != filepath.Base(name) || name == "." || name == ".." || name == lockFile {
			return nil, fmt.Errorf("consensus: database snapshot holds a bad file name %q", name)
		}
	}
	return &s, nil
}

// writeDBSnapshot writes s into a fresh directory tmp, with its index
// file, and makes all of it durable.
func writeDBSnapshot(s *dbSnapshot, tmp string) error {
	if err := os.RemoveAll(tmp); err != nil {
		return err
	}
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		return err
	}
	for name, b := range s.Files {
		if err := writeFileSync(filepath.Join(tmp, name), b); err != nil {
			return err
		}
	}
	return writeIndexFile(tmp, s.Index)
}

// swapDir replaces dir with tmp: dir -> old, tmp -> dir, fsync the parent,
// delete old. A crash leaves either dir intact, or dir missing with old
// and a complete tmp present; recoverDir handles the second case.
func swapDir(dir, tmp string) error {
	old := dir + ".old"
	if err := os.RemoveAll(old); err != nil {
		return err
	}
	if err := os.Rename(dir, old); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Rename(tmp, dir); err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(dir)); err != nil {
		return err
	}
	return os.RemoveAll(old)
}

// recoverDir cleans up after a crash during swapDir or writeDBSnapshot. If
// dir is missing, the old copy is put back: Raft saved the snapshot before
// handing it over, delivers it again at startup, and its index is above
// the old copy's index file, so it is installed again.
func recoverDir(dir string) error {
	old, tmp := dir+".old", dir+".install"
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		if _, err := os.Stat(old); err == nil {
			if err := os.Rename(old, dir); err != nil {
				return err
			}
			if err := syncDir(filepath.Dir(dir)); err != nil {
				return err
			}
		}
	}
	if err := os.RemoveAll(tmp); err != nil {
		return err
	}
	return os.RemoveAll(old)
}

func writeIndexFile(dir string, index int) error {
	return writeFileSync(filepath.Join(dir, indexFile), []byte(strconv.Itoa(index)+"\n"))
}

// readIndexFile returns the directory's index file, 0 if it has none.
func readIndexFile(dir string) (int, error) {
	b, err := os.ReadFile(filepath.Join(dir, indexFile))
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	n, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		return 0, fmt.Errorf("consensus: corrupt %s: %q", indexFile, b)
	}
	return n, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
