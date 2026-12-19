package recovery

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/MinseongKim-dev/ms_db/storage"
)

func TestWALRoundTripAndTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "WAL")
	w, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	recs := []*storage.LogRecord{
		{Kind: storage.LogHeapInit, File: "a.tbl"},
		{Kind: storage.LogHeapInsert, Txn: 7, File: "a.tbl", Page: 1, Slot: 0, New: []byte("hello")},
		{Kind: storage.LogHeapOverwrite, Txn: 7, File: "a.tbl", Page: 1, Slot: 0, Old: []byte("hello"), New: []byte("world")},
	}
	var lsns []storage.LSN
	for _, r := range recs {
		lsn, err := w.Append(r)
		if err != nil {
			t.Fatal(err)
		}
		lsns = append(lsns, lsn)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	w.Close()

	// Simulate a crash in the middle of writing one more record.
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	f.Write([]byte{40, 0, 0, 0, 1, 2, 3, 4, 9, 9})
	f.Close()

	w, err = OpenWAL(path)
	if err != nil {
		t.Fatalf("reopen with torn tail: %v", err)
	}
	defer w.Close()
	es, err := w.Entries()
	if err != nil {
		t.Fatal(err)
	}
	if len(es) != 3 {
		t.Fatalf("read %d records, want 3 (torn one dropped)", len(es))
	}
	for i, e := range es {
		if e.LSN != lsns[i] || e.Rec.Kind != recs[i].Kind || !bytes.Equal(e.Rec.New, recs[i].New) || e.Rec.File != "a.tbl" {
			t.Fatalf("record %d = %+v / %+v", i, e, e.Rec)
		}
	}
	if es[2].Prev != es[1].LSN || es[1].Prev != 0 {
		t.Fatalf("prev chain wrong: %d -> %d", es[2].Prev, es[1].Prev)
	}
	// Appending after the cut tail must produce a readable log.
	w.Append(&storage.LogRecord{Kind: storage.LogHeapDelete, Txn: 7, File: "a.tbl", Page: 1, Old: []byte("world")})
	w.Flush()
	if es, _ := w.Entries(); len(es) != 4 {
		t.Fatalf("after append: %d records", len(es))
	}
}

func TestCheckpointKeepsLSNsGrowing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "WAL")
	w, _ := OpenWAL(path)
	a, _ := w.Append(&storage.LogRecord{Kind: storage.LogHeapInit, File: "a.tbl"})
	if err := w.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	b, _ := w.Append(&storage.LogRecord{Kind: storage.LogHeapInit, File: "b.tbl"})
	if b <= a {
		t.Fatalf("LSN after checkpoint %d <= before %d", b, a)
	}
	w.Close()
	w, _ = OpenWAL(path)
	defer w.Close()
	es, _ := w.Entries()
	if len(es) != 1 || es[0].LSN != b {
		t.Fatalf("after reopen: %+v", es)
	}
	c, _ := w.Append(&storage.LogRecord{Kind: storage.LogHeapInit, File: "c.tbl"})
	if c <= b {
		t.Fatalf("LSN after reopen %d <= %d", c, b)
	}
}

// heapEnv is one logged heap whose process can "crash": the buffer pool is
// abandoned without flushing, and the WAL loses its unflushed buffer.
type heapEnv struct {
	dir string
	wal *WAL
	th  *storage.TableHeap
}

func openEnv(t *testing.T, dir string, committed func(uint64) bool) (*heapEnv, *Report) {
	t.Helper()
	w, err := OpenWAL(filepath.Join(dir, "WAL"))
	if err != nil {
		t.Fatal(err)
	}
	rep, err := Recover(dir, w, committed)
	if err != nil {
		t.Fatal(err)
	}
	dm, err := storage.OpenDiskManager(filepath.Join(dir, "t.tbl"))
	if err != nil {
		t.Fatal(err)
	}
	th, err := storage.OpenTableHeapLogged(storage.NewBufferPool(dm, 3), w, "t.tbl")
	if err != nil {
		t.Fatal(err)
	}
	return &heapEnv{dir: dir, wal: w, th: th}, rep
}

func contents(t *testing.T, th *storage.TableHeap) []string {
	t.Helper()
	var out []string
	it := th.Iterator()
	for {
		_, b, ok, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			sort.Strings(out)
			return out
		}
		out = append(out, string(b))
	}
}

// Committed work survives a crash even though most of its pages never
// reached disk (redo); uncommitted work is rolled back (undo); running
// recovery again after a crash during recovery changes nothing.
func TestRecoverRedoAndUndo(t *testing.T) {
	dir := t.TempDir()
	committedSet := map[uint64]bool{}
	committed := func(txn uint64) bool { return committedSet[txn] }
	env, _ := openEnv(t, dir, committed)

	var want []string
	for i := 0; i < 300; i++ {
		txn := uint64(1 + i%3) // txn 1 and 2 commit, txn 3 is in flight
		v := fmt.Sprintf("%d-%0100d", txn, i)
		rid, err := env.th.InsertTxn(txn, []byte(v))
		if err != nil {
			t.Fatal(err)
		}
		if i%10 == 0 && txn != 3 { // a committed overwrite
			nv := "X" + v[1:]
			if err := env.th.OverwriteTxn(txn, rid, []byte(nv)); err != nil {
				t.Fatal(err)
			}
			v = nv
		}
		if txn != 3 {
			want = append(want, v)
		}
	}
	// Commit protocol: flush the log, then record the commit.
	if err := env.wal.Flush(); err != nil {
		t.Fatal(err)
	}
	committedSet[1], committedSet[2] = true, true
	// txn 3 keeps writing after the last flush: those records are lost.
	env.th.InsertTxn(3, []byte("3-after-flush"))
	sort.Strings(want)

	// Crash: abandon env (no FlushAll, unflushed WAL buffer lost).
	env, rep := openEnv(t, dir, committed)
	if len(rep.Losers) != 1 || rep.Losers[0] != 3 || rep.CLRs == 0 {
		t.Fatalf("report %+v, want loser 3 with CLRs", rep)
	}
	if got := contents(t, env.th); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("after recovery: %d tuples, want %d", len(got), len(want))
	}

	// Crash again right after recovery, before anything is flushed: the
	// second recovery redoes the CLRs and must not undo anything twice.
	env, rep = openEnv(t, dir, committed)
	if len(rep.Losers) != 0 || rep.CLRs != 0 {
		t.Fatalf("second recovery undid again: %+v", rep)
	}
	if got := contents(t, env.th); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatal("second recovery changed the heap")
	}

	// The heap keeps working after recovery.
	if _, err := env.th.InsertTxn(4, []byte("4-new")); err != nil {
		t.Fatal(err)
	}
}

// A transaction aborted at runtime leaves its writes in place (MVCC makes
// them invisible), and a later winner may change the same slot. Undoing the
// loser at recovery must not restore its before image over the winner.
func TestUndoIsConditional(t *testing.T) {
	dir := t.TempDir()
	committedSet := map[uint64]bool{}
	committed := func(txn uint64) bool { return committedSet[txn] }
	env, _ := openEnv(t, dir, committed)

	rid, _ := env.th.InsertTxn(1, []byte("v0"))
	env.th.OverwriteTxn(2, rid, []byte("L1")) // loser (aborted at runtime)
	env.th.OverwriteTxn(3, rid, []byte("W2")) // winner, after the loser
	env.wal.Flush()
	committedSet[1], committedSet[3] = true, true

	env, rep := openEnv(t, dir, committed)
	if len(rep.Losers) != 1 || rep.Losers[0] != 2 {
		t.Fatalf("losers %v, want [2]", rep.Losers)
	}
	if got := contents(t, env.th); len(got) != 1 || got[0] != "W2" {
		t.Fatalf("after recovery %q, want [W2]: loser undo clobbered the winner", got)
	}
}

// A crash in the middle of Checkpoint can leave the temporary file behind;
// the log must still open with all its records.
func TestCheckpointLeftoverTempFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "WAL")
	w, _ := OpenWAL(path)
	w.Append(&storage.LogRecord{Kind: storage.LogHeapInit, File: "a.tbl"})
	w.Flush()
	w.Close()
	os.WriteFile(path+".tmp", []byte("half-written"), 0o644)
	w, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if es, _ := w.Entries(); len(es) != 1 {
		t.Fatalf("%d records after leftover temp file", len(es))
	}
	if err := w.Checkpoint(); err != nil {
		t.Fatalf("checkpoint over leftover temp file: %v", err)
	}
}
