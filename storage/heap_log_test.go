package storage

import (
	"bytes"
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"testing"
)

// memLogger keeps records in memory and tracks how far it was "flushed".
type memLogger struct {
	recs    []LogRecord
	lsns    []LSN
	flushed LSN
	imaged  map[string]bool
}

func (l *memLogger) Append(r *LogRecord) (LSN, error) {
	c := *r
	c.Old = append([]byte(nil), r.Old...)
	c.New = append([]byte(nil), r.New...)
	l.recs = append(l.recs, c)
	lsn := LSN(len(l.recs))
	l.lsns = append(l.lsns, lsn)
	return lsn, nil
}

// PageImage records a full image the first time each page changes, like
// the real log does after a checkpoint.
func (l *memLogger) PageImage(file string, page PageID, data []byte) (LSN, error) {
	key := fmt.Sprint(file, "/", page)
	if l.imaged == nil {
		l.imaged = map[string]bool{}
	}
	if l.imaged[key] {
		return 0, nil
	}
	l.imaged[key] = true
	return l.Append(&LogRecord{Kind: LogHeapImage, File: file, Page: page, New: append([]byte(nil), data...)})
}

func (l *memLogger) FlushUpTo(lsn LSN) error {
	if lsn > l.flushed {
		l.flushed = lsn
	}
	return nil
}

func openLoggedHeap(t *testing.T, dir, file string, l Logger, pool int) (*TableHeap, *BufferPool, *DiskManager) {
	t.Helper()
	dm, err := OpenDiskManager(filepath.Join(dir, file))
	if err != nil {
		t.Fatal(err)
	}
	bp := NewBufferPool(dm, pool)
	th, err := OpenTableHeapLogged(bp, l, file)
	if err != nil {
		t.Fatal(err)
	}
	return th, bp, dm
}

func scanHeapStrings(t *testing.T, th *TableHeap) []string {
	t.Helper()
	var out []string
	it := th.Iterator()
	for {
		rid, b, ok, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			sort.Strings(out)
			return out
		}
		out = append(out, fmt.Sprintf("%d/%d=%x", rid.Page, rid.Slot, b))
	}
}

// heapWorkload runs random inserts, same-length overwrites and deletes.
func heapWorkload(t *testing.T, th *TableHeap, seed int64, n int) {
	t.Helper()
	r := rand.New(rand.NewSource(seed))
	var live []RID
	for i := 0; i < n; i++ {
		switch op := r.Intn(10); {
		case op < 6 || len(live) == 0:
			b := make([]byte, 1+r.Intn(300))
			r.Read(b)
			rid, err := th.InsertTxn(uint64(1+i%5), b)
			if err != nil {
				t.Fatal(err)
			}
			live = append(live, rid)
		case op < 9:
			rid := live[r.Intn(len(live))]
			old, err := th.Get(rid)
			if err != nil {
				t.Fatal(err)
			}
			nb := bytes.Repeat([]byte{byte(i)}, len(old))
			if err := th.OverwriteTxn(uint64(1+i%5), rid, nb); err != nil {
				t.Fatal(err)
			}
		default:
			k := r.Intn(len(live))
			if err := th.DeleteTxn(uint64(1+i%5), live[k]); err != nil {
				t.Fatal(err)
			}
			live = append(live[:k], live[k+1:]...)
		}
	}
}

// Replaying every log record onto an empty file must rebuild exactly the
// same heap, and replaying again must change nothing (redo is idempotent
// thanks to the page LSN check).
func TestHeapRedoRebuildsHeap(t *testing.T) {
	dir := t.TempDir()
	l := &memLogger{}
	th, bp, _ := openLoggedHeap(t, dir, "orig.tbl", l, 3)
	heapWorkload(t, th, 1, 1500)
	want := scanHeapStrings(t, th)
	if err := bp.FlushAll(); err != nil {
		t.Fatal(err)
	}

	rdm, err := OpenDiskManager(filepath.Join(dir, "redo.tbl"))
	if err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 2; round++ {
		for i := range l.recs {
			if err := ApplyLogRecord(rdm, &l.recs[i], l.lsns[i]); err != nil {
				t.Fatalf("round %d record %d (%v): %v", round, i, l.recs[i].Kind, err)
			}
		}
		rth, err := OpenTableHeap(NewBufferPool(rdm, 4))
		if err != nil {
			t.Fatal(err)
		}
		got := scanHeapStrings(t, rth)
		if len(got) != len(want) {
			t.Fatalf("round %d: redo rebuilt %d tuples, want %d", round, len(got), len(want))
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("round %d: tuple %d differs after redo", round, i)
			}
		}
	}
}

// WAL rule: no page reaches disk with an LSN newer than what the log has
// flushed. The tiny pool forces constant eviction of dirty pages.
func TestWALRuleOnDisk(t *testing.T) {
	dir := t.TempDir()
	l := &memLogger{}
	th, _, dm := openLoggedHeap(t, dir, "t.tbl", l, 3)
	heapWorkload(t, th, 2, 800)

	buf := make([]byte, PageDataSize)
	for id := 0; id < dm.NumPages(); id++ {
		if err := dm.ReadPage(PageID(id), buf); err != nil {
			t.Fatal(err)
		}
		if lsn := PageLSN(buf); lsn > l.flushed {
			t.Fatalf("page %d on disk has LSN %d, but the log is flushed only to %d", id, lsn, l.flushed)
		}
	}
	if l.flushed == 0 {
		t.Fatal("no evictions happened; the test proves nothing")
	}
}

// Every logged record names the transaction that caused it, and the heap
// stamps each modified page with the record's LSN.
func TestHeapLogRecords(t *testing.T) {
	dir := t.TempDir()
	l := &memLogger{}
	th, _, _ := openLoggedHeap(t, dir, "t.tbl", l, 4)
	if len(l.recs) == 0 || l.recs[0].Kind != LogHeapInit || l.recs[0].File != "t.tbl" {
		t.Fatalf("creating a heap logged %+v", l.recs)
	}
	if l.flushed == 0 {
		t.Fatal("HeapInit was not flushed at creation")
	}
	rid, err := th.InsertTxn(7, []byte("abc"))
	if err != nil {
		t.Fatal(err)
	}
	if err := th.OverwriteTxn(8, rid, []byte("xyz")); err != nil {
		t.Fatal(err)
	}
	if err := th.DeleteTxn(9, rid); err != nil {
		t.Fatal(err)
	}
	var recs []LogRecord
	for _, r := range l.recs {
		if r.Kind != LogHeapImage {
			recs = append(recs, r)
		}
	}
	kinds := []LogKind{LogHeapInit, LogHeapInsert, LogHeapOverwrite, LogHeapDelete}
	txns := []uint64{0, 7, 8, 9}
	for i, r := range recs {
		if r.Kind != kinds[i] || r.Txn != txns[i] {
			t.Fatalf("record %d = %v txn %d, want %v txn %d", i, r.Kind, r.Txn, kinds[i], txns[i])
		}
	}
	if o := recs[2]; string(o.Old) != "abc" || string(o.New) != "xyz" || o.Slot != rid.Slot || o.Page != rid.Page {
		t.Fatalf("overwrite record %+v", o)
	}
	if string(recs[3].Old) != "xyz" {
		t.Fatal("delete record lacks the before image")
	}
}

// The heap reports a slot's current bytes for recovery's conditional undo.
func TestReadHeapSlot(t *testing.T) {
	dir := t.TempDir()
	l := &memLogger{}
	th, bp, dm := openLoggedHeap(t, dir, "t.tbl", l, 4)
	rid, _ := th.InsertTxn(1, []byte("hello"))
	bp.FlushAll()
	b, err := ReadHeapSlot(dm, rid.Page, rid.Slot)
	if err != nil || string(b) != "hello" {
		t.Fatalf("ReadHeapSlot = %q, %v", b, err)
	}
}
