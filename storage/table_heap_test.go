package storage

import (
	"bytes"
	"errors"
	"math/rand"
	"path/filepath"
	"sort"
	"testing"
)

// heapPoolSize is deliberately tiny so the heap constantly evicts pages.
const heapPoolSize = 4

func openHeap(t *testing.T) (*TableHeap, *BufferPool, *DiskManager, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "heap.db")
	dm, err := OpenDiskManager(path)
	if err != nil {
		t.Fatal(err)
	}
	bp := NewBufferPool(dm, heapPoolSize)
	th, err := OpenTableHeap(bp)
	if err != nil {
		t.Fatal(err)
	}
	return th, bp, dm, path
}

// reopenHeap flushes the pool, closes the file and opens it again with a
// fresh pool, so only what reached disk survives.
func reopenHeap(t *testing.T, bp *BufferPool, dm *DiskManager, path string) (*TableHeap, *BufferPool, *DiskManager) {
	t.Helper()
	if err := bp.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if err := dm.Close(); err != nil {
		t.Fatal(err)
	}
	dm2, err := OpenDiskManager(path)
	if err != nil {
		t.Fatal(err)
	}
	bp2 := NewBufferPool(dm2, heapPoolSize)
	th, err := OpenTableHeap(bp2)
	if err != nil {
		t.Fatal(err)
	}
	return th, bp2, dm2
}

func ridLess(a, b RID) bool {
	if a.Page != b.Page {
		return a.Page < b.Page
	}
	return a.Slot < b.Slot
}

// randomTuples returns n tuples of random length in [0, 1000] with
// recognisable contents, plus the two extreme sizes.
func randomTuples(n int, seed int64) [][]byte {
	r := rand.New(rand.NewSource(seed))
	out := make([][]byte, 0, n+2)
	out = append(out, []byte{}, bytes.Repeat([]byte{0xAB}, MaxHeapTupleSize))
	for i := 0; i < n; i++ {
		b := make([]byte, r.Intn(1001))
		r.Read(b)
		out = append(out, b)
	}
	return out
}

func insertAll(t *testing.T, th *TableHeap, tuples [][]byte) map[RID][]byte {
	t.Helper()
	want := make(map[RID][]byte, len(tuples))
	for i, tup := range tuples {
		rid, err := th.Insert(tup)
		if err != nil {
			t.Fatalf("insert #%d (%d bytes): %v", i, len(tup), err)
		}
		if _, dup := want[rid]; dup {
			t.Fatalf("insert #%d returned RID %v twice", i, rid)
		}
		want[rid] = tup
	}
	return want
}

// checkHeap verifies every live RID reads back exactly and that a full scan
// yields exactly the live set, in RID order, with no duplicates.
func checkHeap(t *testing.T, th *TableHeap, want map[RID][]byte) {
	t.Helper()
	for rid, tup := range want {
		got, err := th.Get(rid)
		if err != nil {
			t.Fatalf("Get(%v): %v", rid, err)
		}
		if !bytes.Equal(got, tup) {
			t.Fatalf("Get(%v): got %d bytes, want %d (contents differ)", rid, len(got), len(tup))
		}
	}

	it := th.Iterator()
	var seen []RID
	for {
		rid, tup, ok, err := it.Next()
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		if !ok {
			break
		}
		exp, live := want[rid]
		if !live {
			t.Fatalf("scan returned RID %v, which is not live", rid)
		}
		if !bytes.Equal(tup, exp) {
			t.Fatalf("scan %v: contents differ", rid)
		}
		if n := len(seen); n > 0 && !ridLess(seen[n-1], rid) {
			t.Fatalf("scan out of order or duplicated: %v after %v", rid, seen[n-1])
		}
		seen = append(seen, rid)
	}
	if len(seen) != len(want) {
		t.Fatalf("scan returned %d tuples, want %d", len(seen), len(want))
	}
}

func checkHeapNoPins(t *testing.T, bp *BufferPool) {
	t.Helper()
	if n := bp.NumPinnedPages(); n != 0 {
		t.Fatalf("%d pages still pinned", n)
	}
}

func TestTableHeapEmpty(t *testing.T) {
	th, bp, _, _ := openHeap(t)
	_, _, ok, err := th.Iterator().Next()
	if err != nil || ok {
		t.Fatalf("empty heap scan: ok=%v err=%v", ok, err)
	}
	checkHeapNoPins(t, bp)
}

func TestTableHeapInsertGetAcrossPages(t *testing.T) {
	th, bp, _, _ := openHeap(t)
	want := insertAll(t, th, randomTuples(5000, 1))

	pages := map[PageID]bool{}
	for rid := range want {
		pages[rid.Page] = true
	}
	if len(pages) < 2 {
		t.Fatalf("5002 tuples landed on %d page(s), want many", len(pages))
	}
	checkHeap(t, th, want)
	checkHeapNoPins(t, bp)
}

func TestTableHeapDeleteDropsFromScan(t *testing.T) {
	th, bp, _, _ := openHeap(t)
	want := insertAll(t, th, randomTuples(3000, 2))

	rids := make([]RID, 0, len(want))
	for rid := range want {
		rids = append(rids, rid)
	}
	sort.Slice(rids, func(i, j int) bool { return ridLess(rids[i], rids[j]) })

	var deleted []RID
	for i, rid := range rids {
		if i%3 != 0 {
			continue
		}
		if err := th.Delete(rid); err != nil {
			t.Fatalf("Delete(%v): %v", rid, err)
		}
		delete(want, rid)
		deleted = append(deleted, rid)
	}
	for _, rid := range deleted {
		if _, err := th.Get(rid); !errors.Is(err, ErrSlotNotFound) {
			t.Fatalf("Get(deleted %v): err=%v, want ErrSlotNotFound", rid, err)
		}
		if err := th.Delete(rid); !errors.Is(err, ErrSlotNotFound) {
			t.Fatalf("Delete(deleted %v) again: err=%v, want ErrSlotNotFound", rid, err)
		}
	}
	checkHeap(t, th, want)
	checkHeapNoPins(t, bp)
}

func TestTableHeapPersistsAcrossReopen(t *testing.T) {
	th, bp, dm, path := openHeap(t)
	want := insertAll(t, th, randomTuples(2000, 3))
	n := 0
	var lastPage PageID
	for rid := range want {
		if rid.Page > lastPage {
			lastPage = rid.Page
		}
		if n%4 == 0 {
			if err := th.Delete(rid); err != nil {
				t.Fatal(err)
			}
			delete(want, rid)
		}
		n++
	}

	th, bp, dm = reopenHeap(t, bp, dm, path)
	checkHeap(t, th, want)

	// Inserts after reopen continue the existing chain rather than
	// starting a new one that the scan would miss.
	more := insertAll(t, th, randomTuples(500, 4))
	for rid, tup := range more {
		if rid.Page < lastPage {
			t.Fatalf("insert after reopen went to page %d, before the last page %d", rid.Page, lastPage)
		}
		want[rid] = tup
	}
	checkHeap(t, th, want)

	th, bp, _ = reopenHeap(t, bp, dm, path)
	checkHeap(t, th, want)
	checkHeapNoPins(t, bp)
}

func TestTableHeapTupleTooLarge(t *testing.T) {
	th, bp, _, _ := openHeap(t)
	want := insertAll(t, th, [][]byte{[]byte("a"), []byte("bc")})

	_, err := th.Insert(make([]byte, MaxHeapTupleSize+1))
	if !errors.Is(err, ErrTupleTooLarge) {
		t.Fatalf("oversized insert: err=%v, want ErrTupleTooLarge", err)
	}
	checkHeap(t, th, want)
	checkHeapNoPins(t, bp)
}

func TestTableHeapGetBadRID(t *testing.T) {
	th, bp, _, _ := openHeap(t)
	insertAll(t, th, [][]byte{[]byte("x")})

	// Page 0 is the meta page, never a data page.
	if _, err := th.Get(RID{Page: 0, Slot: 0}); !errors.Is(err, ErrSlotNotFound) {
		t.Fatalf("Get(meta page): err=%v, want ErrSlotNotFound", err)
	}
	if _, err := th.Get(RID{Page: 999, Slot: 0}); err == nil {
		t.Fatal("Get(page beyond file) succeeded")
	}
	checkHeapNoPins(t, bp)
}

// An executor may abandon a scan midway (LIMIT, an error upstream). The
// iterator must not hold a pin between Next calls, or every abandoned scan
// would leak a frame and eventually exhaust the pool.
func TestTableHeapAbandonedScanHoldsNoPins(t *testing.T) {
	th, bp, _, _ := openHeap(t)
	insertAll(t, th, randomTuples(1000, 5))

	for i := 0; i < 3*heapPoolSize; i++ {
		it := th.Iterator()
		for j := 0; j <= i; j++ {
			if _, _, _, err := it.Next(); err != nil {
				t.Fatal(err)
			}
		}
		checkHeapNoPins(t, bp)
	}
	if _, err := th.Insert([]byte("still works")); err != nil {
		t.Fatalf("insert after abandoned scans: %v", err)
	}
	checkHeapNoPins(t, bp)
}

// Overwrite replaces a tuple's bytes in place, keeping its RID, and refuses
// any change of length (that would need the tuple to move).
func TestTableHeapOverwrite(t *testing.T) {
	th, bp, _, _ := openHeap(t)
	want := insertAll(t, th, [][]byte{[]byte("abc"), []byte("defg")})
	var rid RID
	for r, v := range want {
		if string(v) == "abc" {
			rid = r
		}
	}
	if err := th.Overwrite(rid, []byte("xyz")); err != nil {
		t.Fatal(err)
	}
	want[rid] = []byte("xyz")
	checkHeap(t, th, want)

	if err := th.Overwrite(rid, []byte("toolong")); !errors.Is(err, ErrTupleSizeChanged) {
		t.Fatalf("length-changing overwrite: err=%v, want ErrTupleSizeChanged", err)
	}
	if err := th.Delete(rid); err != nil {
		t.Fatal(err)
	}
	if err := th.Overwrite(rid, []byte("xyz")); !errors.Is(err, ErrSlotNotFound) {
		t.Fatalf("overwrite of deleted slot: err=%v, want ErrSlotNotFound", err)
	}
	checkHeapNoPins(t, bp)
}
