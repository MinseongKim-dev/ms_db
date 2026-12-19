package recovery

import (
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/MinseongKim-dev/ms_db/storage"
)

// TestWALGroupFlush holds the first flush's I/O open while five other
// transactions append and ask for durability: they must not be blocked
// from appending, their LSNs must be the ones the records really get in the
// file (the bytes in flight count), and one more flush must cover them all.
func TestWALGroupFlush(t *testing.T) {
	path := filepath.Join(t.TempDir(), "WAL")
	w, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(gate) }) }
	entered := make(chan struct{}, 64)
	flushHook = func() {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-gate
	}
	t.Cleanup(func() { release(); flushHook = nil; w.Close() })

	rec := func(txn uint64) *storage.LogRecord {
		return &storage.LogRecord{Kind: storage.LogHeapInsert, Txn: txn, File: "t", Page: 1, Slot: storage.SlotID(txn), New: []byte("row")}
	}
	first, err := w.Append(rec(1))
	if err != nil {
		t.Fatal(err)
	}
	go w.FlushUpTo(first)
	<-entered

	lsns := make([]storage.LSN, 6)
	lsns[0] = first
	var wg sync.WaitGroup
	appended := make(chan struct{}, 5)
	for i := 1; i <= 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			lsn, err := w.Append(rec(uint64(i + 1))) // must not wait for the flush
			if err != nil {
				t.Error(err)
				return
			}
			lsns[i] = lsn
			appended <- struct{}{}
			if err := w.FlushUpTo(lsn); err != nil {
				t.Error(err)
			}
		}(i)
	}
	for i := 0; i < 5; i++ {
		select {
		case <-appended:
		case <-time.After(5 * time.Second):
			t.Fatal("Append blocked behind a flush in flight")
		}
	}
	time.Sleep(20 * time.Millisecond) // let the five reach FlushUpTo
	flushHook = func() {}
	release()
	wg.Wait()
	if s := w.Syncs(); s != 2 {
		t.Fatalf("%d flushes, want 2 (one in flight + one group)", s)
	}
	entries, err := w.Entries()
	if err != nil {
		t.Fatal(err)
	}
	got := map[uint64]storage.LSN{}
	for _, e := range entries {
		got[e.Txn] = e.LSN
	}
	for i, lsn := range lsns {
		if got[uint64(i+1)] != lsn {
			t.Fatalf("txn %d: Append returned LSN %d, the file has it at %d", i+1, lsn, got[uint64(i+1)])
		}
	}
}
