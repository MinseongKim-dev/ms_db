package storage

import (
	"testing"

	"github.com/MinseongKim-dev/ms_db/telemetry"
)

// Telemetry completion criterion, storage side: buffer pool and B+Tree
// operations with known behaviour emit exactly the expected events, and with
// no bus (or a disabled one) emit nothing.

func drainEvents(b *telemetry.Bus) []telemetry.Event {
	var out []telemetry.Event
	for {
		select {
		case e := <-b.Events():
			out = append(out, e)
		default:
			return out
		}
	}
}

func countKinds(events []telemetry.Event) map[telemetry.Kind]int {
	c := map[telemetry.Kind]int{}
	for _, e := range events {
		c[e.Kind]++
	}
	return c
}

// TestBufferPoolEventSequence walks a 1-frame pool through hits, misses and
// evictions of clean and dirty pages, and checks the exact event stream.
func TestBufferPoolEventSequence(t *testing.T) {
	bp, _, _ := newPool(t, 1)
	// Setup (bus off): pages p0, p1, p2 exist on disk; p2 is resident, clean.
	p0 := mustNewPage(t, bp).ID()
	mustUnpin(t, bp, p0, true)
	p1 := mustNewPage(t, bp).ID()
	mustUnpin(t, bp, p1, true)
	p2 := mustNewPage(t, bp).ID()
	mustUnpin(t, bp, p2, false)

	bus := telemetry.New(64)
	bp.SetTelemetry(bus)
	bus.Enable()

	mustFetch(t, bp, p0) // miss; evicts clean p2 (no write-back)
	mustUnpin(t, bp, p0, true)
	mustFetch(t, bp, p0) // hit
	mustUnpin(t, bp, p0, false)
	mustFetch(t, bp, p1) // miss; evicts dirty p0 (write-back first)
	mustUnpin(t, bp, p1, false)

	type ev struct {
		kind telemetry.Kind
		page PageID
	}
	want := []ev{
		{telemetry.BufferMiss, p0},
		{telemetry.BufferEvict, p2},
		{telemetry.BufferHit, p0},
		{telemetry.BufferMiss, p1},
		{telemetry.BufferWriteBack, p0},
		{telemetry.BufferEvict, p0},
	}
	got := drainEvents(bus)
	if len(got) != len(want) {
		t.Fatalf("got %d events %+v, want %d", len(got), got, len(want))
	}
	for i, w := range want {
		if got[i].Kind != w.kind || PageID(got[i].Page) != w.page {
			t.Fatalf("event %d = %v page %d, want %v page %d", i, got[i].Kind, got[i].Page, w.kind, w.page)
		}
	}
	if bus.Dropped() != 0 {
		t.Fatalf("dropped %d events", bus.Dropped())
	}
}

func TestFlushAllEmitsWriteBackPerDirtyPage(t *testing.T) {
	bp, _, _ := newPool(t, 8)
	bus := telemetry.New(64)
	bp.SetTelemetry(bus)
	for i := 0; i < 5; i++ {
		mustUnpin(t, bp, mustNewPage(t, bp).ID(), i%2 == 0) // 3 dirty, 2 clean
	}
	bus.Enable()
	if err := bp.FlushAll(); err != nil {
		t.Fatal(err)
	}
	c := countKinds(drainEvents(bus))
	if c[telemetry.BufferWriteBack] != 3 || len(c) != 1 {
		t.Fatalf("FlushAll events = %v, want exactly 3 write-backs", c)
	}
}

func TestNoEventsWithoutEnabledBus(t *testing.T) {
	// No bus attached at all: everything must keep working.
	bt, dm, _ := openTree(t, smallFanout)
	defer dm.Close()
	for k := int64(0); k < 100; k++ {
		mustInsertKey(t, bt, k)
	}

	// Attached but disabled: no events, no drops.
	bus := telemetry.New(8)
	bt.SetTelemetry(bus)
	bt.bp.SetTelemetry(bus)
	for k := int64(100); k < 200; k++ {
		mustInsertKey(t, bt, k)
	}
	for k := int64(0); k < 150; k++ {
		if err := bt.Delete(k); err != nil {
			t.Fatal(err)
		}
	}
	if got := drainEvents(bus); len(got) != 0 || bus.Dropped() != 0 {
		t.Fatalf("disabled bus produced %d events, %d drops", len(got), bus.Dropped())
	}
}

// nodeCounts walks the tree and returns its leaf and internal node counts.
func nodeCounts(t *testing.T, bt *BTree) (leaves, internals int) {
	t.Helper()
	var walk func(id PageID)
	walk = func(id PageID) {
		n, err := bt.readNode(id)
		if err != nil {
			t.Fatal(err)
		}
		if n.leaf {
			leaves++
			return
		}
		internals++
		for _, c := range n.children {
			walk(c)
		}
	}
	walk(bt.root)
	return leaves, internals
}

// TestBTreeSplitEventsMatchTreeShape inserts into a fresh tree and checks
// the event counts against the final shape: every node except the first
// root came from a split or a root change, and every root change raised the
// height by one.
func TestBTreeSplitEventsMatchTreeShape(t *testing.T) {
	bt, dm, _ := openTree(t, smallFanout)
	defer dm.Close()
	bus := telemetry.New(4096)
	bt.SetTelemetry(bus)
	bus.Enable()

	for k := int64(0); k < 300; k++ {
		mustInsertKey(t, bt, k)
	}
	events := drainEvents(bus)
	if bus.Dropped() != 0 {
		t.Fatalf("dropped %d events; enlarge the test buffer", bus.Dropped())
	}

	var leafSplits, internalSplits, rootChanges int
	for _, e := range events {
		switch e.Kind {
		case telemetry.BTreeSplit:
			if e.Arg == SplitLeaf {
				leafSplits++
			} else {
				internalSplits++
			}
		case telemetry.BTreeRootChange:
			rootChanges++
		case telemetry.BTreeMerge, telemetry.BTreeBorrow:
			t.Fatalf("insert-only workload emitted %v", e.Kind)
		}
	}
	leaves, internals := nodeCounts(t, bt)
	if leafSplits != leaves-1 {
		t.Fatalf("leaf splits = %d, want leaves-1 = %d", leafSplits, leaves-1)
	}
	if internalSplits+rootChanges != internals {
		t.Fatalf("internal splits %d + root changes %d != internal nodes %d", internalSplits, rootChanges, internals)
	}
	if rootChanges != treeHeight(t, bt)-1 {
		t.Fatalf("root changes = %d, want height-1 = %d", rootChanges, treeHeight(t, bt)-1)
	}
	if rootChanges < 3 {
		t.Fatalf("only %d root changes; the test should grow several levels", rootChanges)
	}
}

// TestBTreeDeleteEventsMatchShrink deletes every key: each merge removes one
// node and each root collapse removes the old root, so together they account
// for every node but the final root.
func TestBTreeDeleteEventsMatchShrink(t *testing.T) {
	bt, dm, _ := openTree(t, smallFanout)
	defer dm.Close()
	for k := int64(0); k < 300; k++ {
		mustInsertKey(t, bt, k)
	}
	leaves, internals := nodeCounts(t, bt)
	nodesBefore := leaves + internals
	heightBefore := treeHeight(t, bt)

	bus := telemetry.New(4096)
	bt.SetTelemetry(bus)
	bus.Enable()
	for k := int64(0); k < 300; k++ {
		if err := bt.Delete(k); err != nil {
			t.Fatal(err)
		}
	}
	if bus.Dropped() != 0 {
		t.Fatalf("dropped %d events", bus.Dropped())
	}
	c := countKinds(drainEvents(bus))
	if c[telemetry.BTreeSplit] != 0 {
		t.Fatal("delete-only workload emitted splits")
	}
	if c[telemetry.BTreeRootChange] != heightBefore-1 {
		t.Fatalf("root changes = %d, want %d", c[telemetry.BTreeRootChange], heightBefore-1)
	}
	if c[telemetry.BTreeMerge]+c[telemetry.BTreeRootChange] != nodesBefore-1 {
		t.Fatalf("merges %d + root collapses %d != removed nodes %d",
			c[telemetry.BTreeMerge], c[telemetry.BTreeRootChange], nodesBefore-1)
	}
	if c[telemetry.BTreeBorrow] == 0 {
		t.Fatal("expected some borrows while emptying the tree")
	}
}
