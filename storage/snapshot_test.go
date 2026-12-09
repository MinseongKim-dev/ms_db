package storage

import (
	"bytes"
	"math"
	"reflect"
	"testing"

	"github.com/MinseongKim-dev/ms_db/telemetry"
)

// Studio v0 criterion, storage side: observing the engine must not change
// it. PeekPage and the snapshots read state without pinning, reordering the
// LRU, loading pages into the pool, or emitting telemetry.

func TestPeekPageDoesNotDisturbPool(t *testing.T) {
	bp, _, _ := newPool(t, 2)
	a := mustNewPage(t, bp).ID()
	copy(mustFetch(t, bp, a).Data(), "resident and dirty")
	mustUnpin(t, bp, a, true)
	mustUnpin(t, bp, a, true)
	b := mustNewPage(t, bp).ID()
	mustUnpin(t, bp, b, false)
	c := mustNewPage(t, bp).ID() // evicts a (LRU), writing it back
	mustUnpin(t, bp, c, false)

	bus := telemetry.New(16)
	bp.SetTelemetry(bus)
	bus.Enable()
	before := bp.Snapshot()

	buf := make([]byte, PageDataSize)
	if err := bp.PeekPage(b, buf); err != nil { // resident
		t.Fatal(err)
	}
	if err := bp.PeekPage(a, buf); err != nil { // not resident: read from disk
		t.Fatal(err)
	}
	if !bytes.HasPrefix(buf, []byte("resident and dirty")) {
		t.Fatal("PeekPage of an evicted page did not read the written-back data")
	}
	if err := bp.PeekPage(999, buf); err == nil {
		t.Fatal("PeekPage of a missing page succeeded")
	}

	if after := bp.Snapshot(); !reflect.DeepEqual(before, after) {
		t.Fatalf("PeekPage changed the pool:\nbefore %+v\nafter  %+v", before, after)
	}
	if resident(bp, a) {
		t.Fatal("PeekPage loaded a page into the pool")
	}
	if n := len(drainEvents(bus)); n != 0 {
		t.Fatalf("PeekPage emitted %d events", n)
	}
}

func TestPeekPageSeesUnflushedDirtyFrame(t *testing.T) {
	bp, dm, _ := newPool(t, 2)
	p := mustNewPage(t, bp)
	copy(p.Data(), "only in memory")
	mustUnpin(t, bp, p.ID(), true)

	disk := make([]byte, PageDataSize)
	if err := dm.ReadPage(p.ID(), disk); err != nil {
		t.Fatal(err)
	}
	if bytes.HasPrefix(disk, []byte("only in memory")) {
		t.Fatal("test setup: page already on disk")
	}
	buf := make([]byte, PageDataSize)
	if err := bp.PeekPage(p.ID(), buf); err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(buf, []byte("only in memory")) {
		t.Fatal("PeekPage returned the stale disk copy instead of the dirty frame")
	}
}

func TestBufferPoolSnapshot(t *testing.T) {
	bp, _, _ := newPool(t, 4)
	a := mustNewPage(t, bp).ID() // stays pinned
	b := mustNewPage(t, bp).ID()
	mustUnpin(t, bp, b, true)
	c := mustNewPage(t, bp).ID()
	mustUnpin(t, bp, c, false)

	snap := bp.Snapshot()
	if len(snap) != 4 || bp.Size() != 4 {
		t.Fatalf("snapshot has %d frames, Size %d; want 4", len(snap), bp.Size())
	}
	byPage := map[PageID]FrameInfo{}
	free := 0
	for i, f := range snap {
		if f.Frame != i {
			t.Fatalf("frame %d reports index %d", i, f.Frame)
		}
		if f.Page == InvalidPageID {
			free++
			continue
		}
		byPage[f.Page] = f
	}
	if free != 1 {
		t.Fatalf("%d free frames, want 1", free)
	}
	if f := byPage[a]; f.Pins != 1 || f.LRURank != -1 {
		t.Fatalf("pinned page: %+v", f)
	}
	// b was unpinned first, so it is the next eviction victim (rank 0).
	if f := byPage[b]; f.Pins != 0 || !f.Dirty || f.LRURank != 0 {
		t.Fatalf("page b: %+v", f)
	}
	if f := byPage[c]; f.Dirty || f.LRURank != 1 {
		t.Fatalf("page c: %+v", f)
	}
}

func TestBTreeSnapshotMatchesTree(t *testing.T) {
	bt, dm, _ := openTree(t, smallFanout)
	defer dm.Close()
	for k := int64(0); k < 200; k++ {
		mustInsertKey(t, bt, k*3)
	}
	bus := telemetry.New(16)
	bt.bp.SetTelemetry(bus)
	bus.Enable()

	snap, err := bt.Snapshot(0)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(drainEvents(bus)); n != 0 {
		t.Fatalf("Snapshot emitted %d buffer events", n)
	}
	checkNoPins(t, bt)

	if snap.Root != bt.root || snap.Height != treeHeight(t, bt) || snap.Truncated {
		t.Fatalf("root %d height %d truncated %v", snap.Root, snap.Height, snap.Truncated)
	}
	leaves, internals := nodeCounts(t, bt)
	if len(snap.Nodes) != leaves+internals {
		t.Fatalf("snapshot has %d nodes, tree has %d", len(snap.Nodes), leaves+internals)
	}

	// Keys of the leaves, read in snapshot order (left to right per level),
	// must equal a full range scan.
	var fromSnap []int64
	for _, n := range snap.Nodes {
		if n.Leaf {
			fromSnap = append(fromSnap, n.Keys...)
		}
	}
	var fromScan []int64
	bt.RangeScan(math.MinInt64, math.MaxInt64, func(k int64, _ RID) bool {
		fromScan = append(fromScan, k)
		return true
	})
	if !reflect.DeepEqual(fromSnap, fromScan) {
		t.Fatal("leaf keys in snapshot differ from range scan")
	}
	if snap.Nodes[0].Page != bt.root || snap.Nodes[0].Depth != 0 {
		t.Fatalf("first node %+v is not the root", snap.Nodes[0])
	}
}

func TestBTreeSnapshotTruncates(t *testing.T) {
	bt, dm, _ := openTree(t, smallFanout)
	defer dm.Close()
	for k := int64(0); k < 200; k++ {
		mustInsertKey(t, bt, k)
	}
	snap, err := bt.Snapshot(5)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Nodes) != 5 || !snap.Truncated {
		t.Fatalf("got %d nodes, truncated=%v; want 5, true", len(snap.Nodes), snap.Truncated)
	}
	if snap.Height != treeHeight(t, bt) {
		t.Fatalf("truncated snapshot height %d, want %d", snap.Height, treeHeight(t, bt))
	}
}
