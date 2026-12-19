package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	tableHeapMagic uint32 = 0x48454150 // "HEAP"
	heapMetaPageID PageID = 0

	// heapPageHeaderSize is the next-page pointer in front of each data
	// page's slotted area.
	heapPageHeaderSize = 4

	// MaxHeapTupleSize is the largest tuple a TableHeap can store: one that
	// fills an empty data page after its next-page pointer.
	MaxHeapTupleSize = MaxTupleSize - heapPageHeaderSize
)

var ErrCorruptTableHeap = errors.New("storage: corrupt table heap")

// TableHeap stores a table's tuples as a singly linked chain of slotted
// pages in its own file, accessed through a BufferPool.
//
// Page 0 is a meta page (magic | first data page | last data page). Every
// other page is a data page:
//
//	[0:4)  next data page, or InvalidPageID for the last one
//	[4:)   SlottedPage area
//
// A tuple's RID is (data page, slot). Inserts only ever go to the last page,
// so space freed by deletes on earlier pages is not reused and a
// delete-heavy table keeps growing; a free-space map would fix that later.
//
// Like SlottedPage, a deleted slot may be reused by a later insert on the
// same page, so a stale RID can end up naming a different tuple. Nothing
// holds RIDs across deletes yet; secondary indexes and MVCC will have to.
//
// Not safe for concurrent use (Phase 3), and crash consistency waits for the
// WAL (Phase 4). Every page access pins the page only for the duration of the
// call, so the heap never holds a pin between calls, even on error paths.
type TableHeap struct {
	bp    *BufferPool
	first PageID
	last  PageID
}

// OpenTableHeap opens the heap stored in bp's file, creating an empty heap
// (meta page plus one empty data page) if the file is empty.
func OpenTableHeap(bp *BufferPool) (*TableHeap, error) {
	if bp.dm.NumPages() > 0 {
		return loadTableHeap(bp)
	}

	meta, err := bp.NewPage()
	if err != nil {
		return nil, err
	}
	if err := bp.UnpinPage(meta.ID(), false); err != nil {
		return nil, err
	}
	if meta.ID() != heapMetaPageID {
		return nil, fmt.Errorf("storage: heap meta page allocated at %d, want %d", meta.ID(), heapMetaPageID)
	}
	first, err := newHeapPage(bp)
	if err != nil {
		return nil, err
	}
	th := &TableHeap{bp: bp, first: first, last: first}
	if err := th.writeMeta(); err != nil {
		return nil, err
	}
	return th, nil
}

func loadTableHeap(bp *BufferPool) (*TableHeap, error) {
	meta, err := bp.FetchPage(heapMetaPageID)
	if err != nil {
		return nil, err
	}
	buf := meta.Data()
	magic := binary.LittleEndian.Uint32(buf[0:4])
	th := &TableHeap{
		bp:    bp,
		first: PageID(binary.LittleEndian.Uint32(buf[4:8])),
		last:  PageID(binary.LittleEndian.Uint32(buf[8:12])),
	}
	if err := bp.UnpinPage(heapMetaPageID, false); err != nil {
		return nil, err
	}
	if magic != tableHeapMagic {
		return nil, fmt.Errorf("%w: bad meta page magic", ErrCorruptTableHeap)
	}
	return th, nil
}

func (th *TableHeap) writeMeta() error {
	meta, err := th.bp.FetchPage(heapMetaPageID)
	if err != nil {
		return err
	}
	buf := meta.Data()
	binary.LittleEndian.PutUint32(buf[0:4], tableHeapMagic)
	binary.LittleEndian.PutUint32(buf[4:8], uint32(th.first))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(th.last))
	return th.bp.UnpinPage(heapMetaPageID, true)
}

// newHeapPage allocates and formats an empty data page at the end of the
// chain-to-be. The caller links it in.
func newHeapPage(bp *BufferPool) (PageID, error) {
	p, err := bp.NewPage()
	if err != nil {
		return InvalidPageID, err
	}
	setNextHeapPage(p.Data(), InvalidPageID)
	InitSlottedPage(p.Data()[heapPageHeaderSize:])
	return p.ID(), bp.UnpinPage(p.ID(), true)
}

func nextHeapPage(buf []byte) PageID {
	return PageID(binary.LittleEndian.Uint32(buf[0:heapPageHeaderSize]))
}

func setNextHeapPage(buf []byte, id PageID) {
	binary.LittleEndian.PutUint32(buf[0:heapPageHeaderSize], uint32(id))
}

// withDataPage pins data page id, hands its slotted area to fn and unpins it,
// marking it dirty only if fn reports a change.
func (th *TableHeap) withDataPage(id PageID, fn func(buf []byte, sp *SlottedPage) (dirty bool, err error)) error {
	if id == heapMetaPageID {
		return fmt.Errorf("%w: page %d is the heap meta page", ErrSlotNotFound, id)
	}
	p, err := th.bp.FetchPage(id)
	if err != nil {
		return err
	}
	dirty := false
	sp, err := LoadSlottedPage(p.Data()[heapPageHeaderSize:])
	if err == nil {
		dirty, err = fn(p.Data(), sp)
	}
	if uerr := th.bp.UnpinPage(id, dirty); err == nil {
		err = uerr
	}
	return err
}

// Insert stores a copy of tuple and returns its RID.
func (th *TableHeap) Insert(tuple []byte) (RID, error) {
	if len(tuple) > MaxHeapTupleSize {
		return RID{}, fmt.Errorf("%w: %d > %d", ErrTupleTooLarge, len(tuple), MaxHeapTupleSize)
	}

	rid, fits, err := th.insertInto(th.last, tuple)
	if err != nil || fits {
		return rid, err
	}

	// Last page is full: append a new page and link it before inserting,
	// so the tuple is never on a page the chain cannot reach.
	id, err := newHeapPage(th.bp)
	if err != nil {
		return RID{}, err
	}
	if err := th.withDataPage(th.last, func(buf []byte, _ *SlottedPage) (bool, error) {
		setNextHeapPage(buf, id)
		return true, nil
	}); err != nil {
		return RID{}, err
	}
	th.last = id
	if err := th.writeMeta(); err != nil {
		return RID{}, err
	}

	rid, fits, err = th.insertInto(id, tuple)
	if err == nil && !fits {
		err = fmt.Errorf("%w: %d-byte tuple does not fit an empty page", ErrPageFull, len(tuple))
	}
	return rid, err
}

func (th *TableHeap) insertInto(id PageID, tuple []byte) (rid RID, fits bool, err error) {
	err = th.withDataPage(id, func(_ []byte, sp *SlottedPage) (bool, error) {
		if !sp.CanInsert(len(tuple)) {
			return false, nil
		}
		slot, err := sp.Insert(tuple)
		if err != nil {
			return false, err
		}
		rid, fits = RID{Page: id, Slot: slot}, true
		return true, nil
	})
	return rid, fits, err
}

// Get returns a copy of the tuple at rid, or ErrSlotNotFound if it was
// deleted or never existed.
func (th *TableHeap) Get(rid RID) ([]byte, error) {
	var out []byte
	err := th.withDataPage(rid.Page, func(_ []byte, sp *SlottedPage) (bool, error) {
		var err error
		out, err = sp.Get(rid.Slot)
		return false, err
	})
	return out, err
}

// Delete removes the tuple at rid. It returns ErrSlotNotFound if there is no
// live tuple there.
func (th *TableHeap) Delete(rid RID) error {
	return th.withDataPage(rid.Page, func(_ []byte, sp *SlottedPage) (bool, error) {
		if err := sp.Delete(rid.Slot); err != nil {
			return false, err
		}
		return true, nil
	})
}

// Overwrite replaces the tuple at rid in place with data of the same length
// (ErrTupleSizeChanged otherwise), keeping its RID.
func (th *TableHeap) Overwrite(rid RID, data []byte) error {
	return th.withDataPage(rid.Page, func(_ []byte, sp *SlottedPage) (bool, error) {
		if err := sp.Overwrite(rid.Slot, data); err != nil {
			return false, err
		}
		return true, nil
	})
}

// TableIterator scans a TableHeap in RID order (page chain order, then slot).
//
// It holds only a cursor between Next calls, never a pin, so an executor can
// abandon a scan at any point without leaking a buffer frame. Tuples inserted
// during the scan are returned if they land after the cursor.
type TableIterator struct {
	th   *TableHeap
	page PageID
	slot int
}

// Iterator returns a scan positioned before the first tuple.
func (th *TableHeap) Iterator() *TableIterator {
	return &TableIterator{th: th, page: th.first}
}

// Next returns the next live tuple. ok is false once the scan is exhausted.
func (it *TableIterator) Next() (rid RID, tuple []byte, ok bool, err error) {
	for it.page != InvalidPageID {
		next := InvalidPageID
		err = it.th.withDataPage(it.page, func(buf []byte, sp *SlottedPage) (bool, error) {
			for ; it.slot < sp.NumSlots(); it.slot++ {
				t, gerr := sp.Get(SlotID(it.slot))
				if errors.Is(gerr, ErrSlotNotFound) {
					continue
				}
				if gerr != nil {
					return false, gerr
				}
				rid, tuple, ok = RID{Page: it.page, Slot: SlotID(it.slot)}, t, true
				it.slot++
				return false, nil
			}
			next = nextHeapPage(buf)
			return false, nil
		})
		if err != nil || ok {
			return rid, tuple, ok, err
		}
		it.page, it.slot = next, 0
	}
	return RID{}, nil, false, nil
}
