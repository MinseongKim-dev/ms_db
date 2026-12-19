package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	tableHeapMagic uint32 = 0x48454150 // "HEAP"
	heapMetaPageID PageID = 0

	// heapPageHeaderSize is the pageLSN and next-page pointer in front of
	// each data page's slotted area.
	heapPageHeaderSize = pageLSNSize + 4

	// MaxHeapTupleSize is the largest tuple a TableHeap can store: one that
	// fills an empty data page after its header.
	MaxHeapTupleSize = MaxTupleSize - heapPageHeaderSize
)

var ErrCorruptTableHeap = errors.New("storage: corrupt table heap")

// TableHeap stores a table's tuples as a singly linked chain of slotted
// pages in its own file, accessed through a BufferPool.
//
// Page 0 is a meta page; every other page is a data page:
//
//	meta: [0:8) pageLSN | [8:12) magic | [12:16) first | [16:20) last
//	data: [0:8) pageLSN | [8:12) next data page or InvalidPageID | [12:) SlottedPage
//
// A tuple's RID is (data page, slot). Inserts only ever go to the last page,
// so space freed by deletes on earlier pages is not reused and a
// delete-heavy table keeps growing; a free-space map would fix that later.
//
// With a Logger (OpenTableHeapLogged), every change is logged as a
// physiological LogRecord and the changed pages are stamped with its LSN,
// and the buffer pool flushes the log up to a page's LSN before writing the
// page (the WAL rule). Without one, pageLSNs stay 0.
//
// Not safe for concurrent use: callers serialize access (execution holds a
// per-table latch). Every page access pins the page only for the duration of
// the call, so the heap never holds a pin between calls, even on errors.
type TableHeap struct {
	bp    *BufferPool
	first PageID
	last  PageID
	log   Logger // nil: no write-ahead logging
	file  string // name in log records
}

// OpenTableHeap opens the heap stored in bp's file without logging,
// creating an empty heap (meta page plus one data page) if the file is
// empty.
func OpenTableHeap(bp *BufferPool) (*TableHeap, error) {
	return OpenTableHeapLogged(bp, nil, "")
}

// OpenTableHeapLogged opens the heap with write-ahead logging to l; file is
// the name recovery will use to find this heap's file again. It installs the
// WAL rule on bp, so bp must serve only this heap.
func OpenTableHeapLogged(bp *BufferPool, l Logger, file string) (*TableHeap, error) {
	if bp.Size() < 3 {
		return nil, fmt.Errorf("storage: a table heap needs a buffer pool of at least 3 frames, got %d", bp.Size())
	}
	if l != nil {
		bp.SetBeforeWrite(func(data []byte) error { return l.FlushUpTo(PageLSN(data)) })
	}
	if bp.dm.NumPages() > 0 {
		th, err := loadTableHeap(bp)
		if th != nil {
			th.log, th.file = l, file
			return th, nil
		}
		if !errors.Is(err, errHeapUninitialized) {
			return nil, err
		}
		// The pages were allocated but the heap was never initialized: a
		// crash hit between allocation and the (unflushed) HeapInit
		// record. Nothing can refer to it yet, so initialize it now.
	}
	return createHeap(bp, l, file)
}

// createHeap formats pages 0 (meta) and 1 (first data page), allocating
// them if needed, and logs and flushes HeapInit at once: a heap whose
// creation is lost in a crash must not leave pages behind that look like a
// heap but are not one.
func createHeap(bp *BufferPool, l Logger, file string) (*TableHeap, error) {
	th := &TableHeap{bp: bp, first: 1, last: 1, log: l, file: file}
	var pages [2]*Page
	for i := range pages {
		var p *Page
		var err error
		if PageID(bp.dm.NumPages()) > PageID(i) {
			p, err = bp.FetchPage(PageID(i))
		} else {
			p, err = bp.NewPage()
		}
		if err == nil && p.ID() != PageID(i) {
			bp.UnpinPage(p.ID(), false)
			err = fmt.Errorf("storage: new heap page allocated at %d, want %d", p.ID(), i)
		}
		if err != nil {
			for _, q := range pages[:i] {
				bp.UnpinPage(q.ID(), false)
			}
			return nil, err
		}
		pages[i] = p
	}
	meta, data := pages[0], pages[1]
	writeHeapMeta(meta.Data(), 1, 1)
	initHeapDataPage(data.Data())
	lsn, err := th.logChange(&LogRecord{Kind: LogHeapInit}, ref(meta), ref(data))
	if err == nil && l != nil {
		err = l.FlushUpTo(lsn)
	}
	for _, p := range pages {
		if uerr := bp.UnpinPage(p.ID(), true); err == nil {
			err = uerr
		}
	}
	if err != nil {
		return nil, err
	}
	return th, nil
}

var errHeapUninitialized = errors.New("storage: heap file not initialized")

func loadTableHeap(bp *BufferPool) (*TableHeap, error) {
	meta, err := bp.FetchPage(heapMetaPageID)
	if err != nil {
		return nil, err
	}
	magic := binary.LittleEndian.Uint32(meta.Data()[8:12])
	first, last := readHeapMeta(meta.Data())
	lsn := PageLSN(meta.Data())
	if err := bp.UnpinPage(heapMetaPageID, false); err != nil {
		return nil, err
	}
	if magic == 0 && lsn == 0 && first == 0 && last == 0 {
		return nil, errHeapUninitialized
	}
	if magic != tableHeapMagic {
		return nil, fmt.Errorf("%w: bad meta page magic", ErrCorruptTableHeap)
	}
	return &TableHeap{bp: bp, first: first, last: last}, nil
}

func writeHeapMeta(buf []byte, first, last PageID) {
	binary.LittleEndian.PutUint32(buf[8:12], tableHeapMagic)
	binary.LittleEndian.PutUint32(buf[12:16], uint32(first))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(last))
}

func readHeapMeta(buf []byte) (first, last PageID) {
	return PageID(binary.LittleEndian.Uint32(buf[12:16])), PageID(binary.LittleEndian.Uint32(buf[16:20]))
}

func initHeapDataPage(buf []byte) {
	setNextHeapPage(buf, InvalidPageID)
	InitSlottedPage(buf[heapPageHeaderSize:])
}

// logChange appends r for this heap, stamps its LSN on every changed page
// (which must still be pinned) and offers each page to the log for a full
// page image. A no-op returning 0 without a logger.
func (th *TableHeap) logChange(r *LogRecord, pages ...pageRef) (LSN, error) {
	if th.log == nil {
		return 0, nil
	}
	r.File = th.file
	lsn, err := th.log.Append(r)
	if err != nil {
		return 0, err
	}
	for _, p := range pages {
		setPageLSN(p.buf, lsn)
	}
	for _, p := range pages {
		img, err := th.log.PageImage(th.file, p.id, p.buf)
		if err != nil {
			return 0, err
		}
		if img > 0 {
			setPageLSN(p.buf, img)
			if img > lsn {
				lsn = img
			}
		}
	}
	return lsn, nil
}

// pageRef names a pinned page buffer for logChange.
type pageRef struct {
	id  PageID
	buf []byte
}

func ref(p *Page) pageRef { return pageRef{p.ID(), p.Data()} }

func nextHeapPage(buf []byte) PageID {
	return PageID(binary.LittleEndian.Uint32(buf[pageLSNSize:heapPageHeaderSize]))
}

func setNextHeapPage(buf []byte, id PageID) {
	binary.LittleEndian.PutUint32(buf[pageLSNSize:heapPageHeaderSize], uint32(id))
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

// Insert stores a copy of tuple without a transaction (txn 0) and returns
// its RID.
func (th *TableHeap) Insert(tuple []byte) (RID, error) { return th.InsertTxn(0, tuple) }

// InsertTxn stores a copy of tuple on behalf of txn and returns its RID.
func (th *TableHeap) InsertTxn(txn uint64, tuple []byte) (RID, error) {
	if len(tuple) > MaxHeapTupleSize {
		return RID{}, fmt.Errorf("%w: %d > %d", ErrTupleTooLarge, len(tuple), MaxHeapTupleSize)
	}

	rid, fits, err := th.insertInto(txn, th.last, tuple)
	if err != nil || fits {
		return rid, err
	}
	id, err := th.appendPage()
	if err != nil {
		return RID{}, err
	}
	rid, fits, err = th.insertInto(txn, id, tuple)
	if err == nil && !fits {
		err = fmt.Errorf("%w: %d-byte tuple does not fit an empty page", ErrPageFull, len(tuple))
	}
	return rid, err
}

// appendPage adds an empty data page after the last one. The new page, the
// old last page's next pointer and the meta page's last pointer change
// under one log record, so recovery redoes all three or none is missing.
func (th *TableHeap) appendPage() (PageID, error) {
	np, err := th.bp.NewPage()
	if err != nil {
		return InvalidPageID, err
	}
	prevP, err := th.bp.FetchPage(th.last)
	if err != nil {
		th.bp.UnpinPage(np.ID(), false)
		return InvalidPageID, err
	}
	meta, err := th.bp.FetchPage(heapMetaPageID)
	if err != nil {
		th.bp.UnpinPage(np.ID(), false)
		th.bp.UnpinPage(prevP.ID(), false)
		return InvalidPageID, err
	}
	id, prev := np.ID(), prevP.ID()
	initHeapDataPage(np.Data())
	setNextHeapPage(prevP.Data(), id)
	writeHeapMeta(meta.Data(), th.first, id)
	_, err = th.logChange(&LogRecord{Kind: LogHeapNewPage, Page: id, Prev: prev}, ref(np), ref(prevP), ref(meta))
	for _, pid := range []PageID{id, prev, heapMetaPageID} {
		if uerr := th.bp.UnpinPage(pid, true); err == nil {
			err = uerr
		}
	}
	if err != nil {
		return InvalidPageID, err
	}
	th.last = id
	return id, nil
}

func (th *TableHeap) insertInto(txn uint64, id PageID, tuple []byte) (rid RID, fits bool, err error) {
	err = th.withDataPage(id, func(buf []byte, sp *SlottedPage) (bool, error) {
		if !sp.CanInsert(len(tuple)) {
			return false, nil
		}
		slot, err := sp.Insert(tuple)
		if err != nil {
			return false, err
		}
		rid, fits = RID{Page: id, Slot: slot}, true
		_, err = th.logChange(&LogRecord{Kind: LogHeapInsert, Txn: txn, Page: id, Slot: slot, New: tuple}, pageRef{id, buf})
		return true, err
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

// Delete removes the tuple at rid without a transaction (txn 0). It
// returns ErrSlotNotFound if there is no live tuple there.
func (th *TableHeap) Delete(rid RID) error { return th.DeleteTxn(0, rid) }

// DeleteTxn removes the tuple at rid on behalf of txn.
func (th *TableHeap) DeleteTxn(txn uint64, rid RID) error {
	return th.withDataPage(rid.Page, func(buf []byte, sp *SlottedPage) (bool, error) {
		old, err := sp.Get(rid.Slot)
		if err != nil {
			return false, err
		}
		if err := sp.Delete(rid.Slot); err != nil {
			return false, err
		}
		_, err = th.logChange(&LogRecord{Kind: LogHeapDelete, Txn: txn, Page: rid.Page, Slot: rid.Slot, Old: old}, pageRef{rid.Page, buf})
		return true, err
	})
}

// Overwrite replaces the tuple at rid in place with data of the same length
// (ErrTupleSizeChanged otherwise), keeping its RID, without a transaction.
func (th *TableHeap) Overwrite(rid RID, data []byte) error { return th.OverwriteTxn(0, rid, data) }

// OverwriteTxn is Overwrite on behalf of txn.
func (th *TableHeap) OverwriteTxn(txn uint64, rid RID, data []byte) error {
	return th.withDataPage(rid.Page, func(buf []byte, sp *SlottedPage) (bool, error) {
		old, err := sp.Get(rid.Slot)
		if err != nil {
			return false, err
		}
		if err := sp.Overwrite(rid.Slot, data); err != nil {
			return false, err
		}
		_, err = th.logChange(&LogRecord{Kind: LogHeapOverwrite, Txn: txn, Page: rid.Page, Slot: rid.Slot, Old: old, New: data}, pageRef{rid.Page, buf})
		return true, err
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
