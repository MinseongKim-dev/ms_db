package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// LSN is a log sequence number: the position of a record in the write-ahead
// log. 0 means "never logged". Every heap page stores the LSN of the last
// record that changed it (its pageLSN).
type LSN uint64

// LogKind identifies a heap log record.
type LogKind uint8

const (
	// LogHeapInit: a new heap file got its meta page (0) and first data
	// page (1).
	LogHeapInit LogKind = iota + 1
	// LogHeapNewPage: data page Page was appended after page Prev (Prev's
	// next pointer and the meta page's last pointer now name Page).
	LogHeapNewPage
	// LogHeapInsert: tuple New was inserted into Page at Slot.
	LogHeapInsert
	// LogHeapOverwrite: the tuple at Page/Slot changed from Old to New
	// (same length).
	LogHeapOverwrite
	// LogHeapDelete: the tuple Old at Page/Slot was deleted.
	LogHeapDelete
	// LogHeapImage: New is a full image of Page (whose own pageLSN says
	// which change it reflects). Logged on the first change to a page after
	// a checkpoint, so redo can rebuild a page torn by a crash mid-write.
	LogHeapImage
)

func (k LogKind) String() string {
	switch k {
	case LogHeapInit:
		return "HeapInit"
	case LogHeapNewPage:
		return "HeapNewPage"
	case LogHeapInsert:
		return "HeapInsert"
	case LogHeapOverwrite:
		return "HeapOverwrite"
	case LogHeapDelete:
		return "HeapDelete"
	case LogHeapImage:
		return "HeapImage"
	}
	return fmt.Sprintf("LogKind(%d)", uint8(k))
}

// LogRecord describes one physiological change to a heap: which page, and
// what happened to which slot. Redo replays it on the page; recovery derives
// undo from it. Txn is the transaction that caused it (0 for structural
// changes and non-transactional writes, which are never undone).
type LogRecord struct {
	Kind LogKind
	Txn  uint64
	File string // heap file name, relative to the database directory
	Page PageID
	Prev PageID // LogHeapNewPage only
	Slot SlotID
	Old  []byte // before image (Overwrite, Delete)
	New  []byte // after image (Insert, Overwrite)
}

// Logger is the write-ahead log as the heap sees it. The recovery package
// implements it; storage depends only on this interface.
type Logger interface {
	// Append adds a record to the log (not necessarily durable yet) and
	// returns its LSN.
	Append(r *LogRecord) (LSN, error)
	// FlushUpTo makes every record with LSN <= lsn durable.
	FlushUpTo(lsn LSN) error
	// PageImage is called with every page buffer right after a change to
	// it was logged and stamped. The log appends a LogHeapImage of it if
	// this is the page's first change since the last checkpoint, and
	// returns that record's LSN (0 if none). The heap then stamps the page
	// with it, so the WAL rule also covers the image: the page cannot reach
	// disk before its image is durable.
	PageImage(file string, page PageID, data []byte) (LSN, error)
}

// TornPagesError reports pages that redo could not read because their
// checksum failed (torn by a crash mid-write). The rest of the record was
// still applied; a later LogHeapImage of the page repairs it.
type TornPagesError struct {
	File  string
	Pages []PageID
}

func (e *TornPagesError) Error() string {
	return fmt.Sprintf("storage: torn pages %v in %s", e.Pages, e.File)
}

// Every heap page (meta and data) starts with its pageLSN.
const pageLSNSize = 8

// PageLSN returns the LSN stored in a heap page buffer.
func PageLSN(buf []byte) LSN { return LSN(binary.LittleEndian.Uint64(buf[0:pageLSNSize])) }

func setPageLSN(buf []byte, lsn LSN) { binary.LittleEndian.PutUint64(buf[0:pageLSNSize], uint64(lsn)) }

// ApplyLogRecord redoes r (logged at lsn) directly on the pages of dm, which
// must be r.File. Each page is changed only if its pageLSN is older than
// lsn, so applying a record twice, or to a page that already reached disk
// with the change, is a no-op. Pages missing from the file are allocated.
//
// It runs before any buffer pool is open on the file (during recovery).
func ApplyLogRecord(dm *DiskManager, r *LogRecord, lsn LSN) error {
	var torn []PageID
	// each applies one page's part of the record. A torn page is noted and
	// skipped so the record's other pages are still redone.
	each := func(id PageID, fn func(buf []byte) error) error {
		err := redoPage(dm, id, lsn, fn)
		if errors.Is(err, ErrChecksumMismatch) {
			torn = append(torn, id)
			return nil
		}
		return err
	}
	var err error
	switch r.Kind {
	case LogHeapInit:
		if err = each(heapMetaPageID, func(buf []byte) error {
			writeHeapMeta(buf, 1, 1)
			return nil
		}); err == nil {
			err = each(1, func(buf []byte) error {
				initHeapDataPage(buf)
				return nil
			})
		}
	case LogHeapNewPage:
		if err = each(r.Page, func(buf []byte) error {
			initHeapDataPage(buf)
			return nil
		}); err == nil {
			err = each(r.Prev, func(buf []byte) error {
				setNextHeapPage(buf, r.Page)
				return nil
			})
		}
		if err == nil {
			err = each(heapMetaPageID, func(buf []byte) error {
				first, _ := readHeapMeta(buf)
				writeHeapMeta(buf, first, r.Page)
				return nil
			})
		}
	case LogHeapInsert, LogHeapOverwrite, LogHeapDelete:
		err = each(r.Page, func(buf []byte) error {
			sp, err := LoadSlottedPage(buf[heapPageHeaderSize:])
			if err != nil {
				return err
			}
			switch r.Kind {
			case LogHeapInsert:
				slot, err := sp.Insert(r.New)
				if err != nil {
					return err
				}
				if slot != r.Slot {
					// Repeating history must reproduce the same slot; a
					// different one means the page diverged from the log.
					return fmt.Errorf("%w: redo of insert on page %d chose slot %d, log says %d", ErrCorruptTableHeap, r.Page, slot, r.Slot)
				}
				return nil
			case LogHeapOverwrite:
				return sp.Overwrite(r.Slot, r.New)
			default:
				return sp.Delete(r.Slot)
			}
		})
	case LogHeapImage:
		return applyImage(dm, r)
	default:
		return fmt.Errorf("storage: cannot redo log record kind %v", r.Kind)
	}
	if err == nil && len(torn) > 0 {
		return &TornPagesError{File: r.File, Pages: torn}
	}
	return err
}

// applyImage writes a full page image if the page on disk is torn or older
// than the image.
func applyImage(dm *DiskManager, r *LogRecord) error {
	if len(r.New) != PageDataSize {
		return fmt.Errorf("storage: page image of %d bytes", len(r.New))
	}
	for PageID(dm.NumPages()) <= r.Page {
		if _, err := dm.AllocatePage(); err != nil {
			return err
		}
	}
	buf := make([]byte, PageDataSize)
	err := dm.ReadPage(r.Page, buf)
	if err != nil && !errors.Is(err, ErrChecksumMismatch) {
		return err
	}
	if err == nil && PageLSN(buf) >= PageLSN(r.New) {
		return nil
	}
	return dm.WritePage(r.Page, r.New)
}

// redoPage reads page id (allocating it if the file is shorter), applies fn
// if the page is older than lsn, stamps lsn and writes it back.
func redoPage(dm *DiskManager, id PageID, lsn LSN, fn func(buf []byte) error) error {
	for PageID(dm.NumPages()) <= id {
		if _, err := dm.AllocatePage(); err != nil {
			return err
		}
	}
	buf := make([]byte, PageDataSize)
	if err := dm.ReadPage(id, buf); err != nil {
		return err
	}
	if PageLSN(buf) >= lsn {
		return nil // the change is already on this page
	}
	if err := fn(buf); err != nil {
		return fmt.Errorf("redo LSN %d on page %d: %w", lsn, id, err)
	}
	setPageLSN(buf, lsn)
	return dm.WritePage(id, buf)
}

// ReadHeapSlot returns the bytes of the tuple at page/slot of dm's heap, for
// recovery's conditional undo. It reads the page from disk directly.
func ReadHeapSlot(dm *DiskManager, page PageID, slot SlotID) ([]byte, error) {
	if PageID(dm.NumPages()) <= page {
		return nil, fmt.Errorf("%w: page %d", ErrSlotNotFound, page)
	}
	buf := make([]byte, PageDataSize)
	if err := dm.ReadPage(page, buf); err != nil {
		return nil, err
	}
	sp, err := LoadSlottedPage(buf[heapPageHeaderSize:])
	if err != nil {
		return nil, err
	}
	return sp.Get(slot)
}
