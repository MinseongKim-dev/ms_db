package recovery

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"sort"

	"github.com/MinseongKim-dev/ms_db/storage"
)

// Report summarizes one recovery run.
type Report struct {
	Records int      // log records read
	Redone  int      // heap/CLR actions replayed (each idempotent)
	Losers  []uint64 // transactions rolled back by Undo
	CLRs    int      // compensation records written
	Images  int      // full page images replayed
}

// Recover brings the heap files in dir up to date with the log and rolls
// back every transaction that did not commit:
//
//  1. Analysis scans the log and builds the active transaction table: each
//     transaction with records and no END, with its last LSN. Committed
//     ones (per committed, i.e. the TXNLOG) are winners; the rest losers.
//  2. Redo repeats history: every heap record and every CLR action, in LSN
//     order, applied to its page only if the page's LSN is older. This
//     includes losers' changes, so Undo starts from the exact state of the
//     crash.
//  3. Undo walks the losers backward, always taking the largest pending
//     LSN. Each undoable record gets a CLR (logged and flushed before the
//     page is touched) whose UndoNext skips past it, so a crash during
//     recovery never undoes anything twice. A loser fully undone gets END.
//
// Undo is logical and conditional: an insert is undone by deleting its slot
// and an overwrite by restoring the old bytes, but only if the slot still
// holds exactly what the loser wrote. Under MVCC a transaction aborted at
// runtime leaves its versions in place (they are invisible), and a later
// winner may legitimately have changed the same slot since; blindly
// restoring would destroy the winner's change. Skipped undos still get a
// CLR, with no action.
//
// Recover must run before any buffer pool is open on the files.
func Recover(dir string, w *WAL, committed func(txn uint64) bool) (*Report, error) {
	entries, err := w.Entries()
	if err != nil {
		return nil, err
	}
	rep := &Report{Records: len(entries)}
	files := map[string]*storage.DiskManager{}
	defer func() {
		for _, dm := range files {
			dm.Close()
		}
	}()
	open := func(name string) (*storage.DiskManager, error) {
		if dm := files[name]; dm != nil {
			return dm, nil
		}
		if name == "" || filepath.Base(name) != name {
			return nil, fmt.Errorf("recovery: bad file name %q in log", name)
		}
		dm, err := storage.OpenDiskManagerFS(w.fs, filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		files[name] = dm
		return dm, nil
	}

	// 1. Analysis.
	byLSN := make(map[storage.LSN]Entry, len(entries))
	att := map[uint64]storage.LSN{}
	for _, e := range entries {
		byLSN[e.LSN] = e
		if e.Txn == 0 {
			continue
		}
		if e.Type == recEnd {
			delete(att, e.Txn)
		} else {
			att[e.Txn] = e.LSN
		}
	}

	// 2. Redo. A page torn by the crash fails its checksum: it is skipped
	// until its full image (logged on its first change since the last
	// checkpoint, so always ahead of any record that needs the page)
	// rebuilds it. A page still torn when redo ends had no image: give up
	// rather than guess.
	torn := map[string]bool{}
	for _, e := range entries {
		if e.Rec == nil {
			continue
		}
		dm, err := open(e.Rec.File)
		if err != nil {
			return nil, err
		}
		err = storage.ApplyLogRecord(dm, e.Rec, e.LSN)
		var tp *storage.TornPagesError
		switch {
		case errors.As(err, &tp):
			for _, p := range tp.Pages {
				torn[imageKey(tp.File, p)] = true
			}
		case err != nil:
			return nil, fmt.Errorf("recovery: redo LSN %d: %w", e.LSN, err)
		}
		if e.Rec.Kind == storage.LogHeapImage {
			delete(torn, imageKey(e.Rec.File, e.Rec.Page))
			rep.Images++
		}
		rep.Redone++
	}
	if len(torn) > 0 {
		keys := make([]string, 0, len(torn))
		for k := range torn {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		return nil, fmt.Errorf("recovery: pages %v are torn and the log holds no image to rebuild them", keys)
	}

	// 3. Undo.
	next := map[uint64]storage.LSN{}
	for txn, last := range att {
		if !committed(txn) {
			next[txn] = last
			rep.Losers = append(rep.Losers, txn)
		}
	}
	sort.Slice(rep.Losers, func(i, j int) bool { return rep.Losers[i] < rep.Losers[j] })
	for len(next) > 0 {
		txn, lsn := uint64(0), storage.LSN(0)
		for t, l := range next {
			if l > lsn {
				txn, lsn = t, l
			}
		}
		e, ok := byLSN[lsn]
		if !ok {
			return nil, fmt.Errorf("recovery: txn %d chain points to missing LSN %d", txn, lsn)
		}
		after := e.Prev
		switch e.Type {
		case recCLR:
			after = e.UndoNext // already compensated up to here
		case recHeap:
			action, err := compensate(open, e.Rec)
			if err != nil {
				return nil, err
			}
			clr, err := w.appendCLR(txn, e.Prev, action)
			if err != nil {
				return nil, err
			}
			if err := w.FlushUpTo(clr); err != nil { // WAL rule for the page write below
				return nil, err
			}
			rep.CLRs++
			if action != nil {
				dm, err := open(action.File)
				if err != nil {
					return nil, err
				}
				if err := storage.ApplyLogRecord(dm, action, clr); err != nil {
					return nil, fmt.Errorf("recovery: undo LSN %d: %w", lsn, err)
				}
			}
		}
		if after == 0 {
			if _, err := w.appendEnd(txn); err != nil {
				return nil, err
			}
			delete(next, txn)
		} else {
			next[txn] = after
		}
	}
	if err := w.Flush(); err != nil {
		return nil, err
	}
	for _, dm := range files {
		if err := dm.Sync(); err != nil {
			return nil, err
		}
	}
	return rep, nil
}

// compensate returns the action that undoes r, or nil when there is nothing
// to undo: structural records (new pages stay), physical deletes (only
// recovery itself issues those), and slots no longer holding r's bytes.
func compensate(open func(string) (*storage.DiskManager, error), r *storage.LogRecord) (*storage.LogRecord, error) {
	if r.Kind != storage.LogHeapInsert && r.Kind != storage.LogHeapOverwrite {
		return nil, nil
	}
	dm, err := open(r.File)
	if err != nil {
		return nil, err
	}
	cur, err := storage.ReadHeapSlot(dm, r.Page, r.Slot)
	if err != nil || !bytes.Equal(cur, r.New) {
		return nil, nil // gone or changed by a later winner: leave it
	}
	if r.Kind == storage.LogHeapInsert {
		return &storage.LogRecord{Kind: storage.LogHeapDelete, Txn: r.Txn, File: r.File, Page: r.Page, Slot: r.Slot, Old: cur}, nil
	}
	return &storage.LogRecord{Kind: storage.LogHeapOverwrite, Txn: r.Txn, File: r.File, Page: r.Page, Slot: r.Slot, Old: cur, New: r.Old}, nil
}
