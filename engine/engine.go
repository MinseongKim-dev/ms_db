// Package engine assembles a crash-safe MS_DB: it opens the write-ahead
// log, runs ARIES recovery, and only then opens the execution layer with
// the log attached. It sits above recovery in the dependency order
// (storage -> transaction/execution -> recovery -> engine), which is why
// execution itself never imports recovery.
package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"github.com/MinseongKim-dev/ms_db/execution"
	"github.com/MinseongKim-dev/ms_db/recovery"
	"github.com/MinseongKim-dev/ms_db/transaction"
)

// DB is an execution.DB with write-ahead logging and crash recovery.
type DB struct {
	*execution.DB
	wal  *recovery.WAL
	lock *os.File // flock on dir/LOCK: one process per directory

	// Recovery reports what the recovery run at Open did.
	Recovery *recovery.Report
}

// Open opens (or creates) the database in dir, recovering from a crash if
// the previous process did not close it cleanly.
func Open(dir string, opts *execution.Options) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := lockDir(dir)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*DB, error) {
		lock.Close()
		return nil, err
	}
	if err := execution.CheckFormat(dir); err != nil {
		return fail(err)
	}
	wal, err := recovery.OpenWAL(filepath.Join(dir, "WAL"))
	if err != nil {
		return fail(err)
	}
	status, err := transaction.Open(filepath.Join(dir, "TXNLOG"))
	if err != nil {
		wal.Close()
		return fail(err)
	}
	rep, err := recovery.Recover(dir, wal, func(txn uint64) bool {
		return status.Committed(transaction.TxnID(txn))
	})
	status.Close()
	if err != nil {
		wal.Close()
		return fail(fmt.Errorf("engine: recovery failed: %w", err))
	}

	o := execution.Options{}
	if opts != nil {
		o = *opts
	}
	o.WAL = wal
	db, err := execution.Open(dir, &o)
	if err != nil {
		wal.Close()
		return fail(err)
	}
	return &DB{DB: db, wal: wal, lock: lock, Recovery: rep}, nil
}

// lockDir takes an exclusive, non-blocking flock on dir/LOCK. Two
// processes recovering and appending to one log would corrupt it.
func lockDir(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("engine: %s is in use by another process: %w", dir, err)
	}
	return f, nil
}

// Close flushes every table and, if no transaction is still open, empties
// the log (every change it holds is now in the data files). Transactions
// still open are lost as in a crash; their records stay in the log so the
// next Open undoes them.
func (d *DB) Close() error {
	active := d.ActiveTxns()
	err := d.DB.Close()
	if err == nil && active == 0 {
		err = d.wal.Checkpoint()
	}
	if cerr := d.wal.Close(); err == nil {
		err = cerr
	}
	if d.lock != nil {
		d.lock.Close() // releases the flock
	}
	return err
}
