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

	"github.com/MinseongKim-dev/ms_db/execution"
	"github.com/MinseongKim-dev/ms_db/recovery"
	"github.com/MinseongKim-dev/ms_db/transaction"
)

// DB is an execution.DB with write-ahead logging and crash recovery.
type DB struct {
	*execution.DB
	wal *recovery.WAL

	// Recovery reports what the recovery run at Open did.
	Recovery *recovery.Report
}

// Open opens (or creates) the database in dir, recovering from a crash if
// the previous process did not close it cleanly.
func Open(dir string, opts *execution.Options) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if err := execution.CheckFormat(dir); err != nil {
		return nil, err
	}
	wal, err := recovery.OpenWAL(filepath.Join(dir, "WAL"))
	if err != nil {
		return nil, err
	}
	status, err := transaction.Open(filepath.Join(dir, "TXNLOG"))
	if err != nil {
		wal.Close()
		return nil, err
	}
	rep, err := recovery.Recover(dir, wal, func(txn uint64) bool {
		return status.Committed(transaction.TxnID(txn))
	})
	status.Close()
	if err != nil {
		wal.Close()
		return nil, fmt.Errorf("engine: recovery failed: %w", err)
	}

	o := execution.Options{}
	if opts != nil {
		o = *opts
	}
	o.WAL = wal
	db, err := execution.Open(dir, &o)
	if err != nil {
		wal.Close()
		return nil, err
	}
	return &DB{DB: db, wal: wal, Recovery: rep}, nil
}

// Close flushes every table and empties the log (every change it holds is
// now in the data files). Transactions still open are lost, as in a crash.
func (d *DB) Close() error {
	err := d.DB.Close()
	if err == nil {
		err = d.wal.Checkpoint()
	}
	if cerr := d.wal.Close(); err == nil {
		err = cerr
	}
	return err
}
