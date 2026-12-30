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
	"sync/atomic"
	"syscall"
	"time"

	"github.com/MinseongKim-dev/ms_db/execution"
	"github.com/MinseongKim-dev/ms_db/recovery"
	"github.com/MinseongKim-dev/ms_db/telemetry"
	"github.com/MinseongKim-dev/ms_db/transaction"
	"github.com/MinseongKim-dev/ms_db/vfs"
)

// DB is an execution.DB with write-ahead logging and crash recovery.
type DB struct {
	*execution.DB
	wal  *recovery.WAL
	lock *os.File // flock on dir/LOCK: one process per directory

	tel         atomic.Pointer[telemetry.Bus]
	ckptBytes   atomic.Int64 // checkpoint when the log grows past this (0: never)
	checkpoints atomic.Uint64
	stop, done  chan struct{}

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
	var fs vfs.FS
	if opts != nil {
		fs = opts.FS
	}
	wal, err := recovery.OpenWALFS(fs, filepath.Join(dir, "WAL"))
	if err != nil {
		return fail(err)
	}
	status, err := transaction.OpenFS(fs, filepath.Join(dir, "TXNLOG"))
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
	d := &DB{DB: db, wal: wal, lock: lock, Recovery: rep, stop: make(chan struct{}), done: make(chan struct{})}
	d.ckptBytes.Store(DefaultCheckpointBytes)
	go d.checkpointer()
	return d, nil
}

// DefaultCheckpointBytes is the log size that triggers a runtime
// checkpoint.
const DefaultCheckpointBytes = 8 << 20

// SetCheckpointBytes changes the log size that triggers a runtime
// checkpoint; 0 turns runtime checkpoints off.
func (d *DB) SetCheckpointBytes(n int64) { d.ckptBytes.Store(n) }

// Checkpoint writes every dirty table page to disk and empties the log,
// while transactions keep running (they are paused only for the flush).
// Recovery after it starts from an empty log.
func (d *DB) Checkpoint() error {
	if err := d.DB.Checkpoint(d.wal.Checkpoint); err != nil {
		return err
	}
	d.checkpoints.Add(1)
	d.tel.Load().Emit(telemetry.Checkpoint, 0, int64(d.checkpoints.Load()))
	return nil
}

// SetTelemetry attaches an event bus to transactions, the log and
// checkpoints.
func (d *DB) SetTelemetry(b *telemetry.Bus) {
	d.tel.Store(b)
	d.DB.SetTelemetry(b)
	d.wal.SetTelemetry(b)
}

// WALStats is what observers (Studio) show about the log.
type WALStats struct {
	Bytes       int64  `json:"bytes"`
	NextLSN     uint64 `json:"nextLSN"`
	FlushedLSN  uint64 `json:"flushedLSN"`
	Flushes     uint64 `json:"flushes"`
	Checkpoints uint64 `json:"checkpoints"`
}

// WAL reports the log's current state.
func (d *DB) WAL() WALStats {
	return WALStats{
		Bytes: d.wal.Size(), NextLSN: uint64(d.wal.NextLSN()), FlushedLSN: uint64(d.wal.FlushedLSN()),
		Flushes: d.wal.Syncs(), Checkpoints: d.checkpoints.Load(),
	}
}

// checkpointer runs a checkpoint whenever the log outgrows ckptBytes, so a
// long-running database does not grow its log (and its recovery time)
// without bound.
func (d *DB) checkpointer() {
	defer close(d.done)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-d.stop:
			return
		case <-tick.C:
			if n := d.ckptBytes.Load(); n > 0 && d.wal.Size() > n {
				// A failure stops all commits (the log or a table file
				// is poisoned); retrying next tick fails the same way.
				d.Checkpoint()
			}
		}
	}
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
	close(d.stop)
	<-d.done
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
