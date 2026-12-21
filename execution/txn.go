package execution

import (
	"errors"
	"fmt"

	"github.com/MinseongKim-dev/ms_db/execution/sql"
	"github.com/MinseongKim-dev/ms_db/storage"
	"github.com/MinseongKim-dev/ms_db/transaction"
)

// ErrDurability wraps a failure to make a transaction's changes durable
// (the WAL flush before its commit record). It comes from this machine's
// storage, not from the statement.
var ErrDurability = errors.New("execution: could not make changes durable")

// ErrTxnAborted is returned by Exec on a transaction that an earlier error
// already rolled back. Only Rollback is accepted afterwards.
var ErrTxnAborted = errors.New("execution: transaction is aborted; ROLLBACK to continue")

// readCtx is what a scan needs to read: a snapshot and, for a read inside a
// transaction, that transaction (for SSI read tracking).
type readCtx struct {
	m    *transaction.Manager
	snap transaction.Snapshot
	tx   *transaction.Txn // nil for read-only snapshots (AS OF, planner)
}

func (rc *readCtx) visible(xmin, xmax transaction.TxnID) bool {
	return rc.m.Visible(rc.snap, xmin, xmax)
}

func (rc *readCtx) onRead(table string) error {
	if rc.tx == nil {
		return nil
	}
	return rc.m.RecordRead(rc.tx, table)
}

// latestRC reads everything committed so far, outside any transaction.
func (db *DB) latestRC() *readCtx { return &readCtx{m: db.txm, snap: db.txm.Latest()} }

// Tx is a transaction under MVCC with serializable snapshot isolation. It
// reads the snapshot taken at Begin plus its own writes; readers never wait.
// Use it from one goroutine.
//
// Any error from Exec aborts the whole transaction at once (as PostgreSQL
// does). When the error wraps transaction.ErrSerialization, retrying the
// work in a new transaction is safe.
type Tx struct {
	db     *DB
	t      *transaction.Txn
	csn    transaction.CSN // set by a successful Commit
	failed error           // set once an error aborted the transaction
	done   bool            // committed or rolled back by the caller
}

// Begin starts a transaction. If it cannot start (the status log is closed
// or broken), the returned Tx is already failed: Exec and Commit return the
// cause.
func (db *DB) Begin() *Tx {
	t, err := db.txm.Begin()
	if err != nil {
		return &Tx{db: db, failed: err}
	}
	return &Tx{db: db, t: t}
}

func (tx *Tx) rc() *readCtx { return &readCtx{m: tx.db.txm, snap: tx.t.Snapshot(), tx: tx.t} }

// Exec runs one statement inside the transaction. CREATE TABLE takes effect
// immediately and is not undone by Rollback.
func (tx *Tx) Exec(query string) (*Result, error) {
	switch {
	case tx.done:
		return nil, fmt.Errorf("execution: transaction already finished")
	case tx.failed != nil:
		return nil, fmt.Errorf("%w: %w", ErrTxnAborted, tx.failed)
	}
	res, err := tx.exec(query)
	if err != nil {
		tx.failed = err
		// The manager may already have aborted t (SSI); either way it ends
		// aborted. Its versions need no undo: they are invisible.
		tx.db.txm.Abort(tx.t)
		return nil, err
	}
	return res, nil
}

func (tx *Tx) exec(query string) (*Result, error) {
	st, err := sql.Parse(query)
	if err != nil {
		return nil, err
	}
	switch s := st.(type) {
	case *sql.CreateTable:
		return tx.db.createTable(s)
	case *sql.CreateIndex:
		return tx.db.createIndex(s)
	case *sql.Insert:
		return tx.db.insert(tx, s)
	case *sql.Update:
		return tx.db.update(tx, s)
	case *sql.Delete:
		return tx.db.delete(tx, s)
	case *sql.Select:
		if s.AsOf != nil {
			return nil, fmt.Errorf("execution: AS OF is not allowed inside a transaction")
		}
		return tx.db.runSelect(tx.rc(), s)
	case *sql.TxnStmt:
		return nil, fmt.Errorf("execution: use a Session for BEGIN/COMMIT/ROLLBACK")
	}
	return nil, fmt.Errorf("execution: unsupported statement %T", st)
}

func (db *DB) runSelect(rc *readCtx, s *sql.Select) (*Result, error) {
	plan, names, err := db.planSelectRC(rc, s)
	if err != nil {
		return nil, err
	}
	rows, err := Collect(plan)
	if err != nil {
		return nil, err
	}
	return &Result{Columns: names, Rows: rows}, nil
}

// Commit commits the transaction. It fails with an error wrapping
// transaction.ErrSerialization if SSI finds the transaction is a pivot of a
// dangerous structure; the transaction is then aborted. Committing a
// transaction that an error already aborted returns that error.
func (tx *Tx) Commit() error {
	if tx.done {
		return fmt.Errorf("execution: transaction already finished")
	}
	tx.done = true
	if tx.failed != nil {
		return fmt.Errorf("%w: %w", ErrTxnAborted, tx.failed)
	}
	// Write-ahead: every heap change of this transaction must be durable
	// before the commit record (the commit point) is written, or a crash
	// right after commit would lose committed data that redo cannot replay.
	if tx.db.wal != nil {
		if err := tx.db.wal.Flush(); err != nil {
			tx.db.txm.Abort(tx.t)
			return fmt.Errorf("%w: flushing WAL before commit: %w", ErrDurability, err)
		}
	}
	csn, err := tx.db.txm.Commit(tx.t)
	tx.csn = csn
	return err
}

// SetApplyIndex tags the transaction with a replicated-log index, stored
// atomically with its commit (see transaction.Txn.SetApplyIndex).
func (tx *Tx) SetApplyIndex(idx uint64) {
	if tx.t != nil {
		tx.t.SetApplyIndex(idx)
	}
}

// CSN is the commit sequence number of a committed transaction (0 before
// a successful Commit). AS OF CSN reads the database as of this commit.
func (tx *Tx) CSN() transaction.CSN { return tx.csn }

// WaitBeforeRetry blocks, after tx failed with ErrSerialization, until a
// new transaction would see the commit tx conflicted with; retrying sooner
// takes the same snapshot and fails the same way. Safe on a nil tx or one
// that failed for another reason (it returns at once).
func (tx *Tx) WaitBeforeRetry() {
	if tx == nil || tx.t == nil {
		return
	}
	tx.db.txm.WaitRetry(tx.t)
}

// Rollback aborts the transaction. It is a no-op on a transaction an error
// already aborted.
func (tx *Tx) Rollback() error {
	if tx.done {
		return fmt.Errorf("execution: transaction already finished")
	}
	tx.done = true
	if tx.failed != nil {
		return nil
	}
	return tx.db.txm.Abort(tx.t)
}

// insertRow appends a version created by this transaction. The caller has
// recorded the table write for SSI.
func (tx *Tx) insertRow(ti *TableInfo, b []byte) (storage.RID, error) {
	return ti.insertVersion(tx.t.ID(), b)
}

type matchedRow struct {
	rid storage.RID
	row Tuple
}

// matchRows records an SSI read (and, if any row matches, a write) of the
// table, then collects
// every version visible to the transaction that satisfies where, before
// anything is written. Collecting first is what stops an UPDATE from
// meeting the versions it has just inserted again later in the same scan
// (the Halloween problem); the new versions are visible to this
// transaction as its own writes.
func (tx *Tx) matchRows(ti *TableInfo, where sql.Expr) ([]matchedRow, error) {
	var pred Expr
	if where != nil {
		var err error
		if pred, err = bindPredicate(where, scanSchema(ti)); err != nil {
			return nil, err
		}
	}
	rc := tx.rc()
	if err := rc.onRead(ti.Name); err != nil {
		return nil, err
	}
	var out []matchedRow
	it, err := ti.source(rc.visible, ti.Name, where)
	if err != nil {
		return nil, err
	}
	for {
		rid, t, ok, err := it.Next()
		if err != nil {
			return nil, err
		}
		if !ok {
			// A statement that changes nothing writes nothing: recording a
			// write anyway would make every concurrent writer of the table
			// a conflict even when no row is shared. The order of the read
			// and the write record does not matter for SSI: the edge forms
			// whichever comes second.
			if len(out) > 0 {
				if err := tx.db.txm.RecordWrite(tx.t, ti.Name); err != nil {
					return nil, err
				}
			}
			return out, nil
		}
		if pred != nil {
			m, err := matches(pred, t)
			if err != nil {
				return nil, err
			}
			if !m {
				continue
			}
		}
		out = append(out, matchedRow{rid, t})
	}
}

// scanSchema is ti's schema with columns qualified by the table name.
func scanSchema(ti *TableInfo) *Schema {
	return NewSeqScan(ti, ti.Name).Schema()
}

// update supersedes each matching version: xmax is stamped on the old one
// (failing on a write-write conflict) and a new version is appended.
func (db *DB) update(tx *Tx, s *sql.Update) (*Result, error) {
	ti, err := db.cat.Table(s.Table)
	if err != nil {
		return nil, err
	}
	schema := scanSchema(ti)
	type setter struct {
		col  int
		expr Expr
	}
	var sets []setter
	for _, a := range s.Set {
		col, err := schema.Find("", a.Column)
		if err != nil {
			return nil, err
		}
		e, t, err := bindExpr(a.Value, schema)
		if err != nil {
			return nil, err
		}
		if want := schema.Columns[col].Type; t != 0 && t != want {
			return nil, fmt.Errorf("%w: SET %s = %s assigns %s to a %s column", ErrTypeMismatch, a.Column, a.Value, t, want)
		}
		sets = append(sets, setter{col, e})
	}

	rows, err := tx.matchRows(ti, s.Where)
	if err != nil {
		return nil, err
	}
	for _, m := range rows {
		next := append(Tuple(nil), m.row...)
		for _, st := range sets {
			if next[st.col], err = st.expr.Eval(m.row); err != nil {
				return nil, err
			}
		}
		b, err := EncodeTuple(ti.Schema, next)
		if err != nil {
			return nil, err
		}
		if err := ti.stampXmax(db.txm, tx.t, m.rid); err != nil {
			return nil, err
		}
		if _, err := tx.insertRow(ti, b); err != nil {
			return nil, err
		}
	}
	return &Result{RowsAffected: len(rows)}, nil
}

func (db *DB) delete(tx *Tx, s *sql.Delete) (*Result, error) {
	ti, err := db.cat.Table(s.Table)
	if err != nil {
		return nil, err
	}
	rows, err := tx.matchRows(ti, s.Where)
	if err != nil {
		return nil, err
	}
	for _, m := range rows {
		if err := ti.stampXmax(db.txm, tx.t, m.rid); err != nil {
			return nil, err
		}
	}
	return &Result{RowsAffected: len(rows)}, nil
}

// Session runs statements like a client connection: BEGIN opens an explicit
// transaction that lasts until COMMIT or ROLLBACK, and any other statement
// outside one runs in its own transaction. Use it from one goroutine.
type Session struct {
	db *DB
	tx *Tx
}

// Session opens a new session on db.
func (db *DB) Session() *Session { return &Session{db: db} }

// Exec runs one statement, handling BEGIN, COMMIT and ROLLBACK itself.
// InTxn reports whether the session has an open transaction.
func (s *Session) InTxn() bool { return s.tx != nil }

func (s *Session) Exec(query string) (*Result, error) {
	st, err := sql.Parse(query)
	if err != nil {
		if s.tx != nil {
			return s.tx.Exec(query) // records the failure, aborting the transaction
		}
		return nil, err
	}
	tc, ok := st.(*sql.TxnStmt)
	if !ok {
		if s.tx != nil {
			return s.tx.Exec(query)
		}
		return s.db.Exec(query)
	}
	switch tc.Op {
	case sql.TxnBegin:
		if s.tx != nil {
			return nil, fmt.Errorf("execution: already in a transaction")
		}
		s.tx = s.db.Begin()
		return &Result{}, nil
	case sql.TxnCommit, sql.TxnRollback:
		if s.tx == nil {
			return nil, fmt.Errorf("execution: no transaction in progress")
		}
		tx := s.tx
		s.tx = nil
		if tc.Op == sql.TxnCommit {
			err := tx.Commit()
			return &Result{CommitCSN: tx.CSN()}, err
		}
		return &Result{}, tx.Rollback()
	}
	return nil, fmt.Errorf("execution: unknown transaction statement")
}
