package execution

import (
	"errors"
	"fmt"

	"github.com/MinseongKim-dev/ms_db/execution/sql"
	"github.com/MinseongKim-dev/ms_db/storage"
	"github.com/MinseongKim-dev/ms_db/transaction"
)

// ErrTxnAborted is returned by Exec on a transaction that an earlier error
// already rolled back. Only Rollback is accepted afterwards.
var ErrTxnAborted = errors.New("execution: transaction is aborted; ROLLBACK to continue")

// Tx is an explicit transaction under strict 2PL. Use it from one goroutine.
//
// Any error from Exec rolls the whole transaction back at once (as
// PostgreSQL does), so a statement that failed halfway never leaves partial
// writes behind. When the error wraps transaction.ErrDeadlock, retrying the
// work in a new transaction is safe.
type Tx struct {
	db     *DB
	t      *transaction.Txn
	failed error // set once an error rolled the transaction back
	done   bool  // committed or rolled back by the caller
}

// Begin starts a transaction.
func (db *DB) Begin() *Tx { return &Tx{db: db, t: db.txm.Begin()} }

func (tx *Tx) lock(r transaction.Resource, m transaction.Mode) error {
	return tx.db.txm.Lock(tx.t, r, m)
}

// Exec runs one statement inside the transaction. CREATE TABLE takes effect
// immediately and is not undone by Rollback.
func (tx *Tx) Exec(query string) (*Result, error) {
	switch {
	case tx.done:
		return nil, fmt.Errorf("execution: transaction already finished")
	case tx.failed != nil:
		return nil, ErrTxnAborted
	}
	res, err := tx.exec(query)
	if err != nil {
		tx.failed = err
		if aerr := tx.db.txm.Abort(tx.t); aerr != nil {
			err = fmt.Errorf("%w (rollback also failed: %v)", err, aerr)
		}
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
	case *sql.Insert:
		return tx.db.insert(tx, s)
	case *sql.Update:
		return tx.db.update(tx, s)
	case *sql.Delete:
		return tx.db.delete(tx, s)
	case *sql.Select:
		plan, names, err := tx.db.planSelectTx(tx, s)
		if err != nil {
			return nil, err
		}
		rows, err := Collect(plan)
		if err != nil {
			return nil, err
		}
		return &Result{Columns: names, Rows: rows}, nil
	case *sql.TxnStmt:
		return nil, fmt.Errorf("execution: use a Session for BEGIN/COMMIT/ROLLBACK")
	}
	return nil, fmt.Errorf("execution: unsupported statement %T", st)
}

// Commit applies pending deletes and releases every lock. Committing a
// transaction that an error already rolled back returns that error.
func (tx *Tx) Commit() error {
	if tx.done {
		return fmt.Errorf("execution: transaction already finished")
	}
	tx.done = true
	if tx.failed != nil {
		return fmt.Errorf("%w: %v", ErrTxnAborted, tx.failed)
	}
	return tx.db.txm.Commit(tx.t)
}

// Rollback undoes every write and releases every lock. It is a no-op on a
// transaction an error already rolled back.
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

// insertRow appends an encoded tuple, X-locks the new row and registers an
// undo that removes it. The caller holds IX (or stronger) on the table.
func (tx *Tx) insertRow(ti *TableInfo, b []byte) (storage.RID, error) {
	rid, err := ti.insertEncoded(b)
	if err != nil {
		return rid, err
	}
	// Register the undo before locking: if the lock call failed, the row
	// would otherwise survive the rollback.
	tx.t.OnAbort(func() error { return ti.remove(rid) })
	return rid, tx.lock(transaction.RowResource(ti.Name, rid), transaction.X)
}

// deleteRow X-locks the row and flags it deleted. The flag is cleared again
// on abort; on commit the row is removed physically.
func (tx *Tx) deleteRow(ti *TableInfo, rid storage.RID) error {
	if err := tx.lock(transaction.RowResource(ti.Name, rid), transaction.X); err != nil {
		return err
	}
	if err := ti.setDeleted(rid, true); err != nil {
		return err
	}
	tx.t.OnAbort(func() error { return ti.setDeleted(rid, false) })
	tx.t.OnCommit(func() error { return ti.remove(rid) })
	return nil
}

type matchedRow struct {
	rid storage.RID
	row Tuple
}

// matchRows takes SIX on the table (read every row, X-lock those changed)
// and collects every live row satisfying where, before anything is written.
// Collecting first is what stops an UPDATE from meeting the rows it has
// just inserted again later in the same scan (the Halloween problem).
func (tx *Tx) matchRows(ti *TableInfo, where sql.Expr) ([]matchedRow, error) {
	var pred Expr
	if where != nil {
		var err error
		if pred, err = bindPredicate(where, scanSchema(ti)); err != nil {
			return nil, err
		}
	}
	if err := tx.lock(transaction.TableResource(ti.Name), transaction.SIX); err != nil {
		return nil, err
	}
	var out []matchedRow
	it := ti.rows()
	for {
		rid, t, ok, err := it.Next()
		if err != nil {
			return nil, err
		}
		if !ok {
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

// update replaces each matching row with a new version: the old row is
// flagged deleted and the new one inserted, so both changes can be undone
// independently of where the new version lands.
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
		if err := tx.deleteRow(ti, m.rid); err != nil {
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
		if err := tx.deleteRow(ti, m.rid); err != nil {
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
			return &Result{}, tx.Commit()
		}
		return &Result{}, tx.Rollback()
	}
	return nil, fmt.Errorf("execution: unknown transaction statement")
}
