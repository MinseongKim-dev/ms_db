package execution

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"time"

	"github.com/MinseongKim-dev/ms_db/execution/sql"
	"github.com/MinseongKim-dev/ms_db/storage"
	"github.com/MinseongKim-dev/ms_db/telemetry"
	"github.com/MinseongKim-dev/ms_db/transaction"
	"github.com/MinseongKim-dev/ms_db/vfs"
)

// JoinAlgorithm selects how the planner executes an equi-join.
type JoinAlgorithm uint8

const (
	// JoinAuto uses a hash join for a single equality between one column of
	// each table, building on the smaller table, and a block nested loop
	// join for any other ON condition.
	JoinAuto JoinAlgorithm = iota
	JoinNestedLoop
	JoinHash // like JoinAuto; falls back to nested loop for non-equi ON
)

// Options configures a DB. Zero values pick defaults.
type Options struct {
	PoolSize  int           // frames per table file (default 64)
	Join      JoinAlgorithm // default JoinAuto
	BlockSize int           // left rows per nested-loop block (default 128)
	// IndexFanout caps keys per index B+Tree node (0: page-sized nodes).
	// Small values make index trees tall enough to watch in Studio.
	IndexFanout int

	// WAL, if set, receives every heap change; commits flush it before the
	// commit record is written. The engine package supplies it after
	// running crash recovery. nil: no write-ahead logging.
	WAL WAL

	// FS holds the table files and the transaction status log; nil is the
	// real file system. Tests pass a vfs.FaultFS to inject I/O failures
	// (engine.Open also puts the write-ahead log on it).
	FS vfs.FS
}

// WAL is the write-ahead log as execution needs it.
type WAL interface {
	storage.Logger
	// Flush makes every appended record durable.
	Flush() error
}

// Result is the outcome of one statement.
type Result struct {
	Columns      []string // SELECT only
	Rows         []Tuple  // SELECT only
	RowsAffected int      // INSERT, UPDATE, DELETE

	// CommitCSN is set when the statement committed a transaction (DB.Exec,
	// or COMMIT in a Session): SELECT ... AS OF CommitCSN sees its effects.
	CommitCSN transaction.CSN
}

// DB runs SQL statements against a catalog in a directory. It is safe for
// concurrent use: each statement runs in a transaction (its own, for Exec)
// under MVCC with serializable snapshot isolation.
type DB struct {
	cat  *Catalog
	txm  *transaction.Manager
	wal  WAL // nil: no write-ahead logging
	opts Options
}

// Open opens or creates the database in dir.
func Open(dir string, opts *Options) (*DB, error) {
	o := Options{PoolSize: 64, BlockSize: 128}
	if opts != nil {
		o.Join, o.WAL, o.IndexFanout, o.FS = opts.Join, opts.WAL, opts.IndexFanout, opts.FS
		if opts.PoolSize > 0 {
			o.PoolSize = opts.PoolSize
		}
		if opts.BlockSize > 0 {
			o.BlockSize = opts.BlockSize
		}
	}
	var logger storage.Logger
	if o.WAL != nil {
		logger = o.WAL
	} else if fi, err := os.Stat(filepath.Join(dir, "WAL")); err == nil && fi.Size() > walHeaderSize {
		// Opening without the log would write pages the log does not
		// know about, so a later recovery would replay it over diverged
		// pages. Only engine.Open (which recovers first) may open this.
		return nil, fmt.Errorf("execution: %s has a write-ahead log to recover; open it with engine.Open", dir)
	}
	cat, err := openCatalog(dir, o.PoolSize, logger, o.IndexFanout, o.FS)
	if err != nil {
		return nil, err
	}
	txm, err := transaction.OpenFS(o.FS, filepath.Join(dir, "TXNLOG"))
	if err != nil {
		cat.Close()
		return nil, err
	}
	// A failed write or fsync of a table file stops every later commit:
	// the page may or may not be on disk now, and only recovery after a
	// restart knows.
	cat.SetOnIOFail(txm.Stop)
	return &DB{cat: cat, txm: txm, wal: o.WAL, opts: o}, nil
}

// Close flushes and closes every table and the transaction status log.
// Transactions still open are aborted by the next Open.
func (db *DB) Close() error {
	err := db.cat.Close()
	if lerr := db.txm.Close(); err == nil {
		err = lerr
	}
	return err
}

// SetTelemetry attaches an event bus to the transaction manager.
func (db *DB) SetTelemetry(b *telemetry.Bus) { db.txm.SetTelemetry(b) }

// TxnStats reports the transaction manager's counters.
func (db *DB) TxnStats() transaction.Stats { return db.txm.Stats() }

// AccessPath reports how a single-table SELECT would read its table:
// "seq" or "index <name> [lo, hi]"; "" for anything else.
func (db *DB) AccessPath(query string) (string, error) {
	st, err := sql.Parse(query)
	if err != nil {
		return "", err
	}
	s, ok := st.(*sql.Select)
	if !ok || s.Join != nil {
		return "", nil
	}
	ti, err := db.cat.Table(s.From.Name)
	if err != nil {
		return "", err
	}
	return newTxnScan(nil, ti, s.From.Alias, s.Where).(*seqScan).AccessPath(), nil
}

// Checkpoint flushes every table and then calls truncate with all table
// changes blocked; see Catalog.Checkpoint.
func (db *DB) Checkpoint(truncate func() error) error { return db.cat.Checkpoint(truncate) }

// Query runs a SELECT on the latest committed snapshot without starting a
// transaction: it commits nothing and allocates no CSN, so it leaves no
// trace in the database. (A replica answering local reads with Exec would
// advance its own CSN counter and drift from the others.)
func (db *DB) Query(query string) (*Result, error) {
	st, err := sql.Parse(query)
	if err != nil {
		return nil, err
	}
	sel, ok := st.(*sql.Select)
	if !ok {
		return nil, fmt.Errorf("execution: Query accepts only SELECT")
	}
	rc := db.latestRC()
	if sel.AsOf != nil {
		snap, err := db.txm.SnapshotAt(transaction.CSN(*sel.AsOf))
		if err != nil {
			return nil, err
		}
		rc.snap = snap
	}
	return db.runSelect(rc, sel)
}

// walHeaderSize is the size of an empty write-ahead log (recovery's header).
const walHeaderSize = 16

// AppliedIndex is the highest replicated-log index recorded by a commit.
func (db *DB) AppliedIndex() uint64 { return db.txm.AppliedIndex() }

// ActiveTxns counts transactions that have neither committed nor aborted.
func (db *DB) ActiveTxns() int { return db.txm.NumActive() }

// LastCSN is the commit sequence number of the latest commit.
func (db *DB) LastCSN() transaction.CSN { return db.txm.LastCSN() }

// PinnedPages reports pinned pages across all tables; zero between queries.
func (db *DB) PinnedPages() int { return db.cat.PinnedPages() }

// Catalog exposes the catalog for tools such as the Studio.
func (db *DB) Catalog() *Catalog { return db.cat }

// Exec runs one statement in its own transaction, committing on success and
// rolling back on any error. A SELECT ... AS OF runs on that past snapshot
// without a transaction. Transaction control statements need a Session.
func (db *DB) Exec(query string) (*Result, error) {
	// An autocommit statement that fails on a serialization conflict was
	// rolled back entirely, so running it again is safe: retry a few times
	// before reporting the conflict.
	var res *Result
	var err error
	for attempt := 0; attempt < RetryAttempts; attempt++ {
		var tx *Tx
		res, tx, err = db.execOnce(query)
		if !errors.Is(err, transaction.ErrSerialization) {
			return res, err
		}
		tx.WaitBeforeRetry()
		RetryBackoff(attempt)
	}
	return res, err
}

// RetryAttempts is how many times an autocommit statement runs before its
// serialization failure is reported.
const RetryAttempts = 10

// RetryBackoff sleeps before retry number attempt+1: exponential with full
// jitter (a random time up to 0.5ms * 2^attempt, capped at 50ms). Waiting
// for the conflicting transaction (WaitBeforeRetry) makes a retry see its
// outcome; the jitter then spreads competing retries apart, since with
// table-level SSI reads any two concurrent writers of a table conflict and
// retries that restart in lockstep collide again.
func RetryBackoff(attempt int) {
	d := 500 * time.Microsecond << min(attempt, 7)
	if d > 50*time.Millisecond {
		d = 50 * time.Millisecond
	}
	time.Sleep(time.Duration(rand.Int63n(int64(d)) + 1))
}

// execOnce runs query once; tx is the transaction it used (nil for AS OF).
func (db *DB) execOnce(query string) (*Result, *Tx, error) {
	if st, err := sql.Parse(query); err == nil {
		if sel, ok := st.(*sql.Select); ok && sel.AsOf != nil {
			snap, err := db.txm.SnapshotAt(transaction.CSN(*sel.AsOf))
			if err != nil {
				return nil, nil, err
			}
			res, err := db.runSelect(&readCtx{m: db.txm, snap: snap}, sel)
			return res, nil, err
		}
	}
	tx := db.Begin()
	res, err := tx.Exec(query)
	if err != nil {
		tx.Rollback()
		return nil, tx, err
	}
	if err := tx.Commit(); err != nil {
		return nil, tx, err
	}
	res.CommitCSN = tx.CSN()
	return res, tx, nil
}

func (db *DB) createTable(s *sql.CreateTable) (*Result, error) {
	cols := make([]Column, len(s.Columns))
	for i, c := range s.Columns {
		cols[i] = Column{Name: c.Name, Type: TypeInt}
		if c.Type == "VARCHAR" {
			cols[i].Type = TypeVarchar
		}
	}
	if _, err := db.cat.CreateTable(s.Name, cols); err != nil {
		return nil, err
	}
	// DDL is not transactional: make the catalog entry durable at once, or
	// a crash could forget a table whose file and rows survive.
	if db.wal != nil {
		if err := db.wal.Flush(); err != nil {
			return nil, err
		}
	}
	return &Result{}, nil
}

// EnsureTable runs a CREATE TABLE statement unless that table exists. It
// runs outside any transaction and allocates no CSN, so replicas that each
// run it once at startup stay aligned.
func (db *DB) EnsureTable(createStmt string) error {
	st, err := sql.Parse(createStmt)
	if err != nil {
		return err
	}
	ct, ok := st.(*sql.CreateTable)
	if !ok {
		return fmt.Errorf("execution: EnsureTable needs CREATE TABLE, got %T", st)
	}
	if _, err := db.cat.Table(ct.Name); err == nil {
		return nil
	}
	_, err = db.createTable(ct)
	return err
}

func (db *DB) createIndex(s *sql.CreateIndex) (*Result, error) {
	if _, err := db.cat.CreateIndex(s.Name, s.Table, s.Column); err != nil {
		return nil, err
	}
	// The definition row must be durable like CREATE TABLE's; the index
	// contents are rebuilt from the heap at every open.
	if db.wal != nil {
		if err := db.wal.Flush(); err != nil {
			return nil, err
		}
	}
	return &Result{}, nil
}

// insert validates and encodes every row before writing any, so a bad row
// writes nothing, then appends one version per row created by tx. The table
// write is recorded for SSI, so a concurrent reader of the table (which
// cannot see these rows) gets a rw-dependency on tx: this is how phantoms
// are caught.
func (db *DB) insert(tx *Tx, s *sql.Insert) (*Result, error) {
	ti, err := db.cat.Table(s.Table)
	if err != nil {
		return nil, err
	}
	// pos[i] is the table column that the i-th listed value goes to.
	pos := make([]int, 0, ti.Schema.Len())
	if s.Columns == nil {
		for i := range ti.Schema.Columns {
			pos = append(pos, i)
		}
	} else {
		seen := map[int]bool{}
		for _, name := range s.Columns {
			i, err := ti.Schema.Find("", name)
			if err != nil {
				return nil, err
			}
			if seen[i] {
				return nil, fmt.Errorf("execution: column %q listed twice", name)
			}
			seen[i] = true
			pos = append(pos, i)
		}
	}

	encoded := make([][]byte, 0, len(s.Rows))
	for n, row := range s.Rows {
		if len(row) != len(pos) {
			return nil, fmt.Errorf("execution: row %d has %d values, want %d", n+1, len(row), len(pos))
		}
		t := make(Tuple, ti.Schema.Len()) // unlisted columns stay NULL
		for i, e := range row {
			switch lit := e.(type) {
			case *sql.IntLit:
				t[pos[i]] = IntValue(lit.V)
			case *sql.StrLit:
				t[pos[i]] = StrValue(lit.V)
			default:
				return nil, fmt.Errorf("execution: VALUES accepts only literals, got %s", e)
			}
		}
		b, err := EncodeTuple(ti.Schema, t)
		if err != nil {
			return nil, fmt.Errorf("execution: row %d: %w", n+1, err)
		}
		encoded = append(encoded, b)
	}

	if err := db.txm.RecordWrite(tx.t, ti.Name); err != nil {
		return nil, err
	}
	for _, b := range encoded {
		if _, err := tx.insertRow(ti, b); err != nil {
			return nil, err
		}
	}
	return &Result{RowsAffected: len(encoded)}, nil
}
