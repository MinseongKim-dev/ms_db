// Package studio serves the Glass-Box Studio: a browser view of a real,
// crash-safe MS_DB (engine.Open: WAL, ARIES, MVCC/SSI, indexes) and,
// optionally, of a Raft cluster's nodes. It sits at the top of the
// dependency graph and only observes the engine through telemetry and
// read-only snapshots, plus the SQL the user types.
//
// The B+Tree view shows the secondary index demo_k on the table demo(k, v).
// Workload commands are SQL against that table. Because the index holds an
// entry for every row version (MVCC), a DELETE or UPDATE adds or keeps
// entries rather than removing them: the tree shows what the engine really
// stores.
package studio

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/MinseongKim-dev/ms_db/engine"
	"github.com/MinseongKim-dev/ms_db/execution"
	"github.com/MinseongKim-dev/ms_db/recovery"
	"github.com/MinseongKim-dev/ms_db/storage"
	"github.com/MinseongKim-dev/ms_db/telemetry"
	"github.com/MinseongKim-dev/ms_db/transaction"
	"github.com/MinseongKim-dev/ms_db/vfs"
)

// Config sizes the Studio's database. Small pools and fanouts make eviction
// and splits frequent enough to watch.
type Config struct {
	Dir         string // database directory
	Scratch     bool   // Dir is Studio's own: reset may wipe it
	PoolSize    int
	LeafMax     int // index B+Tree keys per node
	InternalMax int // kept for compatibility; the index uses LeafMax
	BusBuffer   int
	MaxNodes    int      // cap on nodes per tree snapshot (0 = 512)
	Watch       []string // base URLs of cluster nodes to poll (/status)
	FS          vfs.FS   // table files and logs; nil is the real file system (tests inject faults)
}

// Command is one workload request from the UI.
type Command struct {
	Op    string `json:"op"` // insert_range | insert_random | delete_random | reset | reopen
	From  int64  `json:"from,omitempty"`
	To    int64  `json:"to,omitempty"`
	Count int    `json:"count,omitempty"`
}

// Result reports how many rows a command actually changed, and for reopen
// what recovery did.
type Result struct {
	Applied  int              `json:"applied"`
	Recovery *recovery.Report `json:"recovery,omitempty"`
	// CloseError is what Close reported before a reopen. Expected on a
	// stopped engine (it cannot flush through the failed file); on a
	// running one it means the clean close failed and recovery did the rest.
	CloseError string `json:"closeError,omitempty"`
}

// Stats are counters the UI shows in its ribbon.
type Stats struct {
	Keys     int    `json:"keys"` // visible rows in demo
	Ops      uint64 `json:"ops"`
	PoolSize int    `json:"poolSize"`
	Dropped  uint64 `json:"dropped"` // events the bus could not deliver
}

// TableInfo lists one table for the object rail.
type TableInfo struct {
	Name    string   `json:"name"`
	Indexes []string `json:"indexes"`
}

// Status says whether the Studio's database can take work.
//   - running: it can.
//   - stopped: a write or fsync of a durable file failed, so the engine
//     refuses every commit until it is reopened (reopen runs recovery from
//     what really reached the disk). Error says which write failed.
//   - closed: there is no open database (a reopen failed, or the Studio is
//     shutting down). Error says why.
type Status struct {
	State string `json:"state"`
	Error string `json:"error,omitempty"`
}

// State is everything a client needs to draw the Studio from scratch.
type State struct {
	Engine  Status               `json:"engine"`
	Pool    []storage.FrameInfo  `json:"pool"` // the demo_k index's buffer pool
	Heap    []storage.FrameInfo  `json:"heap"` // the demo table's buffer pool
	Tree    storage.TreeSnapshot `json:"tree"`
	Stats   Stats                `json:"stats"`
	Txn     transaction.Stats    `json:"txn"`
	WAL     engine.WALStats      `json:"wal"`
	Tables  []TableInfo          `json:"tables"`
	Cluster []NodeStatus         `json:"cluster"`
	InTxn   bool                 `json:"inTxn"` // the console session has an open transaction
}

const (
	demoTable = "demo"
	demoIndex = "demo_k"
	chunk     = 50 // rows per INSERT statement (one transaction each)
)

// Engine owns the Studio's database. mu serializes workload steps, the
// console session and reset; each step is one short transaction, so the
// hub can snapshot between them.
type Engine struct {
	cfg   Config
	bus   *telemetry.Bus
	watch *watcher

	mu   sync.Mutex
	db   *engine.DB // nil while closed; never holds a closed DB
	sess *execution.Session
	// openErr is why db is nil: the last reopen or reset could not open the
	// database again.
	openErr error
	rng     *rand.Rand
	keys    []int64       // visible keys of demo, for random deletes
	pos     map[int64]int // key -> index in keys
	ops     uint64
}

// NewEngine opens (or creates) the database in cfg.Dir with telemetry on.
func NewEngine(cfg Config) (*Engine, error) {
	if cfg.PoolSize <= 0 {
		cfg.PoolSize = 16
	}
	if cfg.LeafMax <= 0 {
		cfg.LeafMax = 4
	}
	if cfg.BusBuffer <= 0 {
		cfg.BusBuffer = 4096
	}
	if cfg.MaxNodes <= 0 {
		cfg.MaxNodes = 512
	}
	e := &Engine{cfg: cfg, bus: telemetry.New(cfg.BusBuffer), rng: rand.New(rand.NewSource(1))}
	e.bus.Enable()
	if err := e.open(); err != nil {
		return nil, err
	}
	e.watch = newWatcher(cfg.Watch)
	return e, nil
}

// open opens the database and makes sure the demo table and index exist.
// Callers hold mu (or own e exclusively).
func (e *Engine) open() error {
	db, err := engine.Open(e.cfg.Dir, &execution.Options{PoolSize: e.cfg.PoolSize, IndexFanout: e.cfg.LeafMax, FS: e.cfg.FS})
	if err != nil {
		return err
	}
	fail := func(err error) error { db.Close(); return err }
	if err := db.EnsureTable("CREATE TABLE " + demoTable + " (k INT, v INT)"); err != nil {
		return fail(err)
	}
	if _, ok := db.Catalog().Index(demoIndex); !ok {
		if _, err := db.Exec("CREATE INDEX " + demoIndex + " ON " + demoTable + " (k)"); err != nil {
			return fail(err)
		}
	}
	ix, _ := db.Catalog().Index(demoIndex)
	// Attached before any concurrent use; buffer events then refer to the
	// index's pages, which are the pages the tree view draws.
	ix.Pool().SetTelemetry(e.bus)
	ix.Tree().SetTelemetry(e.bus)
	db.SetTelemetry(e.bus)
	e.db, e.sess = db, db.Session()
	return e.reloadKeys()
}

// reloadKeys reads demo's visible keys. Callers hold mu.
func (e *Engine) reloadKeys() error {
	res, err := e.db.Query("SELECT k FROM " + demoTable)
	if err != nil {
		return err
	}
	e.keys, e.pos = e.keys[:0], map[int64]int{}
	for _, r := range res.Rows {
		if k := r[0]; !k.IsNull() {
			if _, dup := e.pos[k.Int()]; !dup {
				e.pos[k.Int()] = len(e.keys)
				e.keys = append(e.keys, k.Int())
			}
		}
	}
	return nil
}

// Bus returns the engine's telemetry bus.
func (e *Engine) Bus() *telemetry.Bus { return e.bus }

// DB exposes the database (tests).
func (e *Engine) DB() *engine.DB { return e.db }

// Close closes the database and stops polling the cluster.
func (e *Engine) Close() {
	e.watch.stop()
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.db != nil {
		e.closeDB()
	}
	e.openErr = errors.New("studio: closed")
}

// closeDB closes the database and forgets it first, so that a failed Close
// (expected once the engine has stopped on a failed write) never leaves a
// closed DB behind to be used or closed again. Callers hold mu and know
// e.db != nil.
func (e *Engine) closeDB() error {
	db := e.db
	e.db, e.sess = nil, nil
	return db.Close()
}

// closedErr says why there is no database. Callers hold mu.
func (e *Engine) closedErr() error {
	if e.openErr != nil {
		return e.openErr
	}
	return errors.New("studio: closed")
}

// Apply runs one workload command as SQL on demo, one short transaction
// per step, taking the engine lock per step.
func (e *Engine) Apply(c Command) (Result, error) {
	var r Result
	switch c.Op {
	case "insert_range":
		if c.To < c.From || c.To-c.From >= 1_000_000 {
			return r, fmt.Errorf("bad range %d..%d", c.From, c.To)
		}
		for lo := c.From; lo <= c.To; lo += chunk {
			hi := min(lo+chunk-1, c.To)
			n, err := e.locked(func() (int, error) {
				var ks []int64
				for k := lo; k <= hi; k++ {
					if _, ok := e.pos[k]; !ok {
						ks = append(ks, k)
					}
				}
				return len(ks), e.insert(ks)
			})
			r.Applied += n
			if err != nil {
				return r, err
			}
		}
	case "insert_random":
		for left := c.Count; left > 0; {
			n, err := e.locked(func() (int, error) {
				seen := map[int64]bool{}
				var ks []int64
				for len(ks) < min(left, chunk) {
					k := e.rng.Int63n(1_000_000)
					if _, ok := e.pos[k]; !ok && !seen[k] {
						seen[k] = true
						ks = append(ks, k)
					}
				}
				return len(ks), e.insert(ks)
			})
			r.Applied += n
			left -= n
			if err != nil {
				return r, err
			}
		}
	case "delete_random":
		for i := 0; i < c.Count; i++ {
			n, err := e.locked(func() (int, error) {
				if len(e.keys) == 0 {
					return 0, nil
				}
				k := e.keys[e.rng.Intn(len(e.keys))]
				if _, err := e.db.Exec(fmt.Sprintf("DELETE FROM %s WHERE k = %d", demoTable, k)); err != nil {
					return 0, err
				}
				e.forget(k)
				e.ops++
				return 1, nil
			})
			if err != nil {
				return r, err
			}
			if n == 0 {
				break
			}
			r.Applied++
		}
	case "reset":
		e.mu.Lock()
		err := e.reset()
		e.mu.Unlock()
		if err != nil {
			return r, err
		}
	case "reopen":
		e.mu.Lock()
		rep, cerr, err := e.reopen()
		e.mu.Unlock()
		r.Recovery = rep
		if cerr != nil {
			r.CloseError = cerr.Error()
		}
		if err != nil {
			return r, err
		}
	default:
		return r, fmt.Errorf("unknown op %q", c.Op)
	}
	return r, nil
}

func (e *Engine) locked(op func() (int, error)) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.db == nil {
		return 0, e.closedErr()
	}
	return op()
}

// insert adds rows (k, k % 1000) for ks in one statement. Callers hold mu.
func (e *Engine) insert(ks []int64) error {
	if len(ks) == 0 {
		return nil
	}
	vals := make([]string, len(ks))
	for i, k := range ks {
		vals[i] = fmt.Sprintf("(%d, %d)", k, k%1000)
	}
	if _, err := e.db.Exec("INSERT INTO " + demoTable + " VALUES " + strings.Join(vals, ", ")); err != nil {
		return err
	}
	for _, k := range ks {
		e.pos[k] = len(e.keys)
		e.keys = append(e.keys, k)
	}
	e.ops += uint64(len(ks))
	return nil
}

func (e *Engine) forget(k int64) {
	i, ok := e.pos[k]
	if !ok {
		return
	}
	last := e.keys[len(e.keys)-1]
	e.keys[i], e.pos[last] = last, i
	e.keys = e.keys[:len(e.keys)-1]
	delete(e.pos, k)
}

// reset wipes Studio's scratch database and starts over. It also works on
// a stopped or closed engine: whatever Close could not flush is wiped
// anyway. Callers hold mu.
func (e *Engine) reset() error {
	if !e.cfg.Scratch {
		return errors.New("studio: reset only wipes Studio's own scratch database (started without --data); use reopen to recover it")
	}
	if e.db != nil {
		e.closeDB() // its error does not matter: the files are deleted next
	}
	if err := e.wipe(); err != nil {
		e.openErr = fmt.Errorf("studio: reset: %w", err)
		return e.openErr
	}
	e.ops = 0
	if err := e.open(); err != nil {
		e.openErr = fmt.Errorf("studio: reset: %w", err)
		return e.openErr
	}
	e.openErr = nil
	return nil
}

func (e *Engine) wipe() error {
	entries, err := os.ReadDir(e.cfg.Dir)
	if err != nil {
		return err
	}
	for _, ent := range entries {
		if err := os.RemoveAll(filepath.Join(e.cfg.Dir, ent.Name())); err != nil {
			return err
		}
	}
	return nil
}

// reopen closes the database and opens it again, which runs ARIES
// recovery exactly as a process restart would. It is the way back from a
// stopped engine: after a failed write or fsync nobody knows what reached
// the disk, so only recovery from what is really there can go on safely.
// Close fails on a stopped engine (it cannot flush through the failed
// file); that is expected and the data it could not write is what
// recovery redoes from the log. The close error is returned (closeErr)
// rather than stopping the reopen, so that a failed clean close on a
// running engine is shown, not hidden. A console transaction still open is
// lost, as in a crash. Callers hold mu.
func (e *Engine) reopen() (rep *recovery.Report, closeErr, err error) {
	if e.db != nil {
		closeErr = e.closeDB()
	}
	if err := e.open(); err != nil {
		e.openErr = fmt.Errorf("studio: reopen: %w", err)
		return nil, closeErr, e.openErr
	}
	e.openErr = nil
	return e.db.Recovery, closeErr, nil
}

// SQLResult is the console's answer to one statement.
type SQLResult struct {
	Columns      []string   `json:"columns,omitempty"`
	Rows         [][]string `json:"rows,omitempty"`
	RowsAffected int        `json:"rowsAffected"`
	CommitCSN    uint64     `json:"commitCSN,omitempty"`
	Plan         string     `json:"plan,omitempty"` // access path of a single-table SELECT
	Error        string     `json:"error,omitempty"`
	InTxn        bool       `json:"inTxn"`
}

// maxRows caps how many rows the console returns.
const maxRows = 200

// SQL runs one statement in the console's session (BEGIN/COMMIT/ROLLBACK
// span calls), then resynchronizes the workload's view of demo.
func (e *Engine) SQL(q string) SQLResult {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out SQLResult
	if e.db == nil {
		out.Error = e.closedErr().Error()
		return out
	}
	if plan, err := e.db.AccessPath(q); err == nil {
		out.Plan = plan
	}
	res, err := e.sess.Exec(q)
	out.InTxn = e.sess.InTxn()
	if err != nil {
		out.Error = err.Error()
		return out
	}
	out.fill(res)
	if res.RowsAffected > 0 || len(res.Columns) == 0 {
		e.ops += uint64(res.RowsAffected)
		if err := e.reloadKeys(); err != nil {
			out.Error = err.Error()
		}
	}
	return out
}

// fill copies a statement's result, capped at maxRows rows.
func (out *SQLResult) fill(res *execution.Result) {
	out.Columns, out.RowsAffected, out.CommitCSN = res.Columns, res.RowsAffected, uint64(res.CommitCSN)
	for i, row := range res.Rows {
		if i == maxRows {
			break
		}
		cells := make([]string, len(row))
		for j, v := range row {
			cells[j] = v.String()
		}
		out.Rows = append(out.Rows, cells)
	}
}

// Query runs one read-only SELECT (AS OF allowed) outside the console's
// session, so a panel that reads in the background (time travel) never
// runs inside, or aborts, a transaction the user opened in the console.
func (e *Engine) Query(q string) SQLResult {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := SQLResult{}
	if e.db == nil {
		out.Error = e.closedErr().Error()
		return out
	}
	out.InTxn = e.sess.InTxn()
	res, err := e.db.Query(q)
	if err != nil {
		out.Error = err.Error()
		return out
	}
	out.fill(res)
	return out
}

// Checkpoint runs a checkpoint now.
func (e *Engine) Checkpoint() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.db == nil {
		return e.closedErr()
	}
	return e.db.Checkpoint()
}

// State returns a snapshot of the index tree, the pools and the counters.
// With no open database it still succeeds, with empty panels and Engine
// saying why, so browsers keep receiving frames and can show it.
func (e *Engine) State() (State, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.db == nil {
		return State{
			Engine: Status{State: "closed", Error: e.closedErr().Error()},
			Pool:   []storage.FrameInfo{}, Heap: []storage.FrameInfo{},
			Tree:    storage.TreeSnapshot{Root: storage.InvalidPageID, Nodes: []storage.NodeInfo{}},
			Stats:   Stats{Ops: e.ops, Dropped: e.bus.Dropped()},
			Tables:  []TableInfo{},
			Cluster: e.watch.snapshot(),
		}, nil
	}
	ix, ok := e.db.Catalog().Index(demoIndex)
	if !ok {
		return State{}, errors.New("studio: demo index missing")
	}
	tree, err := ix.Snapshot(e.cfg.MaxNodes)
	if err != nil {
		return State{}, err
	}
	st := State{
		Pool: ix.Pool().Snapshot(),
		Tree: tree,
		Stats: Stats{
			Keys:     len(e.keys),
			Ops:      e.ops,
			PoolSize: ix.Pool().Size(),
			Dropped:  e.bus.Dropped(),
		},
		Txn:     e.db.TxnStats(),
		WAL:     e.db.WAL(),
		Cluster: e.watch.snapshot(),
		InTxn:   e.sess.InTxn(),
	}
	st.Engine = Status{State: "running"}
	if st.Txn.Broken != "" {
		st.Engine = Status{State: "stopped", Error: st.Txn.Broken}
	}
	if ti, err := e.db.Catalog().Table(demoTable); err == nil {
		st.Heap = ti.Pool().Snapshot()
	}
	byTable := map[string][]string{}
	for _, ix := range e.db.Catalog().Indexes() {
		byTable[ix.Table] = append(byTable[ix.Table], ix.Name)
	}
	for _, name := range e.db.Catalog().Tables() {
		st.Tables = append(st.Tables, TableInfo{Name: name, Indexes: append([]string{}, byTable[name]...)})
	}
	if st.Tables == nil {
		st.Tables = []TableInfo{}
	}
	return st, nil
}
