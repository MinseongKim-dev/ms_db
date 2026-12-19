package consensus

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MinseongKim-dev/ms_db/engine"
	"github.com/MinseongKim-dev/ms_db/execution"
	"github.com/MinseongKim-dev/ms_db/execution/sql"
	"github.com/MinseongKim-dev/ms_db/storage"
	"github.com/MinseongKim-dev/ms_db/transaction"
)

var (
	// ErrNotLeader: this node cannot accept the statement; send it to the
	// leader (Leader() is a hint, -1 if unknown).
	ErrNotLeader = errors.New("consensus: not the leader")
	// ErrLostLeadership: the statement was proposed but a different entry
	// was committed at its index, so it did not run. Safe to retry.
	ErrLostLeadership = errors.New("consensus: leadership lost before the statement committed")
	// ErrTimeout: the statement's fate is unknown (it may still commit).
	ErrTimeout = errors.New("consensus: timed out waiting for commit")
)

// Replicated is a SQL database replicated with Raft: every statement,
// reads included, goes through the log and is executed by every node in log
// order, so all copies stay identical and reads are linearizable. The
// state machine is deterministic because statements run one at a time in
// log order: no transaction ever runs concurrently with another, so SSI
// never aborts anything differently on different nodes.
//
// Each node's copy is a crash-safe engine.DB (WAL + ARIES). A write commits
// with its log index stamped into the commit record (Txn.SetApplyIndex), so
// "entry applied" is durable exactly when its effects are: after a crash a
// node skips every entry up to that index and re-applies the rest once.
// SELECTs run on a snapshot without committing (DB.Query), so reads leave
// no trace and every node assigns the same CSNs to the same writes.
//
// An environmental failure while applying (log I/O, a corrupt page) is not
// deterministic: the other nodes did not see it. Continuing would let this
// copy diverge, so the node stops (fail-stop) and recovers on restart.
type Replicated struct {
	rf    *Raft
	edb   *engine.DB
	db    *execution.DB
	id    int
	seq   atomic.Uint64
	nonce uint64

	mu      sync.Mutex
	waiters map[int][]waiter // by log index; several if indexes get reused
	closed  bool
	failed  error // set when applying hit an environmental error

	stop chan struct{} // closed by Close
	done chan struct{} // closed when applyLoop exits
}

type waiter struct {
	reqID string
	ch    chan result
}

type result struct {
	reqID string
	res   *execution.Result
	err   error
}

// NewReplicated starts node id of an n-node cluster. dataDir holds this
// node's crash-safe database copy; it is recovered, not wiped, on restart.
func NewReplicated(id, n int, tr Transport, p Persister, dataDir string) (*Replicated, error) {
	edb, err := engine.Open(dataDir, nil)
	if err != nil {
		return nil, err
	}
	ch := make(chan ApplyMsg, 64)
	r := &Replicated{edb: edb, db: edb.DB, id: id, nonce: rand.Uint64(), waiters: map[int][]waiter{},
		stop: make(chan struct{}), done: make(chan struct{})}
	r.rf = Make(id, n, tr, p, ch)
	go r.applyLoop(ch, edb.AppliedIndex())
	return r, nil
}

// Raft exposes the node (for an RPC server or tests).
func (r *Replicated) Raft() *Raft { return r.rf }

// Local is this node's copy of the database, for stale local reads and
// inspection. Writes must go through Exec.
func (r *Replicated) Local() *execution.DB { return r.db }

// IsLeader reports whether this node currently believes it leads.
func (r *Replicated) IsLeader() bool { _, ok := r.rf.State(); return ok }

// Leader is the node this one last heard from as leader (-1: unknown), a
// hint for redirecting clients after ErrNotLeader.
func (r *Replicated) Leader() int { return r.rf.Leader() }

// Exec proposes a statement and waits until it is committed and executed
// here, returning this node's result (identical on every node).
func (r *Replicated) Exec(sql string) (*execution.Result, error) {
	reqID := fmt.Sprintf("%d-%x-%d", r.id, r.nonce, r.seq.Add(1))
	cmd := append([]byte(reqID+"\n"), sql...)
	ch := make(chan result, 1)
	// Hold mu across Start and registration: the apply loop needs mu to
	// deliver a result, so it cannot apply this index before the waiter
	// exists (else a fast commit would be dropped and reported as a
	// timeout, inviting a duplicate retry).
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, errors.New("consensus: closed")
	}
	if r.failed != nil {
		r.mu.Unlock()
		return nil, fmt.Errorf("consensus: node stopped after a storage failure: %w", r.failed)
	}
	index, _, ok := r.rf.Start(cmd)
	if !ok {
		r.mu.Unlock()
		return nil, ErrNotLeader
	}
	r.waiters[index] = append(r.waiters[index], waiter{reqID, ch})
	r.mu.Unlock()
	defer r.unregister(index, reqID)
	select {
	case got := <-ch:
		if got.reqID != reqID {
			return nil, ErrLostLeadership
		}
		return got.res, got.err
	case <-time.After(5 * time.Second):
		return nil, ErrTimeout
	}
}

// unregister removes only this request's waiter at index.
func (r *Replicated) unregister(index int, reqID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ws := r.waiters[index]
	for i, w := range ws {
		if w.reqID == reqID {
			ws = append(ws[:i], ws[i+1:]...)
			break
		}
	}
	if len(ws) == 0 {
		delete(r.waiters, index)
	} else {
		r.waiters[index] = ws
	}
}

func (r *Replicated) applyLoop(ch <-chan ApplyMsg, applied uint64) {
	defer close(r.done)
	for {
		var m ApplyMsg
		select {
		case m = <-ch:
		case <-r.stop:
			return
		}
		i := bytes.IndexByte(m.Command, '\n')
		if i < 0 {
			continue
		}
		if uint64(m.Index) <= applied {
			continue // already durable in this copy before the restart
		}
		reqID, q := string(m.Command[:i]), string(m.Command[i+1:])
		res, err := r.apply(m.Index, q)
		if environmental(err) {
			r.mu.Lock()
			r.failed = err
			for _, w := range r.waiters[m.Index] {
				w.ch <- result{reqID: reqID, err: err}
			}
			r.mu.Unlock()
			r.rf.Kill() // stop voting and leading with a divergent copy
			return
		}
		r.mu.Lock()
		// Every waiter at this index learns what committed there; each
		// compares the reqID with its own.
		for _, w := range r.waiters[m.Index] {
			w.ch <- result{reqID: reqID, res: res, err: err}
		}
		r.mu.Unlock()
	}
}

// apply runs one committed statement. A SELECT reads a snapshot without
// committing. Anything else runs in a transaction stamped with the log
// index; a statement that fails (deterministically: same error on every
// node) changes nothing and records nothing, so re-applying it after a
// crash fails the same way.
func (r *Replicated) apply(index int, q string) (*execution.Result, error) {
	if st, err := sql.Parse(q); err == nil {
		if _, ok := st.(*sql.Select); ok {
			return r.db.Query(q)
		}
	}
	tx := r.db.Begin()
	tx.SetApplyIndex(uint64(index))
	res, err := tx.Exec(q)
	if err != nil {
		tx.Rollback()
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	res.CommitCSN = tx.CSN()
	return res, nil
}

// environmental reports errors that come from this node's storage rather
// than from the statement, so another node would not see them.
func environmental(err error) bool {
	var pathErr *fs.PathError
	return err != nil && (errors.Is(err, transaction.ErrLogUnavailable) ||
		errors.Is(err, execution.ErrDurability) ||
		errors.Is(err, storage.ErrChecksumMismatch) ||
		errors.Is(err, storage.ErrCorruptTableHeap) ||
		errors.Is(err, storage.ErrBufferPoolFull) ||
		errors.As(err, &pathErr))
}

// Close stops the node and closes its database copy.
func (r *Replicated) Close() error {
	r.rf.Kill()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()
	close(r.stop)
	<-r.done // no statement is running on db after this
	return r.edb.Close()
}
