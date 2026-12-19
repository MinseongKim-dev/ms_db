package consensus

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MinseongKim-dev/ms_db/execution"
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
// Without snapshots (deferred), a restarted node rebuilds its database by
// replaying the whole log into an empty directory.
type Replicated struct {
	rf    *Raft
	db    *execution.DB
	id    int
	seq   atomic.Uint64
	nonce uint64

	mu      sync.Mutex
	waiters map[int][]waiter // by log index; several if indexes get reused
	closed  bool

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
// node's database copy and is wiped: the log is the source of truth.
func NewReplicated(id, n int, tr Transport, p Persister, dataDir string) (*Replicated, error) {
	if err := os.RemoveAll(dataDir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}
	db, err := execution.Open(dataDir, nil)
	if err != nil {
		return nil, err
	}
	ch := make(chan ApplyMsg, 64)
	r := &Replicated{db: db, id: id, nonce: rand.Uint64(), waiters: map[int][]waiter{},
		stop: make(chan struct{}), done: make(chan struct{})}
	r.rf = Make(id, n, tr, p, ch)
	go r.applyLoop(ch)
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

func (r *Replicated) applyLoop(ch <-chan ApplyMsg) {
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
		reqID, sql := string(m.Command[:i]), string(m.Command[i+1:])
		res, err := r.db.Exec(sql)
		r.mu.Lock()
		// Every waiter at this index learns what committed there; each
		// compares the reqID with its own.
		for _, w := range r.waiters[m.Index] {
			w.ch <- result{reqID: reqID, res: res, err: err}
		}
		r.mu.Unlock()
	}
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
	return r.db.Close()
}
