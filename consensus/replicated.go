package consensus

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math/rand"
	"regexp"
	"strconv"
	"strings"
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
	// Retrying is safe only with a client ID and the same sequence number.
	ErrTimeout = errors.New("consensus: timed out waiting for commit")
	// ErrStaleRequest: the client already had a later request applied.
	ErrStaleRequest = errors.New("consensus: request is older than the client's last applied one")
)

// Request is one replicated command: its statements run, in order, in one
// transaction on every node (all or nothing).
//
// Client and Seq give exactly-once execution across retries (Raft paper,
// section 8): a client numbers its requests 1, 2, 3, ...; each node keeps,
// per client, the last Seq it applied and a summary of its result in the
// table _clients, updated in the same transaction as the request's writes.
// A retry of an applied request (after a timeout or a leader change) is
// then answered from that summary instead of running again, on every node
// alike, and the record survives restarts and checkpoints with the data.
type Request struct {
	ID     string   `json:"id"` // set by the proposing node to match its waiter
	Client string   `json:"client,omitempty"`
	Seq    uint64   `json:"seq,omitempty"`
	Stmts  []string `json:"stmts"`
}

// Reply is the outcome of a Request. For a Duplicate, Results hold only the
// recorded RowsAffected and CommitCSN of each statement (SELECT rows are not
// recorded).
type Reply struct {
	Results   []*execution.Result
	Duplicate bool
}

var clientRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

const clientsTable = "_clients"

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
	reply *Reply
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
	// Created once, before anything is applied, outside the log and
	// without a CSN, so every node has it and CSNs stay aligned.
	if err := edb.EnsureTable("CREATE TABLE " + clientsTable + " (client VARCHAR, seq INT, result VARCHAR)"); err != nil {
		edb.Close()
		return nil, err
	}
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

// Exec proposes one statement without a client ID and waits until it is
// committed and executed here, returning this node's result (identical on
// every node). After ErrTimeout its fate is unknown; use ExecBatch with a
// client ID to retry safely.
func (r *Replicated) Exec(sql string) (*execution.Result, error) {
	rep, err := r.ExecBatch("", 0, []string{sql})
	if err != nil {
		return nil, err
	}
	return rep.Results[0], nil
}

// ExecBatch proposes stmts as one transaction. With a client ID, seq must
// grow by one per new request; resending the same (client, seq) after an
// error never applies it twice.
func (r *Replicated) ExecBatch(client string, seq uint64, stmts []string) (*Reply, error) {
	req := Request{Client: client, Seq: seq, Stmts: stmts}
	if err := req.validate(); err != nil {
		return nil, err
	}
	req.ID = fmt.Sprintf("%d-%x-%d", r.id, r.nonce, r.seq.Add(1))
	cmd, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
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
	r.waiters[index] = append(r.waiters[index], waiter{req.ID, ch})
	r.mu.Unlock()
	defer r.unregister(index, req.ID)
	select {
	case got := <-ch:
		if got.reqID != req.ID {
			return nil, ErrLostLeadership
		}
		return got.reply, got.err
	case <-time.After(5 * time.Second):
		return nil, ErrTimeout
	}
}

// validate checks a request before it is proposed and again when applied
// (deterministically, so every node rejects the same entries).
func (q *Request) validate() error {
	if len(q.Stmts) == 0 {
		return errors.New("consensus: empty request")
	}
	if q.Client != "" && (!clientRE.MatchString(q.Client) || q.Seq == 0) {
		return fmt.Errorf("consensus: client ID must match %s and seq must be > 0", clientRE)
	}
	for _, s := range q.Stmts {
		st, err := sql.Parse(s)
		if err != nil {
			return err
		}
		switch x := st.(type) {
		case *sql.TxnStmt:
			return errors.New("consensus: a request is one transaction; BEGIN/COMMIT/ROLLBACK are not allowed in it")
		case *sql.Select:
			if x.AsOf != nil && len(q.Stmts) > 1 {
				return errors.New("consensus: AS OF only as a request of its own")
			}
		}
	}
	return nil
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
		if uint64(m.Index) <= applied {
			continue // already durable in this copy before the restart
		}
		var req Request
		var reply *Reply
		err := json.Unmarshal(m.Command, &req)
		if err == nil {
			reply, err = r.apply(m.Index, &req)
		}
		if environmental(err) {
			r.mu.Lock()
			r.failed = err
			for _, w := range r.waiters[m.Index] {
				w.ch <- result{reqID: req.ID, err: err}
			}
			r.mu.Unlock()
			r.rf.Kill() // stop voting and leading with a divergent copy
			return
		}
		r.mu.Lock()
		// Every waiter at this index learns what committed there; each
		// compares the request ID with its own.
		for _, w := range r.waiters[m.Index] {
			w.ch <- result{reqID: req.ID, reply: reply, err: err}
		}
		r.mu.Unlock()
	}
}

// apply runs one committed request. A request of SELECTs only reads a
// snapshot and commits nothing. Anything else runs in one transaction
// stamped with the log index; a request that fails (deterministically: the
// same error on every node) changes nothing and records nothing, so
// re-applying it after a crash fails the same way.
func (r *Replicated) apply(index int, req *Request) (*Reply, error) {
	if err := req.validate(); err != nil {
		return nil, err
	}
	readOnly := true
	for _, s := range req.Stmts {
		if st, _ := sql.Parse(s); st != nil {
			if _, ok := st.(*sql.Select); !ok {
				readOnly = false
			}
		}
	}
	if readOnly && len(req.Stmts) == 1 {
		res, err := r.db.Query(req.Stmts[0])
		if err != nil {
			return nil, err
		}
		return &Reply{Results: []*execution.Result{res}}, nil
	}

	tx := r.db.Begin()
	tx.SetApplyIndex(uint64(index))
	var found bool
	if req.Client != "" && !readOnly {
		res, err := tx.Exec(fmt.Sprintf("SELECT seq, result FROM %s WHERE client = '%s'", clientsTable, req.Client))
		if err != nil {
			tx.Rollback()
			return nil, err
		}
		if found = len(res.Rows) > 0; found {
			last := uint64(res.Rows[0][0].Int())
			if req.Seq <= last {
				tx.Rollback()
				if req.Seq < last {
					return nil, fmt.Errorf("%w: seq %d, last applied %d", ErrStaleRequest, req.Seq, last)
				}
				return decodeSummary(res.Rows[0][1].Str(), len(req.Stmts))
			}
		}
	}
	reply := &Reply{}
	for _, s := range req.Stmts {
		res, err := tx.Exec(s)
		if err != nil {
			tx.Rollback()
			return nil, err
		}
		reply.Results = append(reply.Results, res)
	}
	if readOnly {
		tx.Rollback() // reads only: nothing to commit, no CSN
		return reply, nil
	}
	if req.Client != "" {
		// The summary's CSN is the one this commit will get: requests are
		// applied one at a time, so it is the next CSN.
		csn := r.db.LastCSN() + 1
		sum := encodeSummary(csn, reply.Results)
		q := fmt.Sprintf("INSERT INTO %s VALUES ('%s', %d, '%s')", clientsTable, req.Client, req.Seq, sum)
		if found {
			q = fmt.Sprintf("UPDATE %s SET seq = %d, result = '%s' WHERE client = '%s'", clientsTable, req.Seq, sum, req.Client)
		}
		if _, err := tx.Exec(q); err != nil {
			tx.Rollback()
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	for _, res := range reply.Results {
		res.CommitCSN = tx.CSN()
	}
	return reply, nil
}

// encodeSummary records what a duplicate needs: "csn:ra,ra,...".
func encodeSummary(csn transaction.CSN, results []*execution.Result) string {
	parts := make([]string, len(results))
	for i, res := range results {
		parts[i] = strconv.Itoa(res.RowsAffected)
	}
	return fmt.Sprintf("%d:%s", csn, strings.Join(parts, ","))
}

func decodeSummary(s string, n int) (*Reply, error) {
	csnText, ras, ok := strings.Cut(s, ":")
	csn, err := strconv.ParseUint(csnText, 10, 64)
	parts := strings.Split(ras, ",")
	if !ok || err != nil || len(parts) != n {
		return nil, fmt.Errorf("consensus: corrupt %s summary %q", clientsTable, s)
	}
	reply := &Reply{Duplicate: true}
	for _, p := range parts {
		ra, err := strconv.Atoi(p)
		if err != nil {
			return nil, fmt.Errorf("consensus: corrupt %s summary %q", clientsTable, s)
		}
		reply.Results = append(reply.Results, &execution.Result{RowsAffected: ra, CommitCSN: transaction.CSN(csn)})
	}
	return reply, nil
}

// environmental reports errors that come from this node's storage rather
// than from the statement, so another node would not see them.
func environmental(err error) bool {
	var pathErr *fs.PathError
	return err != nil && (errors.Is(err, transaction.ErrLogUnavailable) ||
		errors.Is(err, transaction.ErrStopped) ||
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
