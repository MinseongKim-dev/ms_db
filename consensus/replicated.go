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
//
// Log compaction: every SnapshotEntries applied entries the node checkpoints
// and hands Raft a copy of its database directory (see dbsnapshot.go). A
// node that falls behind the leader's log receives that copy and swaps it
// in for its own directory.
type Replicated struct {
	rf      *Raft
	edb     atomic.Pointer[engine.DB] // replaced when a snapshot is installed
	dataDir string
	id      int
	seq     atomic.Uint64
	nonce   uint64

	snapEvery int // applied entries between snapshots (0: never)
	// covered is the highest Raft index the database is known to contain:
	// the index file at startup, then every entry applied or skipped, or
	// an installed snapshot's index. Only the apply loop touches it.
	covered   int
	sinceSnap int
	dbClosed  bool         // an install failed after closing the old copy
	installs  atomic.Int64 // snapshots installed over this node's copy (for tests)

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

// DefaultSnapshotEntries is how many applied entries pass between two
// snapshots of a node's database.
const DefaultSnapshotEntries = 1000

// ReplicatedOptions tune a node. The zero value means the defaults.
type ReplicatedOptions struct {
	// SnapshotEntries: applied entries between snapshots; 0 means
	// DefaultSnapshotEntries, negative disables snapshots.
	SnapshotEntries int
}

// NewReplicated starts node id of a cluster founded by nodes 0..n-1.
// dataDir holds this node's crash-safe database copy; it is recovered, not
// wiped, on restart.
func NewReplicated(id, n int, tr Transport, p Persister, dataDir string) (*Replicated, error) {
	return NewReplicatedNode(id, Bootstrap(n), tr, p, dataDir, nil)
}

// NewReplicatedNode starts node id with boot as the founding configuration
// (see MakeNode). A node joining an existing cluster passes an empty
// Config and is then added by the leader with AddNode.
func NewReplicatedNode(id int, boot Config, tr Transport, p Persister, dataDir string, opts *ReplicatedOptions) (*Replicated, error) {
	if err := recoverDir(dataDir); err != nil {
		return nil, err
	}
	covered, err := readIndexFile(dataDir)
	if err != nil {
		return nil, err
	}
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
	r := &Replicated{dataDir: dataDir, id: id, nonce: rand.Uint64(), waiters: map[int][]waiter{},
		stop: make(chan struct{}), done: make(chan struct{}), snapEvery: DefaultSnapshotEntries}
	if opts != nil && opts.SnapshotEntries != 0 {
		r.snapEvery = max(opts.SnapshotEntries, 0)
	}
	r.edb.Store(edb)
	r.covered = max(covered, int(edb.AppliedIndex()))
	r.rf = MakeNode(id, boot, tr, p, ch)
	go r.applyLoop(ch, edb.AppliedIndex())
	return r, nil
}

func (r *Replicated) db() *execution.DB { return r.edb.Load().DB }

// Raft exposes the node (for an RPC server or tests).
func (r *Replicated) Raft() *Raft { return r.rf }

// Local is this node's copy of the database, for stale local reads and
// inspection. Writes must go through Exec. Installing a snapshot replaces
// the copy, so call Local again for each read rather than keeping it: a
// read on the replaced copy fails (it is closed).
func (r *Replicated) Local() *execution.DB { return r.db() }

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
		case *sql.CreateTable, *sql.CreateIndex:
			// DDL is not transactional in the engine: in a batch whose
			// later statement fails, the table would stay while the
			// rest rolls back, and the entry's Raft index would not be
			// recorded. Alone in its request it either happens or not.
			if len(q.Stmts) > 1 {
				return errors.New("consensus: CREATE TABLE/INDEX only as a request of its own (DDL is not transactional)")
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
		if m.SnapshotValid {
			if err := r.installSnapshot(m); err != nil {
				r.failStop(0, "", err)
				return
			}
			continue
		}
		if uint64(m.Index) <= applied {
			r.covered = max(r.covered, m.Index)
			continue // already durable in this copy before the restart
		}
		if m.Kind != KindCommand {
			// A no-op or a configuration entry changes no data. A request
			// whose index it took learns it lost the race.
			r.notify(m.Index, result{})
		} else {
			var req Request
			var reply *Reply
			err := json.Unmarshal(m.Command, &req)
			if err == nil {
				reply, err = r.apply(m.Index, &req)
			}
			if environmental(err) {
				r.failStop(m.Index, req.ID, err)
				return
			}
			// Every waiter at this index learns what committed there;
			// each compares the request ID with its own.
			r.notify(m.Index, result{reqID: req.ID, reply: reply, err: err})
		}
		r.covered = max(r.covered, m.Index)
		r.sinceSnap++
		if r.snapEvery > 0 && r.sinceSnap >= r.snapEvery {
			if err := r.snapshot(m.Index); err != nil {
				r.failStop(0, "", err)
				return
			}
		}
	}
}

func (r *Replicated) notify(index int, res result) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, w := range r.waiters[index] {
		w.ch <- res
	}
}

// failStop stops the node after an environmental failure: continuing
// could let this copy diverge from the others.
func (r *Replicated) failStop(index int, reqID string, err error) {
	r.mu.Lock()
	r.failed = err
	if index > 0 {
		for _, w := range r.waiters[index] {
			w.ch <- result{reqID: reqID, err: err}
		}
	}
	r.mu.Unlock()
	r.rf.Kill() // stop voting and leading with a divergent copy
}

// snapshot hands Raft a copy of the database covering index, after first
// recording index in the directory's index file (so a crash right after
// Raft saves the snapshot never finds a directory that claims less).
func (r *Replicated) snapshot(index int) error {
	data, err := takeDBSnapshot(r.edb.Load(), r.dataDir, index)
	if err != nil {
		return err
	}
	if err := writeIndexFile(r.dataDir, index); err != nil {
		return err
	}
	r.rf.Snapshot(index, data)
	r.sinceSnap = 0
	return nil
}

// installSnapshot replaces this node's database with a snapshot's copy,
// unless the database already covers the snapshot: at startup Raft hands
// back its own latest snapshot, which this directory normally contains
// already (it was taken from it, or installed into it), and after a
// restart Raft may accept a leader's snapshot the copy is already past.
// Installing one of those would move the copy backwards while later
// entries it already holds get skipped as applied.
func (r *Replicated) installSnapshot(m ApplyMsg) error {
	if m.SnapshotIndex <= r.covered {
		return nil
	}
	s, err := decodeDBSnapshot(m.Snapshot)
	if err != nil {
		return err
	}
	if s.Index != m.SnapshotIndex {
		return fmt.Errorf("consensus: snapshot says index %d, Raft says %d", s.Index, m.SnapshotIndex)
	}
	tmp := r.dataDir + ".install"
	if err := writeDBSnapshot(s, tmp); err != nil {
		return err
	}
	// Nothing is being applied (this is the apply loop). Close the old copy
	// to release its directory lock before the swap. Its close error does
	// not matter: the copy is being thrown away.
	r.edb.Load().Close()
	r.dbClosed = true
	if err := swapDir(r.dataDir, tmp); err != nil {
		return err
	}
	edb, err := engine.Open(r.dataDir, nil)
	if err != nil {
		return err
	}
	r.dbClosed = false
	r.edb.Store(edb)
	r.covered = m.SnapshotIndex
	r.sinceSnap = 0
	r.installs.Add(1)
	return nil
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
		res, err := r.db().Query(req.Stmts[0])
		if err != nil {
			return nil, err
		}
		return &Reply{Results: []*execution.Result{res}}, nil
	}

	db := r.db()
	tx := db.Begin()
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
		csn := db.LastCSN() + 1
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

// AddNode adds server id (already started with NewReplicatedNode and an
// empty Config) to the cluster: first as a learner, which receives the log
// or a snapshot without voting, then, once it has caught up, as a voter.
// addr is its Raft address for transports that need one ("" otherwise).
// Call it on the leader; it returns ErrNotLeader elsewhere.
func (r *Replicated) AddNode(id int, addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	if err := r.changeConfig(ConfigChange{Op: AddLearner, ID: id, Addr: addr}, deadline); err != nil {
		return err
	}
	return r.changeConfig(ConfigChange{Op: Promote, ID: id}, deadline)
}

// RemoveNode takes server id (a voter or learner, possibly this leader
// itself) out of the cluster.
func (r *Replicated) RemoveNode(id int, timeout time.Duration) error {
	return r.changeConfig(ConfigChange{Op: Remove, ID: id}, time.Now().Add(timeout))
}

// changeConfig proposes ch until its entry commits, retrying while an
// earlier change is in flight or the learner is still catching up.
func (r *Replicated) changeConfig(ch ConfigChange, deadline time.Time) error {
	for {
		idx, _, err := r.rf.ChangeConfig(ch)
		switch {
		case errors.Is(err, ErrRaftNotLeader):
			return ErrNotLeader
		case errors.Is(err, ErrBadChange):
			if applied(r.rf.Config(), ch) {
				return nil // already in effect
			}
			return err
		case err == nil:
			for !r.rf.Committed(idx) && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			// Committed at idx, but possibly another leader's entry: check
			// that the configuration is the one asked for.
			if r.rf.Committed(idx) && applied(r.rf.Config(), ch) {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%w (membership change %+v)", ErrTimeout, ch)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// applied reports whether cfg already reflects ch.
func applied(cfg Config, ch ConfigChange) bool {
	switch ch.Op {
	case AddLearner:
		return cfg.IsLearner(ch.ID) || cfg.IsVoter(ch.ID)
	case Promote:
		return cfg.IsVoter(ch.ID)
	case Remove:
		return !cfg.IsLearner(ch.ID) && !cfg.IsVoter(ch.ID)
	}
	return false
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
	if r.dbClosed {
		return r.failed
	}
	return r.edb.Load().Close()
}
