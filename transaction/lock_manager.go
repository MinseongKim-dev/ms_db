// Package transaction implements strict two-phase locking with
// multi-granularity locks and wait-for-graph deadlock detection.
//
// Phase 3a. This package is replaced wholesale by MVCC (SSI) in Phase 3b;
// the two are never kept side by side.
package transaction

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/MinseongKim-dev/ms_db/storage"
)

var (
	// ErrDeadlock is returned by Lock when the detector chose this
	// transaction as the victim of a deadlock. The caller must Abort it;
	// retrying in a new transaction is safe.
	ErrDeadlock = errors.New("transaction: aborted to break a deadlock")
	// ErrNotActive is returned for a transaction that already committed or
	// aborted.
	ErrNotActive = errors.New("transaction: not active")
	// ErrPostCommit wraps a failure of a commit action. The transaction IS
	// committed and its effects are visible; only cleanup after the commit
	// decision failed, so the caller must not retry the work.
	ErrPostCommit = errors.New("transaction: committed, but post-commit cleanup failed")
)

// Mode is a lock mode. Table-level locks use all five; row-level locks use
// S and X.
type Mode uint8

const (
	none Mode = iota
	IS        // intention shared: will S-lock rows
	IX        // intention exclusive: will X-lock rows
	S         // shared
	SIX       // S + IX: read all rows, X-lock some
	X         // exclusive
)

func (m Mode) String() string {
	return [...]string{"none", "IS", "IX", "S", "SIX", "X"}[m]
}

// compatible[held][requested].
var compatible = [6][6]bool{
	IS:  {IS: true, IX: true, S: true, SIX: true},
	IX:  {IS: true, IX: true},
	S:   {IS: true, S: true},
	SIX: {IS: true},
	X:   {},
}

// sup returns the weakest mode at least as strong as both a and b. The modes
// form a lattice IS < {IX, S} < SIX < X, and IX ∨ S = SIX.
func sup(a, b Mode) Mode {
	if a == b || b == none {
		return a
	}
	if a == none {
		return b
	}
	if a > b {
		a, b = b, a
	}
	switch {
	case b == X || b == SIX:
		return b
	case a == IS:
		return b // IS ∨ IX = IX, IS ∨ S = S
	}
	return SIX // IX ∨ S
}

// Resource is a lockable object: a whole table or one row of it.
type Resource struct {
	Table string
	Row   storage.RID
	IsRow bool
}

func TableResource(table string) Resource { return Resource{Table: table} }
func RowResource(table string, rid storage.RID) Resource {
	return Resource{Table: table, Row: rid, IsRow: true}
}

func (r Resource) String() string {
	if r.IsRow {
		return fmt.Sprintf("%s(%d,%d)", r.Table, r.Row.Page, r.Row.Slot)
	}
	return r.Table
}

// TxnID orders transactions by start: a larger ID started later.
type TxnID uint64

// State is a transaction's lifecycle state.
type State uint8

const (
	Active State = iota
	Committed
	Aborted
)

func (s State) String() string { return [...]string{"Active", "Committed", "Aborted"}[s] }

// Txn is one transaction. It must be used by one goroutine at a time.
type Txn struct {
	id TxnID
	m  *Manager

	// Guarded by m.mu.
	state     State
	held      map[Resource]Mode
	waitingOn *Resource // resource this txn is blocked on, if any
	victim    bool      // chosen by the deadlock detector

	// Owned by the transaction's goroutine.
	onAbort  []func() error
	onCommit []func() error
}

func (t *Txn) ID() TxnID { return t.id }

func (t *Txn) State() State {
	t.m.mu.Lock()
	defer t.m.mu.Unlock()
	return t.state
}

// HeldMode returns the mode t holds on r, or none.
func (t *Txn) HeldMode(r Resource) Mode {
	t.m.mu.Lock()
	defer t.m.mu.Unlock()
	return t.held[r]
}

// OnAbort registers an undo action. Undo actions run newest first on Abort,
// while the transaction still holds its locks.
func (t *Txn) OnAbort(fn func() error) { t.onAbort = append(t.onAbort, fn) }

// OnCommit registers an action that runs on Commit, in registration order,
// before locks are released.
func (t *Txn) OnCommit(fn func() error) { t.onCommit = append(t.onCommit, fn) }

type lockState struct {
	granted map[*Txn]Mode
	waiting map[*Txn]Mode // requested (combined) mode of each blocked txn
}

// Options configures a Manager.
type Options struct {
	// DetectInterval is how often the deadlock detector runs (default 50ms).
	DetectInterval time.Duration
}

// Manager hands out transactions and locks.
//
// Grant policy: a request is granted as soon as it is compatible with every
// other holder and every pending upgrade (see blockers); other earlier
// waiters are ignored (no FIFO). Every reason a request waits is an edge in
// the wait-for graph, so no deadlock can hide in queue order. The cost: a
// steady stream of compatible requests (e.g. S) can still starve a plain,
// non-upgrade X request.
//
// One mutex and one condition variable cover the whole lock table; every
// release or victim choice wakes all waiters, which re-check their requests.
type Manager struct {
	mu     sync.Mutex
	cond   *sync.Cond
	nextID TxnID
	locks  map[Resource]*lockState

	stop chan struct{}
	done chan struct{}
}

// NewManager starts a manager and its deadlock detector. Close stops it.
func NewManager(opts *Options) *Manager {
	interval := 50 * time.Millisecond
	if opts != nil && opts.DetectInterval > 0 {
		interval = opts.DetectInterval
	}
	m := &Manager{locks: map[Resource]*lockState{}, stop: make(chan struct{}), done: make(chan struct{})}
	m.cond = sync.NewCond(&m.mu)
	go m.detectLoop(interval)
	return m
}

// Close stops the deadlock detector. Transactions must be finished first.
func (m *Manager) Close() {
	select {
	case <-m.stop:
	default:
		close(m.stop)
		<-m.done
	}
}

// Begin starts a transaction with the next ID.
func (m *Manager) Begin() *Txn {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextID++
	return &Txn{id: m.nextID, m: m, held: map[Resource]Mode{}}
}

// NumLocked counts resources with at least one granted lock.
func (m *Manager) NumLocked() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.locks)
}

// Lock acquires r in mode for t, blocking until it is compatible with every
// other holder. If t already holds r, the result is the combination of both
// modes (S then IX gives SIX); a request already covered returns at once.
// Locks are held until Commit or Abort (strict 2PL).
func (m *Manager) Lock(t *Txn, r Resource, mode Mode) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t.state != Active {
		return ErrNotActive
	}
	if t.victim {
		return ErrDeadlock
	}
	want := sup(t.held[r], mode)
	if want == t.held[r] {
		return nil
	}
	ls := m.locks[r]
	if ls == nil {
		ls = &lockState{granted: map[*Txn]Mode{}, waiting: map[*Txn]Mode{}}
		m.locks[r] = ls
	}
	for !grantable(ls, t, want) {
		ls.waiting[t] = want
		t.waitingOn = &r
		m.cond.Wait()
		delete(ls.waiting, t)
		t.waitingOn = nil
		if t.victim {
			if len(ls.granted) == 0 && len(ls.waiting) == 0 {
				delete(m.locks, r)
			}
			return ErrDeadlock
		}
	}
	ls.granted[t] = want
	t.held[r] = want
	return nil
}

// grantable reports whether t may take want now. It must be compatible with
// every other holder and, unless t is itself upgrading, with every pending
// upgrade (see blockers).
func grantable(ls *lockState, t *Txn, want Mode) bool {
	return len(blockers(ls, t, want)) == 0
}

// blockers returns the transactions that keep t from taking want: holders
// in an incompatible mode and, when t does not already hold the resource,
// upgraders waiting for a mode incompatible with want.
//
// Upgrade priority: without it, a txn holding S and waiting for SIX starves
// whenever new S requests keep arriving, because each is compatible with
// every current holder (all S) and is granted at once. Making newcomers
// wait behind pending upgrades fixes that, and because blockers also feeds
// the wait-for graph, that extra wait is never invisible to the deadlock
// detector. Plain waiters (not holding the resource) still block nobody.
func blockers(ls *lockState, t *Txn, want Mode) []*Txn {
	var out []*Txn
	for h, hm := range ls.granted {
		if h != t && !compatible[hm][want] {
			out = append(out, h)
		}
	}
	if _, upgrading := ls.granted[t]; upgrading {
		return out
	}
	for w, wm := range ls.waiting {
		if _, isUpgrader := ls.granted[w]; isUpgrader && w != t && !w.victim && !compatible[wm][want] {
			out = append(out, w)
		}
	}
	return out
}

// Commit decides t committed, runs its commit actions, then releases its
// locks. Commit actions are post-commit cleanup: if one fails, t is still
// committed and the error wraps ErrPostCommit. (With MVCC the cleanup
// becomes vacuum; with a WAL the commit point is the flushed commit record.)
func (m *Manager) Commit(t *Txn) error {
	if err := m.checkFinishable(t); err != nil {
		return err
	}
	var first error
	for _, fn := range t.onCommit {
		if err := fn(); err != nil && first == nil {
			first = fmt.Errorf("%w: %v", ErrPostCommit, err)
		}
	}
	m.finish(t, Committed)
	return first
}

// Abort runs t's undo actions newest first, then releases its locks.
func (m *Manager) Abort(t *Txn) error {
	if err := m.checkFinishable(t); err != nil {
		return err
	}
	var first error
	for i := len(t.onAbort) - 1; i >= 0; i-- {
		if err := t.onAbort[i](); err != nil && first == nil {
			first = err
		}
	}
	m.finish(t, Aborted)
	return first
}

func (m *Manager) checkFinishable(t *Txn) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t.state != Active {
		return ErrNotActive
	}
	return nil
}

func (m *Manager) finish(t *Txn, s State) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for r := range t.held {
		ls := m.locks[r]
		delete(ls.granted, t)
		if len(ls.granted) == 0 && len(ls.waiting) == 0 {
			delete(m.locks, r)
		}
	}
	t.held = map[Resource]Mode{}
	t.state = s
	t.onAbort, t.onCommit = nil, nil
	m.cond.Broadcast()
}

func (m *Manager) detectLoop(interval time.Duration) {
	defer close(m.done)
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-m.stop:
			return
		case <-tick.C:
			m.detect()
		}
	}
}

// detect builds the wait-for graph (A → B when A waits for a resource B
// holds in an incompatible mode), and while it has a cycle, marks the
// transaction with the largest ID on that cycle as a victim and removes its
// outgoing edges. A transaction that only leads into a cycle is never chosen.
func (m *Manager) detect() {
	m.mu.Lock()
	defer m.mu.Unlock()

	edges := map[*Txn][]*Txn{}
	for _, ls := range m.locks {
		for w, wm := range ls.waiting {
			if !w.victim {
				edges[w] = append(edges[w], blockers(ls, w, wm)...)
			}
		}
	}
	found := false
	for {
		cycle := findCycle(edges)
		if cycle == nil {
			break
		}
		victim := cycle[0]
		for _, t := range cycle[1:] {
			if t.id > victim.id {
				victim = t
			}
		}
		victim.victim = true
		delete(edges, victim)
		found = true
	}
	if found {
		m.cond.Broadcast()
	}
}

// findCycle returns the transactions on some cycle of g, or nil. Nodes and
// edges are visited in ID order so the result is deterministic.
func findCycle(g map[*Txn][]*Txn) []*Txn {
	nodes := make([]*Txn, 0, len(g))
	for n, out := range g {
		nodes = append(nodes, n)
		sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].id < nodes[j].id })

	const (
		white = iota
		gray
		black
	)
	color := map[*Txn]int{}
	var path []*Txn
	var cycle []*Txn
	var visit func(n *Txn) bool
	visit = func(n *Txn) bool {
		color[n] = gray
		path = append(path, n)
		for _, next := range g[n] {
			switch color[next] {
			case gray: // back edge: the cycle is path from next to n
				for i := len(path) - 1; i >= 0; i-- {
					if path[i] == next {
						cycle = append([]*Txn(nil), path[i:]...)
						return true
					}
				}
			case white:
				if visit(next) {
					return true
				}
			}
		}
		path = path[:len(path)-1]
		color[n] = black
		return false
	}
	for _, n := range nodes {
		if color[n] == white && visit(n) {
			return cycle
		}
	}
	return nil
}
