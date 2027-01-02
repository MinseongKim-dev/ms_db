// Package transaction implements multi-version concurrency control with
// serializable snapshot isolation (SSI).
//
// Phase 3b. It replaced the Phase 3a strict-2PL lock manager wholesale; the
// two are never kept side by side.
//
// The model:
//
//   - Every row version carries xmin (the transaction that created it) and
//     xmax (the one that deleted or superseded it, 0 if none). Versions are
//     append-only: an UPDATE stamps xmax on the old version and inserts a
//     new one, so old versions stay readable for AS OF queries.
//   - A transaction reads a snapshot: everything committed at or before its
//     start CSN (commit sequence number), plus its own writes. Readers never
//     wait and never block writers.
//   - Abort needs no undo. An aborted transaction's versions are invisible
//     and its xmax stamps are ignored, purely through the status table.
//   - Write-write conflicts are first-updater-wins: stamping xmax on a
//     version whose xmax belongs to a concurrent, non-aborted transaction
//     fails with ErrSerialization at once, without waiting.
//   - Snapshot isolation alone allows write skew, so SSI tracks
//     read-write antidependencies (T1 -rw-> T2: T1 read data that the
//     concurrent T2 writes) and aborts any transaction that would complete
//     a "dangerous structure" T0 -rw-> T1 -rw-> T2, the pattern present in
//     every non-serializable SI execution (Cahill et al., SIGMOD 2008).
//     Reads are tracked per table, which also covers phantoms, at the cost
//     of false positives between transactions touching different rows of
//     the same table.
package transaction

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MinseongKim-dev/ms_db/telemetry"
	"github.com/MinseongKim-dev/ms_db/vfs"
)

var (
	// ErrSerialization means the transaction was aborted to preserve
	// serializability (a write-write conflict or an SSI dangerous
	// structure). Retrying the work in a new transaction is safe.
	ErrSerialization = errors.New("transaction: could not serialize access; retry the transaction")
	// ErrNotActive is returned for a transaction that already committed or
	// aborted.
	ErrNotActive = errors.New("transaction: not active")
	// ErrLogUnavailable means the status log is closed or a write to it
	// failed: nothing can begin or commit, since its outcome could not be
	// made to survive a restart.
	ErrLogUnavailable = errors.New("transaction: status log unavailable")
	// ErrStopped means a write or fsync of one of the database's durable
	// files failed (see Manager.Stop): nothing can begin or commit until
	// the database is reopened and recovered.
	ErrStopped = errors.New("transaction: stopped after a failed write or fsync")
)

// TxnID identifies a transaction. IDs are never reused, even across
// restarts, because a row's xmin/xmax refer to them forever.
type TxnID uint64

// Frozen is the creator of rows that are always visible (bootstrap data
// written outside any transaction).
const Frozen TxnID = 0

// noTxn is the "self" of a snapshot that belongs to no transaction.
const noTxn TxnID = math.MaxUint64

// CSN is a commit sequence number: the order in which transactions
// committed. Snapshots are expressed as CSNs.
type CSN uint64

// State is a transaction's lifecycle state.
type State uint8

const (
	Active State = iota
	Committed
	Aborted
)

func (s State) String() string { return [...]string{"Active", "Committed", "Aborted"}[s] }

// Snapshot decides which row versions a reader sees.
type Snapshot struct {
	csn  CSN   // sees transactions committed with CSN <= csn
	self TxnID // and its own writes
}

// CSN returns the commit sequence number the snapshot is taken at.
func (s Snapshot) CSN() CSN { return s.csn }

// Txn is one transaction. Use it from one goroutine.
type Txn struct {
	id   TxnID
	snap Snapshot
	m    *Manager

	// Guarded by m.mu.
	state State
	csn   CSN             // commit CSN once committed
	in    map[*Txn]bool   // T -rw-> this (T read what this wrote)
	out   map[*Txn]bool   // this -rw-> T (this read what T wrote)
	reads map[string]bool // tables read (table-level SIREAD)
	// outToCommitted remembers an out-edge (this -rw-> T) to a committed T
	// that was pruned. The edge itself is gone, but this transaction is
	// still a potential pivot: dropping the fact lets the read-only anomaly
	// (Fekete et al.) through. PostgreSQL keeps the same flag.
	outToCommitted bool
	applyIdx       uint64 // replicated-log index this txn applies (0: none)
	// retryAfter is set when t fails with ErrSerialization: a retry must
	// not start before lastCSN reaches it, or its snapshot would miss the
	// commit it conflicted with and fail the same way (see WaitRetry).
	retryAfter CSN
	// waitFor are the transactions t lost to (the write-conflict winner,
	// or the other members of an SSI dangerous structure): a retry waits
	// until each has committed and become visible, or aborted, so its new
	// snapshot no longer overlaps them.
	waitFor []TxnID
	wrote   map[string]bool // tables written
}

func (t *Txn) ID() TxnID          { return t.id }
func (t *Txn) Snapshot() Snapshot { return t.snap }

// SetApplyIndex tags t with the index of the replicated-log entry it
// applies. The index is written into t's commit record, so "entry applied"
// and "its effects committed" become durable together: after a crash a
// replica resumes exactly after the last committed entry, never applying
// one twice or skipping one. Use it from t's goroutine before Commit.
func (t *Txn) SetApplyIndex(idx uint64) { t.applyIdx = idx }

func (t *Txn) State() State {
	t.m.mu.Lock()
	defer t.m.mu.Unlock()
	return t.state
}

type status struct {
	state State
	csn   CSN
}

// Manager tracks transaction status, snapshots and SSI dependencies. The
// status table is persisted in an append-only log so that row versions keep
// their meaning across restarts.
//
// Log records, one per line: "c <txn> <csn>" when a transaction commits and
// "r <id>" reserving transaction IDs below id. Anything not logged as
// committed is aborted after a restart. Each record is one Write; a failed
// or short write is truncated away and poisons the manager (broken), so no
// partial record can later be read as a commit. A torn last line left by a
// crash is ignored and cut off on Open.
//
// Group commit: a commit record is written under mu, in CSN order, but the
// fsync that makes it durable runs without mu, and one fsync covers every
// record written before it. A transaction is marked Committed (for SSI and
// write-conflict checks) as soon as its record is written, since the
// decision is final, but it becomes visible only when lastCSN reaches its
// CSN, and lastCSN only advances over records that are durable. Every
// snapshot is at most lastCSN, so no reader can see a commit that a crash
// could still undo, and readers never wait on an fsync.
type Manager struct {
	mu       sync.Mutex
	cond     *sync.Cond // on mu: a group fsync finished
	nextID   TxnID
	reserved TxnID  // IDs below this are reserved in the log
	lastCSN  CSN    // highest visible CSN: every commit up to it is durable
	nextCSN  CSN    // highest CSN handed out (>= lastCSN)
	applied  uint64 // highest apply index in a commit record
	status   map[TxnID]status
	active   map[*Txn]bool
	// committed transactions still needed for SSI: some active transaction
	// overlaps them.
	recent  []*Txn
	readers map[string]map[*Txn]bool // table -> txns that read it
	writers map[string]map[*Txn]bool // table -> txns that wrote it

	log     vfs.File // nil once closed
	logSize int64    // bytes of complete records
	broken  error    // set when a log write failed; refuses Begin/Commit

	// Group commit state.
	synced  int64           // log bytes known durable
	syncing bool            // an fsync is running without mu
	pending []pendingCommit // written, not yet durable, in CSN order
	syncs   uint64          // completed group fsyncs

	tel                    *telemetry.Bus // optional observer
	begun, commits, aborts uint64
}

// SetTelemetry attaches an event bus for TxnBegin/TxnCommit/TxnAbort.
func (m *Manager) SetTelemetry(b *telemetry.Bus) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tel = b
}

// Stats are counters since Open, for observers.
type Stats struct {
	Active    int    `json:"active"`
	LastCSN   CSN    `json:"lastCSN"`
	Begun     uint64 `json:"begun"`
	Committed uint64 `json:"committed"`
	Aborted   uint64 `json:"aborted"`
	Syncs     uint64 `json:"syncs"`
	// Broken is why the manager refuses all work (a failed write or fsync,
	// see Stop), or "" while it runs.
	Broken string `json:"broken,omitempty"`
}

// Stats reports the manager's counters.
func (m *Manager) Stats() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := Stats{Active: len(m.active), LastCSN: m.lastCSN, Begun: m.begun,
		Committed: m.commits, Aborted: m.aborts, Syncs: m.syncs}
	if m.broken != nil {
		st.Broken = m.broken.Error()
	}
	return st
}

// syncHook, if set (tests only), runs before each group fsync, without mu.
var syncHook func()

type pendingCommit struct {
	csn      CSN
	end      int64 // log size once its record is written
	applyIdx uint64
}

const reserveBlock = 1024

// Open loads (or creates) the status log at path.
func Open(path string) (*Manager, error) { return OpenFS(vfs.OS, path) }

// OpenFS is Open with the log written through fs (tests inject failures
// with vfs.FaultFS). Loading reads the file directly: FaultFS keeps real
// files current.
func OpenFS(fs vfs.FS, path string) (*Manager, error) {
	m := &Manager{
		nextID:  1,
		status:  map[TxnID]status{},
		active:  map[*Txn]bool{},
		readers: map[string]map[*Txn]bool{},
		writers: map[string]map[*Txn]bool{},
	}
	if err := m.load(path); err != nil {
		return nil, err
	}
	f, err := vfs.Or(fs).OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	// Cut off a torn last record so the next append starts on a new line.
	if err := f.Truncate(m.logSize); err != nil {
		f.Close()
		return nil, err
	}
	m.log = f
	m.cond = sync.NewCond(&m.mu)
	m.synced = m.logSize
	m.nextCSN = m.lastCSN
	m.nextID = m.reserved
	if m.nextID == 0 {
		m.nextID = 1
	}
	return m, nil
}

func (m *Manager) load(path string) error {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	// Only bytes up to the last newline are complete records; anything
	// after it is a record torn by a crash and was never acknowledged.
	end := strings.LastIndexByte(string(data), '\n') + 1
	m.logSize = int64(end)
	for i, text := range strings.Split(string(data[:end]), "\n") {
		fields := strings.Fields(text)
		if len(fields) == 0 {
			continue
		}
		bad := fmt.Errorf("transaction: corrupt status log %s line %d: %q", path, i+1, text)
		nums := make([]uint64, len(fields)-1)
		for j, f := range fields[1:] {
			if nums[j], err = strconv.ParseUint(f, 10, 64); err != nil {
				return bad
			}
		}
		switch {
		case (len(fields) == 3 || len(fields) == 4) && fields[0] == "c":
			id, csn := TxnID(nums[0]), CSN(nums[1])
			if len(fields) == 4 && nums[2] > m.applied {
				m.applied = nums[2]
			}
			m.status[id] = status{Committed, csn}
			if csn > m.lastCSN {
				m.lastCSN = csn
			}
			if id >= m.reserved {
				m.reserved = id + 1
			}
		case len(fields) == 2 && fields[0] == "r":
			if TxnID(nums[0]) > m.reserved {
				m.reserved = TxnID(nums[0])
			}
		default:
			return bad
		}
	}
	return nil
}

// appendRecord writes one log record. On failure it truncates the log back
// to the last complete record and marks the manager broken, so a partial
// record can never be read back. Caller holds m.mu.
func (m *Manager) appendRecord(rec string) error {
	if m.broken != nil {
		return m.broken
	}
	if m.log == nil {
		return fmt.Errorf("%w: closed", ErrLogUnavailable)
	}
	n, err := m.log.Write([]byte(rec))
	if err == nil && n != len(rec) {
		err = fmt.Errorf("short write (%d of %d bytes)", n, len(rec))
	}
	if err != nil {
		m.log.Truncate(m.logSize) // best effort; broken stays set regardless
		m.fail(fmt.Errorf("%w: %v", ErrLogUnavailable, err))
		return m.broken
	}
	m.logSize += int64(n)
	return nil
}

// Close closes the status log.
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.log == nil {
		return nil
	}
	for m.syncing {
		m.cond.Wait()
	}
	// Committers may still be waiting for a group fsync. This sync covers
	// every record written so far, so publish them as a group sync would;
	// the broadcast lets them return success instead of finding no log.
	err := m.log.Sync()
	if err == nil {
		m.synced = m.logSize
		m.publish(m.synced)
	} else if m.broken == nil {
		m.fail(fmt.Errorf("%w: sync: %v", ErrLogUnavailable, err))
	}
	if cerr := m.log.Close(); err == nil {
		err = cerr
	}
	m.log = nil
	m.cond.Broadcast()
	return err
}

// fail poisons the manager after a log write or fsync failed. The outcome
// of every commit whose record is not known durable is now unknown (after
// a crash the record may or may not be there), so they are all published:
// lastCSN keeps covering every commit decided in memory, and nobody waiting
// for visibility (WaitRetry) waits forever. The manager then refuses all
// further work, and the next Open reads the log as it is. Caller holds mu.
func (m *Manager) fail(err error) {
	if m.broken == nil {
		m.broken = err
	}
	m.publish(math.MaxInt64)
	m.cond.Broadcast()
}

// Stop poisons the manager because a write or fsync of another durable
// file failed (a table file, the write-ahead log): from now on nothing can
// begin or commit, exactly as if the status log itself had failed. What the
// failed write held may or may not reach the disk, so only a restart, which
// runs recovery from what is really there, can go on safely. A commit
// waiting for its group fsync returns an error (its outcome is unknown).
func (m *Manager) Stop(cause error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fail(fmt.Errorf("%w: %w", ErrStopped, cause))
}

// MaxRetryWait caps how long WaitRetry waits for a conflicting transaction
// that is still open (an idle session's BEGIN may never finish).
const MaxRetryWait = 2 * time.Second

// WaitRetry blocks until a retry of t, which failed with ErrSerialization,
// can see the outcome of the transaction it conflicted with: that one has
// committed and become visible (lastCSN reached it) or aborted. It also
// returns when the manager cannot make progress or after MaxRetryWait.
//
// Retrying sooner is futile: the new snapshot would be the same, so the
// retry fails the same way, and under group commit an immediate retry loop
// burns all its attempts within one fsync. t has already aborted and holds
// nothing, so waiting cannot deadlock.
func (m *Manager) WaitRetry(t *Txn) {
	m.mu.Lock()
	defer m.mu.Unlock()
	deadline := time.Now().Add(MaxRetryWait)
	timer := time.AfterFunc(MaxRetryWait, func() {
		m.mu.Lock()
		m.cond.Broadcast()
		m.mu.Unlock()
	})
	defer timer.Stop()
	for m.broken == nil && m.log != nil && time.Now().Before(deadline) {
		target := t.retryAfter
		pending := false
		for _, id := range t.waitFor {
			st, ok := m.status[id]
			if ok && st.state == Active {
				pending = true
			} else if ok && st.state == Committed && st.csn > target {
				target = st.csn
			}
		}
		if !pending && m.lastCSN >= target {
			return
		}
		m.cond.Wait()
	}
}

// Begin starts a transaction whose snapshot is everything committed so far.
// It fails if the status log is closed or broken.
func (m *Manager) Begin() (*Txn, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.broken != nil {
		return nil, m.broken
	}
	if m.log == nil {
		return nil, fmt.Errorf("%w: closed", ErrLogUnavailable)
	}
	if m.nextID >= m.reserved {
		// Reserve a block of IDs before handing any out, so that after a
		// restart no ID that may appear in a row is issued again. If the
		// reservation cannot be logged, no ID from the block is used.
		next := m.nextID + reserveBlock
		if err := m.appendRecord(fmt.Sprintf("r %d\n", next)); err != nil {
			return nil, err
		}
		// The reservation must be durable before any ID from the block can
		// reach a row: after a power loss a reused ID would make an aborted
		// version look like the new transaction's own write.
		if err := m.log.Sync(); err != nil {
			m.fail(fmt.Errorf("%w: sync: %v", ErrLogUnavailable, err))
			return nil, m.broken
		}
		m.reserved = next
	}
	t := &Txn{
		id: m.nextID, m: m,
		in: map[*Txn]bool{}, out: map[*Txn]bool{},
		reads: map[string]bool{}, wrote: map[string]bool{},
	}
	t.snap = Snapshot{csn: m.lastCSN, self: t.id}
	m.nextID++
	m.status[t.id] = status{state: Active}
	m.active[t] = true
	m.begun++
	m.tel.Emit(telemetry.TxnBegin, 0, int64(t.id))
	return t, nil
}

// AppliedIndex is the highest replicated-log index recorded by a committed
// transaction (see Txn.SetApplyIndex), 0 if none.
func (m *Manager) AppliedIndex() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.applied
}

// LastCSN is the CSN of the most recent commit.
func (m *Manager) LastCSN() CSN {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lastCSN
}

// Latest is a read-only snapshot of everything committed so far.
func (m *Manager) Latest() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return Snapshot{csn: m.lastCSN, self: noTxn}
}

// SnapshotAt is a read-only snapshot as of commit csn (for AS OF queries).
func (m *Manager) SnapshotAt(csn CSN) (Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if csn > m.lastCSN {
		return Snapshot{}, fmt.Errorf("transaction: AS OF %d is in the future (last commit is %d)", csn, m.lastCSN)
	}
	return Snapshot{csn: csn, self: noTxn}, nil
}

// committedBy reports whether id's effects are in a snapshot at csn.
// Caller holds m.mu.
func (m *Manager) committedBy(id TxnID, csn CSN) bool {
	if id == Frozen {
		return true
	}
	st, ok := m.status[id]
	return ok && st.state == Committed && st.csn <= csn
}

// Committed reports whether transaction id committed (Frozen counts as
// committed). Recovery uses it to tell winners from losers.
func (m *Manager) Committed(id TxnID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.status[id]
	return id == Frozen || (ok && st.state == Committed)
}

// Visible reports whether a version with the given xmin/xmax is visible in
// snapshot s: created by s's own transaction or by one committed in s, and
// not deleted by either.
func (m *Manager) Visible(s Snapshot, xmin, xmax TxnID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if xmin != s.self && !m.committedBy(xmin, s.csn) {
		return false
	}
	if xmax == Frozen { // 0: never deleted
		return true
	}
	return xmax != s.self && !m.committedBy(xmax, s.csn)
}

// Claim checks that t may stamp its ID as xmax on a version visible to it
// whose xmax is currently cur. It fails with ErrSerialization if a
// concurrent transaction already deleted or updated the version and has
// not aborted (first-updater-wins). The caller must hold the latch that
// protects the version between Claim and writing xmax.
func (m *Manager) Claim(t *Txn, cur TxnID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t.state != Active {
		return ErrNotActive
	}
	if cur == Frozen || cur == t.id {
		return nil
	}
	if st, ok := m.status[cur]; ok && st.state == Aborted {
		return nil
	} else if !ok {
		return nil // unknown: never committed before a restart, so aborted
	} else if st.state == Committed {
		t.retryAfter = st.csn // visible to a retry once published
	} else {
		// Still active (typically flushing the WAL before its commit
		// record): a retry waits until it ends.
		t.waitFor = []TxnID{cur}
	}
	return fmt.Errorf("%w: row updated concurrently by transaction %d", ErrSerialization, cur)
}

// concurrent reports whether other's writes are not in t's snapshot: other
// is still active or committed after t started. Aborted transactions are
// never concurrent. Caller holds m.mu.
func concurrent(t, other *Txn) bool {
	switch other.state {
	case Active:
		return true
	case Committed:
		return other.csn > t.snap.csn
	}
	return false
}

// RecordRead notes that t read table and adds an edge t -rw-> W for every
// concurrent writer W of table (t cannot see W's writes).
func (m *Manager) RecordRead(t *Txn, table string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t.state != Active {
		return ErrNotActive
	}
	if !t.reads[table] {
		t.reads[table] = true
		addTo(m.readers, table, t)
	}
	for w := range m.writers[table] {
		if w != t && concurrent(t, w) {
			if err := m.addEdge(t, w, t); err != nil {
				return err
			}
		}
	}
	return nil
}

// RecordWrite notes that t wrote table and adds an edge R -rw-> t for every
// concurrent reader R of table (R's snapshot does not include t's write).
func (m *Manager) RecordWrite(t *Txn, table string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t.state != Active {
		return ErrNotActive
	}
	if !t.wrote[table] {
		t.wrote[table] = true
		addTo(m.writers, table, t)
	}
	for r := range m.readers[table] {
		// r read something t now overwrites; it matters only if t's write
		// is outside r's snapshot, i.e. r is active or committed after t
		// started.
		if r != t && r.state != Aborted && (r.state == Active || r.csn > t.snap.csn) {
			if err := m.addEdge(r, t, t); err != nil {
				return err
			}
		}
	}
	return nil
}

func addTo(idx map[string]map[*Txn]bool, table string, t *Txn) {
	if idx[table] == nil {
		idx[table] = map[*Txn]bool{}
	}
	idx[table][t] = true
}

// addEdge records from -rw-> to on behalf of caller. If the edge completes
// a dangerous structure (a pivot with a live incoming and a live outgoing
// edge), the caller is aborted. Caller holds m.mu.
func (m *Manager) addEdge(from, to, caller *Txn) error {
	from.out[to] = true
	to.in[from] = true
	if live(from.in) || hasOut(to) {
		// A retry should not overlap the members of this structure again:
		// it waits for them to finish (and for every commit decided so
		// far to become visible).
		caller.retryAfter = m.nextCSN
		caller.waitFor = partners(caller, from, to, from.in, to.out)
		m.abortLocked(caller)
		return fmt.Errorf("%w: read/write dependency cycle", ErrSerialization)
	}
	return nil
}

// partners lists the IDs of the transactions given (singly or as edge
// sets), other than self and aborted ones. Caller holds m.mu.
func partners(self *Txn, groups ...any) []TxnID {
	var out []TxnID
	add := func(t *Txn) {
		if t != self && t.state != Aborted {
			out = append(out, t.id)
		}
	}
	for _, g := range groups {
		switch g := g.(type) {
		case *Txn:
			add(g)
		case map[*Txn]bool:
			for t := range g {
				add(t)
			}
		}
	}
	return out
}

// hasOut reports whether t has a live out-edge, including one to a
// committed transaction that has since been pruned.
func hasOut(t *Txn) bool { return t.outToCommitted || live(t.out) }

// live reports whether any transaction in set has not aborted.
func live(set map[*Txn]bool) bool {
	for t := range set {
		if t.state != Aborted {
			return true
		}
	}
	return false
}

// Commit commits t and returns its CSN. If t is a pivot (it has both a live
// incoming and a live outgoing rw edge), it is aborted instead and the
// error wraps ErrSerialization. The commit point is the log record: if
// writing it fails, t is aborted.
func (m *Manager) Commit(t *Txn) (CSN, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t.state != Active {
		return 0, ErrNotActive
	}
	if live(t.in) && hasOut(t) {
		t.retryAfter = m.nextCSN
		t.waitFor = partners(t, t.in, t.out)
		m.abortLocked(t)
		return 0, fmt.Errorf("%w: read/write dependency cycle at commit", ErrSerialization)
	}
	csn := m.nextCSN + 1
	rec := fmt.Sprintf("c %d %d\n", t.id, csn)
	if t.applyIdx > 0 {
		rec = fmt.Sprintf("c %d %d %d\n", t.id, csn, t.applyIdx)
	}
	if err := m.appendRecord(rec); err != nil {
		m.abortLocked(t)
		return 0, fmt.Errorf("transaction: writing commit record: %w", err)
	}
	// The record is in the file, so the decision is final: t counts as
	// committed for conflict and SSI checks from now on. It stays invisible
	// (lastCSN < csn) until the record is durable.
	m.nextCSN = csn
	end := m.logSize
	m.pending = append(m.pending, pendingCommit{csn: csn, end: end, applyIdx: t.applyIdx})
	t.state, t.csn = Committed, csn
	m.status[t.id] = status{Committed, csn}
	delete(m.active, t)
	m.recent = append(m.recent, t)
	m.commits++
	m.tel.Emit(telemetry.TxnCommit, 0, int64(csn))

	for m.synced < end && m.broken == nil && m.log != nil {
		if m.syncing {
			m.cond.Wait() // the fsync in flight may cover our record
			continue
		}
		m.groupSync()
	}
	m.prune()
	if m.synced < end {
		// The sync failed: after a crash the record may or may not
		// survive, so the outcome is unknown and the log is poisoned.
		return csn, fmt.Errorf("transaction: commit of %d may not be durable: %w", t.id, m.broken)
	}
	return csn, nil
}

// groupSync fsyncs everything written to the log so far, without holding
// mu, then publishes the commits it made durable. Caller holds mu and no
// sync is running.
func (m *Manager) groupSync() {
	target, f := m.logSize, m.log
	m.syncing = true
	m.mu.Unlock()
	if syncHook != nil {
		syncHook()
	}
	err := f.Sync()
	m.mu.Lock()
	m.syncing = false
	defer m.cond.Broadcast()
	if err != nil {
		m.fail(fmt.Errorf("%w: sync: %v", ErrLogUnavailable, err))
		return
	}
	m.synced = target
	m.syncs++
	m.publish(target)
}

// publish makes visible, in CSN order, the pending commits whose records
// end within the first upto log bytes. Caller holds mu.
func (m *Manager) publish(upto int64) {
	i := 0
	for ; i < len(m.pending) && m.pending[i].end <= upto; i++ {
		p := m.pending[i]
		m.lastCSN = p.csn
		if p.applyIdx > m.applied {
			m.applied = p.applyIdx
		}
	}
	m.pending = append(m.pending[:0], m.pending[i:]...)
}

// Syncs counts completed group fsyncs of commit records.
func (m *Manager) Syncs() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.syncs
}

// Abort aborts t. Its versions become invisible and its xmax stamps are
// ignored; nothing needs undoing.
func (m *Manager) Abort(t *Txn) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if t.state != Active {
		return ErrNotActive
	}
	m.abortLocked(t)
	return nil
}

func (m *Manager) abortLocked(t *Txn) {
	m.aborts++
	m.tel.Emit(telemetry.TxnAbort, 0, int64(t.id))
	t.state = Aborted
	m.status[t.id] = status{state: Aborted}
	delete(m.active, t)
	m.forget(t)
	m.prune()
	m.cond.Broadcast() // WaitRetry may wait for t to end
}

// prune forgets committed transactions that no active transaction overlaps:
// once every active snapshot includes T, no new rw edge can involve T. A
// commit that is not yet visible (csn > lastCSN) is never forgotten: the
// next transaction to begin will not see it, so it overlaps that one.
func (m *Manager) prune() {
	oldest := m.lastCSN
	for a := range m.active {
		if a.snap.csn < oldest {
			oldest = a.snap.csn
		}
	}
	kept := m.recent[:0]
	for _, t := range m.recent {
		if t.csn > oldest {
			kept = append(kept, t)
		} else {
			m.forget(t)
		}
	}
	m.recent = kept
}

// forget removes t from the SSI indexes and from its partners' edge sets.
// For a committed t, each partner with an edge into t keeps the fact that
// it has an out-edge to a committed transaction.
func (m *Manager) forget(t *Txn) {
	for tb := range t.reads {
		delete(m.readers[tb], t)
	}
	for tb := range t.wrote {
		delete(m.writers[tb], t)
	}
	for o := range t.in {
		delete(o.out, t)
		if t.state == Committed {
			o.outToCommitted = true
		}
	}
	for o := range t.out {
		delete(o.in, t)
	}
}

// NumActive counts transactions that have neither committed nor aborted.
func (m *Manager) NumActive() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.active)
}
