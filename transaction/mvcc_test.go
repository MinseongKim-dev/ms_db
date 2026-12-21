package transaction

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func openMgr(t *testing.T) (*Manager, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "TXNLOG")
	m, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close() })
	return m, path
}

func begin(t *testing.T, m *Manager) *Txn {
	t.Helper()
	tx, err := m.Begin()
	if err != nil {
		t.Fatal(err)
	}
	return tx
}

func mustCommit(t *testing.T, m *Manager, tx *Txn) CSN {
	t.Helper()
	csn, err := m.Commit(tx)
	if err != nil {
		t.Fatalf("commit txn %d: %v", tx.ID(), err)
	}
	return csn
}

func TestVisibility(t *testing.T) {
	m, _ := openMgr(t)
	committed := begin(t, m)
	mustCommit(t, m, committed)
	aborted := begin(t, m)
	m.Abort(aborted)

	reader := begin(t, m) // snapshot taken here
	active := begin(t, m)
	later := begin(t, m)
	mustCommit(t, m, later) // committed after reader's snapshot

	s := reader.Snapshot()
	cases := []struct {
		name       string
		xmin, xmax TxnID
		want       bool
	}{
		{"frozen", Frozen, 0, true},
		{"committed creator", committed.ID(), 0, true},
		{"aborted creator", aborted.ID(), 0, false},
		{"active creator", active.ID(), 0, false},
		{"creator committed after snapshot", later.ID(), 0, false},
		{"own insert", reader.ID(), 0, true},
		{"deleted by committed before snapshot", committed.ID(), committed.ID(), false},
		{"deleted by aborted", committed.ID(), aborted.ID(), true},
		{"deleted by active other", committed.ID(), active.ID(), true},
		{"deleted after snapshot", committed.ID(), later.ID(), true},
		{"deleted by self", committed.ID(), reader.ID(), false},
		{"own insert then own delete", reader.ID(), reader.ID(), false},
	}
	for _, c := range cases {
		if got := m.Visible(s, c.xmin, c.xmax); got != c.want {
			t.Errorf("%s: Visible = %v, want %v", c.name, got, c.want)
		}
	}
	// The latest snapshot sees every committed version and nothing else.
	l := m.Latest()
	if !m.Visible(l, later.ID(), 0) || m.Visible(l, active.ID(), 0) || m.Visible(l, committed.ID(), later.ID()) {
		t.Error("Latest snapshot visibility wrong")
	}
}

// Updating a version that a concurrent transaction already updated is a
// write-write conflict: the second updater fails (first-updater-wins).
func TestWriteWriteConflict(t *testing.T) {
	m, _ := openMgr(t)
	t1, t2 := begin(t, m), begin(t, m)

	if err := m.Claim(t1, 0); err != nil { // version nobody has deleted
		t.Fatal(err)
	}
	if err := m.Claim(t2, t1.ID()); !errors.Is(err, ErrSerialization) {
		t.Fatalf("claim over active updater: %v, want ErrSerialization", err)
	}
	m.Abort(t2)

	// Once the first updater aborts, its xmax no longer counts.
	t3 := begin(t, m)
	m.Abort(t1)
	if err := m.Claim(t3, t1.ID()); err != nil {
		t.Fatalf("claim over aborted updater: %v", err)
	}
	mustCommit(t, m, t3)

	// A version deleted by a txn that committed after my snapshot: conflict.
	t4 := begin(t, m)
	t5 := begin(t, m)
	mustCommit(t, m, t5)
	if err := m.Claim(t4, t5.ID()); !errors.Is(err, ErrSerialization) {
		t.Fatalf("claim over later-committed updater: %v, want ErrSerialization", err)
	}
}

// Classic write skew: both read the same data, each writes based on it.
// Snapshot isolation commits both; SSI must abort one of them.
func TestSSIPreventsWriteSkew(t *testing.T) {
	m, _ := openMgr(t)
	t1, t2 := begin(t, m), begin(t, m)
	step := func(err error) error {
		if err != nil && !errors.Is(err, ErrSerialization) {
			t.Fatalf("unexpected error: %v", err)
		}
		return err
	}
	var failed []*Txn
	for _, op := range []struct {
		tx    *Txn
		write bool
	}{{t1, false}, {t2, false}, {t1, true}, {t2, true}} {
		var err error
		if op.write {
			err = m.RecordWrite(op.tx, "doctors")
		} else {
			err = m.RecordRead(op.tx, "doctors")
		}
		if step(err) != nil {
			failed = append(failed, op.tx)
			m.Abort(op.tx)
		}
	}
	committed := 0
	for _, tx := range []*Txn{t1, t2} {
		if tx.State() != Active {
			continue
		}
		if _, err := m.Commit(tx); step(err) == nil {
			committed++
		}
	}
	if committed != 1 {
		t.Fatalf("%d of 2 write-skew transactions committed, want exactly 1", committed)
	}
}

// Transactions touching unrelated tables, or only reading, never abort.
func TestSSINoFalseAbortOnDisjointWork(t *testing.T) {
	m, _ := openMgr(t)
	t1, t2, t3 := begin(t, m), begin(t, m), begin(t, m)
	for _, err := range []error{
		m.RecordRead(t1, "a"), m.RecordWrite(t1, "a"),
		m.RecordRead(t2, "b"), m.RecordWrite(t2, "b"),
		m.RecordRead(t3, "a"), m.RecordRead(t3, "b"),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	mustCommit(t, m, t1)
	mustCommit(t, m, t2)
	mustCommit(t, m, t3)
}

// A conflict with a transaction that committed before mine started is no
// conflict: its writes are simply in my snapshot.
func TestSSIIgnoresNonConcurrent(t *testing.T) {
	m, _ := openMgr(t)
	w := begin(t, m)
	m.RecordWrite(w, "x")
	mustCommit(t, m, w)
	r := begin(t, m)
	if err := m.RecordRead(r, "x"); err != nil {
		t.Fatal(err)
	}
	if err := m.RecordWrite(r, "x"); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, m, r)
}

func TestSnapshotAt(t *testing.T) {
	m, _ := openMgr(t)
	a := begin(t, m)
	csnA := mustCommit(t, m, a)
	b := begin(t, m)
	mustCommit(t, m, b)

	s, err := m.SnapshotAt(csnA)
	if err != nil {
		t.Fatal(err)
	}
	if !m.Visible(s, a.ID(), 0) || m.Visible(s, b.ID(), 0) || !m.Visible(s, a.ID(), b.ID()) {
		t.Fatal("AS OF snapshot sees the wrong versions")
	}
	if _, err := m.SnapshotAt(m.LastCSN() + 1); err == nil {
		t.Fatal("snapshot in the future accepted")
	}
}

// Commit status survives reopening; transactions that never committed are
// aborted after reopen, and their IDs are never handed out again (a reused
// ID would make an aborted version look committed).
func TestStatusPersistsAcrossReopen(t *testing.T) {
	m, path := openMgr(t)
	c := begin(t, m)
	csn := mustCommit(t, m, c)
	ab := begin(t, m)
	m.Abort(ab)
	open := begin(t, m) // never finished
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}

	m2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	l := m2.Latest()
	if !m2.Visible(l, c.ID(), 0) || m2.Visible(l, ab.ID(), 0) || m2.Visible(l, open.ID(), 0) {
		t.Fatal("status not restored")
	}
	if m2.LastCSN() != csn {
		t.Fatalf("LastCSN after reopen = %d, want %d", m2.LastCSN(), csn)
	}
	if n := begin(t, m2); n.ID() <= open.ID() {
		t.Fatalf("txn ID %d reused after reopen (previous max %d)", n.ID(), open.ID())
	}
}

func TestFinishTwice(t *testing.T) {
	m, _ := openMgr(t)
	tx := begin(t, m)
	mustCommit(t, m, tx)
	if _, err := m.Commit(tx); !errors.Is(err, ErrNotActive) {
		t.Fatalf("second commit: %v", err)
	}
	if err := m.Abort(tx); !errors.Is(err, ErrNotActive) {
		t.Fatalf("abort after commit: %v", err)
	}
	if err := m.RecordRead(tx, "a"); !errors.Is(err, ErrNotActive) {
		t.Fatalf("read after commit: %v", err)
	}
}

// Many goroutines running read/write transactions on a few tables under
// -race: every operation either succeeds or fails with ErrSerialization,
// and the manager forgets every finished transaction.
func TestManagerStress(t *testing.T) {
	m, _ := openMgr(t)
	tables := []string{"a", "b", "c"}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				tx, err := m.Begin()
				if err != nil {
					t.Error(err)
					return
				}
				for j := 0; j < 3 && err == nil; j++ {
					tb := tables[(g+i+j)%len(tables)]
					if (g+j)%2 == 0 {
						err = m.RecordRead(tx, tb)
					} else {
						err = m.RecordWrite(tx, tb)
					}
				}
				if err == nil {
					_, err = m.Commit(tx)
				} else {
					m.Abort(tx)
				}
				if err != nil && !errors.Is(err, ErrSerialization) {
					t.Errorf("unexpected: %v", err)
				}
			}
		}(g)
	}
	wg.Wait()
	if n := m.NumActive(); n != 0 {
		t.Fatalf("%d transactions still active", n)
	}
}

// A crash can leave a torn last record (no trailing newline) or stray blank
// lines. Open must still succeed, treat the torn record as never written
// (that transaction is aborted), and cut it off so later appends start on a
// fresh line.
func TestLogToleratesTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "TXNLOG")
	if err := os.WriteFile(path, []byte("r 1024\n\nc 5 1\nc 6"), 0o644); err != nil {
		t.Fatal(err)
	}
	m, err := Open(path)
	if err != nil {
		t.Fatalf("open with torn tail: %v", err)
	}
	l := m.Latest()
	if !m.Visible(l, 5, 0) || m.Visible(l, 6, 0) {
		t.Fatal("torn commit record counted, or intact one lost")
	}
	tx, err := m.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Commit(tx); err != nil {
		t.Fatal(err)
	}
	m.Close()

	m2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen after appending past a torn tail: %v", err)
	}
	defer m2.Close()
	if !m2.Visible(m2.Latest(), tx.ID(), 0) || m2.Visible(m2.Latest(), 6, 0) {
		t.Fatal("log garbled after torn tail was cut")
	}
}

// If the commit record cannot be written, the transaction is aborted and
// stays aborted after a restart: no half-written record may resurrect it.
func TestCommitRecordWriteFailure(t *testing.T) {
	m, path := openMgr(t)
	ok, _ := m.Begin()
	mustCommit(t, m, ok)
	bad, _ := m.Begin()
	m.log.Close() // every further write fails
	if _, err := m.Commit(bad); err == nil {
		t.Fatal("commit succeeded without a commit record")
	}
	if bad.State() != Aborted {
		t.Fatalf("state = %v, want Aborted", bad.State())
	}
	if _, err := m.Begin(); err == nil {
		t.Fatal("Begin succeeded on a manager whose log is broken")
	}

	m2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	if !m2.Visible(m2.Latest(), ok.ID(), 0) || m2.Visible(m2.Latest(), bad.ID(), 0) {
		t.Fatal("status after reopen does not match what callers were told")
	}
	if n, _ := m2.Begin(); n.ID() <= bad.ID() {
		t.Fatalf("ID %d reused", n.ID())
	}
}

// After Close nothing can begin or commit: a commit with no log record
// would be reported as durable and then lost.
func TestClosedManagerRefuses(t *testing.T) {
	m, _ := openMgr(t)
	tx, _ := m.Begin()
	m.Close()
	if _, err := m.Commit(tx); err == nil {
		t.Fatal("commit after Close succeeded")
	}
	if _, err := m.Begin(); err == nil {
		t.Fatal("Begin after Close succeeded")
	}
}

// Fekete's read-only anomaly. T1 reads chk and sav; T2 updates sav and
// commits; T0 starts (it sees T2's deposit); T1 updates chk and commits;
// T0 reads chk without T1's update. T0 < T1 < T2 < T0 is a cycle, so one
// of them must not commit. When T1 commits, T2 is pruned (every active
// snapshot includes it), and pruning must not forget that T1 has a
// rw-dependency out to a committed transaction.
func TestSSIReadOnlyAnomalySurvivesPruning(t *testing.T) {
	m, _ := openMgr(t)
	t1 := begin(t, m)
	m.RecordRead(t1, "chk")
	m.RecordRead(t1, "sav")
	t2 := begin(t, m)
	if err := m.RecordWrite(t2, "sav"); err != nil { // T1 -rw-> T2
		t.Fatal(err)
	}
	mustCommit(t, m, t2)
	t0 := begin(t, m) // snapshot includes T2
	if err := m.RecordWrite(t1, "chk"); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, m, t1)           // prunes T2
	err := m.RecordRead(t0, "chk") // T0 -rw-> T1, and T1 -rw-> T2 (committed)
	if err == nil {
		_, err = m.Commit(t0)
	}
	if !errors.Is(err, ErrSerialization) {
		t.Fatalf("read-only anomaly committed (err=%v): T0 < T1 < T2 < T0", err)
	}
}

// The apply index travels in the commit record: only committed
// transactions advance it, and it survives a restart.
func TestApplyIndexInCommitRecord(t *testing.T) {
	m, path := openMgr(t)
	a := begin(t, m)
	a.SetApplyIndex(5)
	mustCommit(t, m, a)
	b := begin(t, m)
	b.SetApplyIndex(9)
	m.Abort(b) // aborted: does not count
	if got := m.AppliedIndex(); got != 5 {
		t.Fatalf("AppliedIndex = %d, want 5", got)
	}
	m.Close()
	m2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	if got := m2.AppliedIndex(); got != 5 {
		t.Fatalf("after reopen AppliedIndex = %d, want 5", got)
	}
}

// TestGroupCommitVisibilityAndBatching holds the first group fsync open
// and checks the group-commit contract:
//   - a commit waiting for its fsync is not visible to anyone yet (a crash
//     at this point would lose it);
//   - it already counts as committed for write conflicts (the decision is
//     final);
//   - commits that arrive meanwhile are covered by one later fsync, and
//     all become visible in CSN order.
func TestGroupCommitVisibilityAndBatching(t *testing.T) {
	m, _ := openMgr(t)
	t.Cleanup(func() { m.Close() }) // runs after holdSync releases (LIFO)
	release, entered := holdSync(t)

	first, _ := m.Begin()
	victim, _ := m.Begin() // will try to supersede first's row
	done := make(chan CSN)
	go func() {
		csn, err := m.Commit(first)
		if err != nil {
			t.Error(err)
		}
		done <- csn
	}()
	<-entered // first's fsync is in flight
	if got := m.LastCSN(); got != 0 {
		t.Fatalf("lastCSN %d while the only commit is not durable", got)
	}
	if m.Visible(m.Latest(), first.ID(), 0) {
		t.Fatal("row of a not-yet-durable commit is visible")
	}
	if err := m.Claim(victim, first.ID()); !errors.Is(err, ErrSerialization) {
		t.Fatalf("Claim against a committing transaction: %v", err)
	}

	// Five more commits pile up behind the fsync in flight.
	const more = 5
	var wg sync.WaitGroup
	for i := 0; i < more; i++ {
		tx, _ := m.Begin()
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := m.Commit(tx); err != nil {
				t.Error(err)
			}
		}()
	}
	waitFor(t, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return len(m.pending) == 1+more
	})
	release() // this and later fsyncs run freely
	if csn := <-done; csn != 1 {
		t.Fatalf("first commit got CSN %d", csn)
	}
	wg.Wait()
	if got := m.LastCSN(); got != 1+more {
		t.Fatalf("lastCSN %d, want %d", got, 1+more)
	}
	if s := m.Syncs(); s != 2 {
		t.Fatalf("%d fsyncs for %d commits, want 2 (one in flight + one group)", s, 1+more)
	}
	if !m.Visible(m.Latest(), first.ID(), 0) {
		t.Fatal("durable commit not visible")
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for i := 0; i < 2000; i++ {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition never held")
}

// holdSync makes the next group fsync wait until release is called; entered
// receives once that fsync is in flight. Later fsyncs run freely, and the
// hold is released at cleanup even if the test fails first (so Close does
// not wait forever).
func holdSync(t *testing.T) (release func(), entered chan struct{}) {
	gate := make(chan struct{})
	entered = make(chan struct{}, 64)
	var once sync.Once
	release = func() { once.Do(func() { close(gate) }) }
	syncHook = func() {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-gate
	}
	t.Cleanup(func() { release(); syncHook = nil })
	return release, entered
}

// TestCommittingTxnNotPruned: while T's commit waits for its fsync, T is
// invisible, so a transaction that begins now overlaps T and must get the
// rw edge when it reads what T wrote, even if a prune (here triggered by
// another transaction's abort) runs in between with no other active
// transaction.
func TestCommittingTxnNotPruned(t *testing.T) {
	m, _ := openMgr(t)
	t.Cleanup(func() { m.Close() }) // runs after holdSync releases (LIFO)
	release, entered := holdSync(t)

	w, _ := m.Begin()
	if err := m.RecordWrite(w, "x"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error)
	go func() { _, err := m.Commit(w); done <- err }()
	<-entered

	other, _ := m.Begin()
	m.Abort(other) // prunes with no active transaction

	r, _ := m.Begin()
	if err := m.RecordRead(r, "x"); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	edge := r.out[w]
	m.mu.Unlock()
	if !edge {
		t.Fatal("reader of x has no rw edge to the committing writer of x")
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// TestWaitRetryWaitsForWinner: a transaction that lost a write conflict
// must not retry before the winner's outcome is visible: not while the
// winner's commit waits for its fsync, and not while the winner is still
// active (it returns once the winner aborts).
func TestWaitRetryWaitsForWinner(t *testing.T) {
	m, _ := openMgr(t)
	t.Cleanup(func() { m.Close() }) // after holdSync releases (LIFO)
	release, entered := holdSync(t)

	returned := func(loser *Txn) chan struct{} {
		c := make(chan struct{})
		go func() { m.WaitRetry(loser); close(c) }()
		return c
	}
	blocked := func(c chan struct{}) bool {
		select {
		case <-c:
			return false
		case <-time.After(100 * time.Millisecond):
			return true
		}
	}

	// Winner committed, waiting for its fsync.
	w, _ := m.Begin()
	loser, _ := m.Begin()
	go m.Commit(w)
	<-entered
	if err := m.Claim(loser, w.ID()); !errors.Is(err, ErrSerialization) {
		t.Fatalf("claim: %v", err)
	}
	m.Abort(loser)
	c := returned(loser)
	if !blocked(c) {
		t.Fatal("retry allowed while the winner's commit is invisible")
	}
	release()
	<-c
	retry, _ := m.Begin()
	if !m.Visible(retry.Snapshot(), w.ID(), 0) {
		t.Fatal("retry's snapshot misses the winner")
	}

	// Winner still active: wait until it ends.
	w2, _ := m.Begin()
	loser2, _ := m.Begin()
	if err := m.Claim(loser2, w2.ID()); !errors.Is(err, ErrSerialization) {
		t.Fatalf("claim: %v", err)
	}
	m.Abort(loser2)
	c = returned(loser2)
	if !blocked(c) {
		t.Fatal("retry allowed while the winner is still active")
	}
	m.Abort(w2)
	<-c
}

// TestFailPublishesAndWakes: when the log breaks on a path other than a
// group fsync (here a failed commit-record write), commits whose outcome
// is now unknown are still published and WaitRetry waiters are woken
// instead of waiting forever.
func TestFailPublishesAndWakes(t *testing.T) {
	m, _ := openMgr(t)
	t.Cleanup(func() { m.Close() })
	release, entered := holdSync(t)

	w, _ := m.Begin()
	loser, _ := m.Begin()
	other, _ := m.Begin()
	done := make(chan error, 1)
	go func() { _, err := m.Commit(w); done <- err }()
	<-entered
	m.Claim(loser, w.ID())
	m.Abort(loser)
	woke := make(chan struct{})
	go func() { m.WaitRetry(loser); close(woke) }()

	m.mu.Lock()
	m.log.Close() // the next write fails
	m.mu.Unlock()
	if _, err := m.Commit(other); !errors.Is(err, ErrLogUnavailable) {
		t.Fatalf("commit on a broken log: %v", err)
	}
	select {
	case <-woke:
	case <-time.After(time.Second): // well below MaxRetryWait
		t.Fatal("WaitRetry not woken when the log broke")
	}
	if got := m.LastCSN(); got != 1 {
		t.Fatalf("lastCSN %d: the commit with unknown outcome was not published", got)
	}
	release()
	if err := <-done; err == nil {
		t.Fatal("commit reported durable although its fsync could not run")
	}
}

// TestCloseDuringGroupCommit: Close while a commit waits behind a group
// fsync. Close's own sync covers the record, so the commit must succeed
// whichever of the two takes the lock first.
func TestCloseDuringGroupCommit(t *testing.T) {
	for i := 0; i < 30; i++ {
		m, _ := openMgr(t)
		release, entered := holdSync(t)
		first, _ := m.Begin()
		second, _ := m.Begin()
		go m.Commit(first)
		<-entered // first's fsync is in flight; second's record comes after it
		done := make(chan error, 1)
		go func() { _, err := m.Commit(second); done <- err }()
		waitFor(t, func() bool {
			m.mu.Lock()
			defer m.mu.Unlock()
			return len(m.pending) == 2
		})
		closed := make(chan error, 1)
		go func() { closed <- m.Close() }()
		release()
		if err := <-done; err != nil {
			t.Fatalf("iteration %d: commit failed across Close: %v", i, err)
		}
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		syncHook = nil
	}
}
