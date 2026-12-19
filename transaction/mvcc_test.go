package transaction

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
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
