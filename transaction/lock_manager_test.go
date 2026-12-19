package transaction

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/MinseongKim-dev/ms_db/storage"
)

func newMgr(t *testing.T) *Manager {
	t.Helper()
	m := NewManager(&Options{DetectInterval: 20 * time.Millisecond})
	t.Cleanup(m.Close)
	return m
}

// lockAsync requests a lock in a goroutine and reports the result.
func lockAsync(m *Manager, tx *Txn, r Resource, mode Mode) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- m.Lock(tx, r, mode) }()
	return ch
}

func expectBlocked(t *testing.T, ch <-chan error, what string) {
	t.Helper()
	select {
	case err := <-ch:
		t.Fatalf("%s: returned %v, want it to block", what, err)
	case <-time.After(100 * time.Millisecond):
	}
}

func expectResult(t *testing.T, ch <-chan error, want error, what string) {
	t.Helper()
	select {
	case err := <-ch:
		if !errors.Is(err, want) && !(want == nil && err == nil) {
			t.Fatalf("%s: got %v, want %v", what, err, want)
		}
	case <-time.After(time.Second):
		t.Fatalf("%s: still blocked after 1s", what)
	}
}

var tableA = TableResource("a")

func TestLockCompatibility(t *testing.T) {
	// compatible[held][requested], the standard multi-granularity matrix.
	compatible := map[Mode]map[Mode]bool{
		IS:  {IS: true, IX: true, S: true, SIX: true, X: false},
		IX:  {IS: true, IX: true, S: false, SIX: false, X: false},
		S:   {IS: true, IX: false, S: true, SIX: false, X: false},
		SIX: {IS: true, IX: false, S: false, SIX: false, X: false},
		X:   {IS: false, IX: false, S: false, SIX: false, X: false},
	}
	for held, row := range compatible {
		for req, ok := range row {
			m := newMgr(t)
			t1, t2 := m.Begin(), m.Begin()
			if err := m.Lock(t1, tableA, held); err != nil {
				t.Fatal(err)
			}
			ch := lockAsync(m, t2, tableA, req)
			if ok {
				expectResult(t, ch, nil, held.String()+" then "+req.String())
			} else {
				expectBlocked(t, ch, held.String()+" then "+req.String())
				if err := m.Commit(t1); err != nil {
					t.Fatal(err)
				}
				expectResult(t, ch, nil, req.String()+" after release")
			}
			m.Commit(t2)
		}
	}
}

func TestLockUpgrade(t *testing.T) {
	m := newMgr(t)
	t1, t2 := m.Begin(), m.Begin()
	row := RowResource("a", storage.RID{Page: 1, Slot: 2})

	// Sole holder upgrades immediately; re-requesting a weaker mode is a no-op.
	if err := m.Lock(t1, row, S); err != nil {
		t.Fatal(err)
	}
	if err := m.Lock(t1, row, X); err != nil {
		t.Fatal(err)
	}
	if err := m.Lock(t1, row, S); err != nil {
		t.Fatal(err)
	}
	if got := t1.HeldMode(row); got != X {
		t.Fatalf("held mode after S, X, S = %v, want X", got)
	}
	// S + IX on a table combine to SIX.
	if err := m.Lock(t1, tableA, S); err != nil {
		t.Fatal(err)
	}
	if err := m.Lock(t1, tableA, IX); err != nil {
		t.Fatal(err)
	}
	if got := t1.HeldMode(tableA); got != SIX {
		t.Fatalf("S then IX = %v, want SIX", got)
	}
	m.Commit(t1)

	// An upgrade waits while another transaction shares the resource.
	if err := m.Lock(t1, tableA, S); !errors.Is(err, ErrNotActive) {
		t.Fatalf("lock after commit: %v, want ErrNotActive", err)
	}
	t3 := m.Begin()
	m.Lock(t2, row, S)
	m.Lock(t3, row, S)
	ch := lockAsync(m, t2, row, X)
	expectBlocked(t, ch, "upgrade with another S holder")
	m.Commit(t3)
	expectResult(t, ch, nil, "upgrade after other holder left")
	m.Commit(t2)
}

// Strict 2PL: nothing is released before commit or abort, and both release
// everything.
func TestStrictRelease(t *testing.T) {
	m := newMgr(t)
	t1, t2 := m.Begin(), m.Begin()
	m.Lock(t1, tableA, X)
	ch := lockAsync(m, t2, tableA, S)
	expectBlocked(t, ch, "S while X held")
	if err := m.Abort(t1); err != nil {
		t.Fatal(err)
	}
	expectResult(t, ch, nil, "S after abort")
	if t1.State() != Aborted {
		t.Fatalf("state = %v, want Aborted", t1.State())
	}
	m.Commit(t2)
}

func TestCommitAndAbortHooks(t *testing.T) {
	m := newMgr(t)
	var log []string
	t1 := m.Begin()
	t1.OnAbort(func() error { log = append(log, "undo1"); return nil })
	t1.OnAbort(func() error { log = append(log, "undo2"); return nil })
	t1.OnCommit(func() error { log = append(log, "commit"); return nil })
	m.Abort(t1)
	t2 := m.Begin()
	t2.OnAbort(func() error { log = append(log, "never"); return nil })
	t2.OnCommit(func() error { log = append(log, "apply"); return nil })
	m.Commit(t2)
	// Undo runs newest first; commit hooks run only on commit.
	if got := len(log); got != 3 || log[0] != "undo2" || log[1] != "undo1" || log[2] != "apply" {
		t.Fatalf("hooks ran as %v", log)
	}
}

func TestDeadlockTwoCycleAbortsYoungest(t *testing.T) {
	m := newMgr(t)
	t1, t2 := m.Begin(), m.Begin()
	ra, rb := TableResource("a"), TableResource("b")
	m.Lock(t1, ra, X)
	m.Lock(t2, rb, X)
	c1 := lockAsync(m, t1, rb, X)
	c2 := lockAsync(m, t2, ra, X)

	start := time.Now()
	expectResult(t, c2, ErrDeadlock, "t2 (largest id on cycle)")
	if d := time.Since(start); d > time.Second {
		t.Fatalf("deadlock resolved after %v", d)
	}
	expectBlocked(t, c1, "t1 while victim still holds b")
	m.Abort(t2)
	expectResult(t, c1, nil, "t1 after victim aborted")
	m.Commit(t1)
}

// t1 → t2 → t3 → t1 is a cycle; t4 has the largest id but only waits on
// the cycle, so it must not be chosen.
func TestDeadlockVictimIsOnCycle(t *testing.T) {
	m := newMgr(t)
	t1, t2, t3, t4 := m.Begin(), m.Begin(), m.Begin(), m.Begin()
	r1, r2, r3 := TableResource("r1"), TableResource("r2"), TableResource("r3")
	m.Lock(t1, r1, X)
	m.Lock(t2, r2, X)
	m.Lock(t3, r3, X)
	c4 := lockAsync(m, t4, r1, X)
	time.Sleep(30 * time.Millisecond)
	c1 := lockAsync(m, t1, r2, X)
	c2 := lockAsync(m, t2, r3, X)
	c3 := lockAsync(m, t3, r1, X)

	expectResult(t, c3, ErrDeadlock, "t3 (largest id on cycle)")
	m.Abort(t3)
	expectResult(t, c2, nil, "t2 after t3 aborted")
	m.Commit(t2)
	expectResult(t, c1, nil, "t1 after t2 committed")
	if t4.State() != Active {
		t.Fatalf("t4 (not on cycle) state = %v", t4.State())
	}
	m.Commit(t1)
	expectResult(t, c4, nil, "t4 after t1 committed")
	m.Commit(t4)
}

func TestNoCycleNoAbort(t *testing.T) {
	m := newMgr(t)
	// A wait chain t2 → t1 and t3 → t2 with no cycle.
	t1, t2, t3 := m.Begin(), m.Begin(), m.Begin()
	ra, rb := TableResource("a"), TableResource("b")
	m.Lock(t1, ra, X)
	m.Lock(t2, rb, X)
	c2 := lockAsync(m, t2, ra, S)
	c3 := lockAsync(m, t3, rb, S)
	time.Sleep(300 * time.Millisecond) // many detector rounds
	for _, tx := range []*Txn{t1, t2, t3} {
		if tx.State() != Active {
			t.Fatalf("txn %d aborted without a cycle", tx.ID())
		}
	}
	m.Commit(t1)
	expectResult(t, c2, nil, "t2")
	m.Commit(t2)
	expectResult(t, c3, nil, "t3")
	m.Commit(t3)
}

// Many goroutines hammer a few resources; run with -race. Every lock call
// either succeeds or is a deadlock victim, and the manager ends empty.
func TestLockStress(t *testing.T) {
	m := newMgr(t)
	res := []Resource{TableResource("a"), TableResource("b"), TableResource("c")}
	modes := []Mode{IS, IX, S, SIX, X}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				tx := m.Begin()
				ok := true
				for j := 0; j < 3 && ok; j++ {
					r := res[(g+i+j)%len(res)]
					if err := m.Lock(tx, r, modes[(g*7+i+j)%len(modes)]); err != nil {
						if !errors.Is(err, ErrDeadlock) {
							t.Errorf("lock: %v", err)
						}
						ok = false
					}
				}
				if ok {
					m.Commit(tx)
				} else {
					m.Abort(tx)
				}
			}
		}(g)
	}
	wg.Wait()
	if n := m.NumLocked(); n != 0 {
		t.Fatalf("%d resources still locked after every txn ended", n)
	}
}

// A pending upgrade has priority over newcomers. t1 and t2 hold S; t1 waits
// for SIX. Without upgrade priority a new S request from t3 is compatible
// with both holders and is granted, so a stream of readers starves t1
// forever (the livelock first seen in execution's TestNoLostUpdates).
func TestUpgradeHasPriorityOverNewcomers(t *testing.T) {
	m := newMgr(t)
	t1, t2, t3 := m.Begin(), m.Begin(), m.Begin()
	m.Lock(t1, tableA, S)
	m.Lock(t2, tableA, S)
	up := lockAsync(m, t1, tableA, SIX)
	expectBlocked(t, up, "t1 S→SIX while t2 holds S")

	c3 := lockAsync(m, t3, tableA, S)
	expectBlocked(t, c3, "newcomer S behind a pending upgrade")
	if t3.State() != Active {
		t.Fatal("waiting behind an upgrader is not a deadlock")
	}

	m.Commit(t2)
	expectResult(t, up, nil, "upgrade once t2 left")
	expectBlocked(t, c3, "newcomer S while t1 holds SIX")
	m.Commit(t1)
	expectResult(t, c3, nil, "newcomer after t1 committed")
	m.Commit(t3)
}

// The upgrade-priority wait is an edge in the wait-for graph. t1 waits on
// holder t2 to upgrade a; t3 waits on upgrader t1 for S on a; t2 waits on
// t3 for b. The cycle t1 → t2 → t3 → t1 exists only through the upgrader
// edge (without upgrade priority t3's S would have been granted), and the
// detector must see it and abort t3, the largest ID on it.
func TestDeadlockThroughUpgradePriority(t *testing.T) {
	m := newMgr(t)
	t1, t2, t3 := m.Begin(), m.Begin(), m.Begin()
	rb := TableResource("b")
	m.Lock(t1, tableA, S)
	m.Lock(t2, tableA, S)
	m.Lock(t3, rb, X)
	up := lockAsync(m, t1, tableA, SIX) // t1 → t2 (holder)
	time.Sleep(30 * time.Millisecond)
	c3 := lockAsync(m, t3, tableA, S) // t3 → t1 (upgrader)
	time.Sleep(30 * time.Millisecond)
	c2 := lockAsync(m, t2, rb, S) // t2 → t3 (holder)

	expectResult(t, c3, ErrDeadlock, "t3 (largest id on cycle)")
	m.Abort(t3)
	expectResult(t, c2, nil, "t2 after t3 aborted")
	m.Commit(t2)
	expectResult(t, up, nil, "t1 upgrade after t2 committed")
	m.Commit(t1)
}

// A failing commit action does not undo the commit: the error says so, so
// a caller knows not to retry work that already took effect.
func TestCommitActionFailureIsPostCommit(t *testing.T) {
	m := newMgr(t)
	t1 := m.Begin()
	m.Lock(t1, tableA, X)
	t1.OnCommit(func() error { return errors.New("disk full") })
	err := m.Commit(t1)
	if !errors.Is(err, ErrPostCommit) {
		t.Fatalf("commit err = %v, want ErrPostCommit", err)
	}
	if t1.State() != Committed || m.NumLocked() != 0 {
		t.Fatalf("state %v, %d locked; want Committed and released", t1.State(), m.NumLocked())
	}
}
