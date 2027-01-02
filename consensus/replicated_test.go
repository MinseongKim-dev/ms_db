package consensus

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type sqlCluster struct {
	t     *testing.T
	net   *Network
	base  string
	dirs  []string
	ps    []*MemoryPersister
	nodes []*Replicated
	boot  []Config
	opts  *ReplicatedOptions
}

func newSQLCluster(t *testing.T, n int) *sqlCluster {
	return newSQLClusterOpts(t, n, nil)
}

func newSQLClusterOpts(t *testing.T, n int, opts *ReplicatedOptions) *sqlCluster {
	base := t.TempDir()
	c := &sqlCluster{t: t, net: NewNetwork(), base: base, nodes: make([]*Replicated, n), ps: make([]*MemoryPersister, n), opts: opts}
	for i := 0; i < n; i++ {
		c.dirs = append(c.dirs, filepath.Join(base, fmt.Sprint("node", i)))
		c.boot = append(c.boot, Bootstrap(n))
		c.ps[i] = &MemoryPersister{}
		c.start(i)
		c.net.Connect(i, true)
	}
	t.Cleanup(func() {
		for _, r := range c.nodes {
			if r != nil {
				r.Close()
			}
		}
	})
	return c
}

func (c *sqlCluster) start(i int) {
	r, err := NewReplicatedNode(i, c.boot[i], c.net.End(i), c.ps[i], c.dirs[i], c.opts)
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[i] = r
	c.net.Attach(i, r.Raft())
}

func (c *sqlCluster) crash(i int) {
	c.nodes[i].Close()
	c.nodes[i] = nil
	c.ps[i] = c.ps[i].Copy()
}

// exec sends q to whichever node leads, retrying through elections.
func (c *sqlCluster) exec(q string) string {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	start := 0
	for time.Now().Before(deadline) {
		start++ // rotate, so a stale leader is not always asked first
		for k := range c.nodes {
			r := c.nodes[(start+k)%len(c.nodes)]
			if r == nil || !r.IsLeader() {
				continue
			}
			res, err := r.Exec(q)
			if errors.Is(err, ErrNotLeader) || errors.Is(err, ErrLostLeadership) || errors.Is(err, ErrTimeout) {
				break
			}
			if err != nil {
				c.t.Fatalf("%s: %v", q, err)
			}
			var b strings.Builder
			for _, row := range res.Rows {
				for _, v := range row {
					b.WriteString(v.String() + " ")
				}
			}
			return b.String()
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("%s: no leader committed it", q)
	return ""
}

// localSum reads node i's own copy, without Raft.
func (c *sqlCluster) localSum(i int) string {
	res, err := c.nodes[i].Local().Query("SELECT COUNT(*), SUM(v) FROM kv")
	if err != nil {
		return err.Error()
	}
	return fmt.Sprint(res.Rows[0][0], " ", res.Rows[0][1])
}

func (c *sqlCluster) waitConverged(want string) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		ok := true
		for i := range c.nodes {
			if c.nodes[i] != nil && c.localSum(i) != want {
				ok = false
			}
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			for i := range c.nodes {
				if c.nodes[i] != nil {
					c.t.Logf("node %d: %s", i, c.localSum(i))
				}
			}
			c.t.Fatalf("copies did not converge to %q", want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// SQL replicated over Raft: every node's copy converges; the leader can
// crash mid-stream and a new one continues; a restarted node rebuilds its
// copy from the log; a partitioned minority cannot commit statements.
func TestReplicatedSQL(t *testing.T) {
	c := newSQLCluster(t, 3)
	c.exec("CREATE TABLE kv (k INT, v INT)")
	for i := 1; i <= 10; i++ {
		c.exec(fmt.Sprintf("INSERT INTO kv VALUES (%d, %d)", i, i))
	}
	if got := c.exec("SELECT COUNT(*), SUM(v) FROM kv"); got != "10 55 " {
		t.Fatalf("linearizable read: %q", got)
	}
	c.waitConverged("10 55")

	// Crash the leader; the others elect a new one and keep going.
	l := -1
	for i, r := range c.nodes {
		if r.IsLeader() {
			l = i
		}
	}
	c.crash(l)
	c.net.Connect(l, false)
	c.exec("UPDATE kv SET v = v + 10 WHERE k <= 5")
	c.exec("DELETE FROM kv WHERE k = 10")

	// Restart it: it replays the log and catches up.
	c.start(l)
	c.net.Connect(l, true)
	c.waitConverged("9 95")

	// Isolate one follower: the other two still commit, it does not.
	f := (l + 1) % 3
	c.net.Connect(f, false)
	c.exec("INSERT INTO kv VALUES (100, 5)")
	if c.localSum(f) == "10 100" {
		t.Fatal("isolated node applied a statement it could not have seen committed")
	}
	c.net.Connect(f, true)
	c.waitConverged("10 100")
}

// A cluster of one elects itself and commits on its own.
func TestReplicatedSingleNode(t *testing.T) {
	c := newSQLCluster(t, 1)
	c.exec("CREATE TABLE kv (k INT, v INT)")
	c.exec("INSERT INTO kv VALUES (1, 7)")
	c.waitConverged("1 7")
}

// Local reads commit nothing: they must not move a replica's CSN, or AS OF
// queries replicated through the log would read different snapshots on
// different nodes.
func TestLocalReadsKeepCSNsAligned(t *testing.T) {
	c := newSQLCluster(t, 3)
	c.exec("CREATE TABLE kv (k INT, v INT)")
	c.exec("INSERT INTO kv VALUES (1, 1)")
	c.waitConverged("1 1")
	for k := 0; k < 5; k++ {
		c.localSum(0)
	}
	csn := c.nodes[1].Local().LastCSN()
	for i := range c.nodes {
		if got := c.nodes[i].Local().LastCSN(); got != csn {
			t.Fatalf("node %d at CSN %d, node 1 at %d", i, got, csn)
		}
	}
}

// A restarted node keeps its copy (crash-safe engine, not a wiped
// directory): even cut off from the cluster it answers from its own state
// at once, and when it rejoins it applies each missing entry exactly once
// (entries up to the apply index in its commit records are skipped).
func TestReplicatedRestartKeepsLocalState(t *testing.T) {
	c := newSQLCluster(t, 3)
	c.exec("CREATE TABLE kv (k INT, v INT)")
	for i := 1; i <= 5; i++ {
		c.exec(fmt.Sprintf("INSERT INTO kv VALUES (%d, %d)", i, i))
	}
	c.waitConverged("5 15")

	f := -1
	for i, r := range c.nodes {
		if !r.IsLeader() {
			f = i
			break
		}
	}
	c.crash(f)
	c.net.Connect(f, false)
	c.start(f)
	if got := c.localSum(f); got != "5 15" {
		t.Fatalf("restarted node holds %q before hearing from anyone, want 5 15", got)
	}
	c.exec("INSERT INTO kv VALUES (6, 6)") // committed by the other two
	c.net.Connect(f, true)
	c.waitConverged("6 21") // re-applying old entries would double-count
	if applied := c.nodes[f].Local().AppliedIndex(); applied == 0 {
		t.Fatal("no apply index recorded")
	}
}

// batch sends a client request to whichever node leads, retrying through
// elections and timeouts with the same (client, seq): safe only because
// the state machine deduplicates.
func (c *sqlCluster) batch(client string, seq uint64, stmts ...string) (*Reply, error) {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for _, r := range c.nodes {
			if r == nil || !r.IsLeader() {
				continue
			}
			rep, err := r.ExecBatch(client, seq, stmts)
			if errors.Is(err, ErrNotLeader) || errors.Is(err, ErrLostLeadership) || errors.Is(err, ErrTimeout) {
				continue
			}
			return rep, err
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("%v: no leader committed it", stmts)
	return nil, nil
}

// TestExactlyOnceAndBatches: a retried request is answered from the
// recorded outcome instead of running twice, also when both copies of it
// reach the log and after every node restarts; an older sequence number is
// refused; a batch is one transaction (a failing statement undoes the
// whole batch, which then may be retried).
func TestExactlyOnceAndBatches(t *testing.T) {
	c := newSQLCluster(t, 3)
	c.exec("CREATE TABLE kv (k INT, v INT)")

	first, err := c.batch("c1", 1, "INSERT INTO kv VALUES (1, 10)")
	if err != nil || first.Duplicate || first.Results[0].RowsAffected != 1 {
		t.Fatalf("first send: %+v %v", first, err)
	}
	again, err := c.batch("c1", 1, "INSERT INTO kv VALUES (1, 10)")
	if err != nil || !again.Duplicate || again.Results[0].RowsAffected != 1 ||
		again.Results[0].CommitCSN != first.Results[0].CommitCSN {
		t.Fatalf("retry: %+v %v (first %+v)", again, err, first.Results[0])
	}
	if rep, err := c.batch("c1", 2, "UPDATE kv SET v = v + 1 WHERE k = 1", "INSERT INTO kv VALUES (2, 20)"); err != nil || len(rep.Results) != 2 {
		t.Fatalf("batch: %+v %v", rep, err)
	}
	if _, err := c.batch("c1", 1, "INSERT INTO kv VALUES (1, 10)"); !errors.Is(err, ErrStaleRequest) {
		t.Fatalf("stale seq: %v", err)
	}

	// Two copies of the same request in flight at once: both entries
	// commit in the log, only one runs.
	var dup [2]*Reply
	done := make(chan int, 2)
	for i := 0; i < 2; i++ {
		go func(i int) {
			dup[i], _ = c.batch("c1", 3, "INSERT INTO kv VALUES (3, 30)")
			done <- i
		}(i)
	}
	<-done
	<-done
	if dup[0] == nil || dup[1] == nil || dup[0].Duplicate == dup[1].Duplicate {
		t.Fatalf("concurrent copies: %+v %+v (want exactly one duplicate)", dup[0], dup[1])
	}
	c.waitConverged("3 61")

	// The dedup record is data: it survives restarting every node.
	for i := range c.nodes {
		c.crash(i)
	}
	for i := range c.nodes {
		c.start(i)
	}
	if rep, err := c.batch("c1", 3, "INSERT INTO kv VALUES (3, 30)"); err != nil || !rep.Duplicate {
		t.Fatalf("retry after full restart: %+v %v", rep, err)
	}

	// A batch is all or nothing, and a failed one is not recorded.
	if _, err := c.batch("c1", 4, "INSERT INTO kv VALUES (4, 40)", "INSERT INTO nope VALUES (1)"); err == nil {
		t.Fatal("batch with a bad statement succeeded")
	}
	c.waitConverged("3 61")
	if rep, err := c.batch("c1", 4, "INSERT INTO kv VALUES (4, 40)"); err != nil || rep.Duplicate {
		t.Fatalf("retry of a failed batch: %+v %v", rep, err)
	}
	c.waitConverged("4 101")
	csn := c.nodes[0].Local().LastCSN()
	for i := range c.nodes {
		if got := c.nodes[i].Local().LastCSN(); got != csn {
			t.Fatalf("node %d at CSN %d, node 0 at %d", i, got, csn)
		}
	}
	if _, err := c.batch("c1", 5, "BEGIN", "INSERT INTO kv VALUES (5, 5)"); err == nil {
		t.Fatal("BEGIN inside a request accepted")
	}
}

// DDL is not transactional in the engine, so a request may not mix it with
// other statements: [CREATE TABLE, failing INSERT] would otherwise leave
// the table behind while the rest rolled back, without recording the
// entry's index. The request is refused before anything runs.
func TestReplicatedDDLOnlyAlone(t *testing.T) {
	c := newSQLCluster(t, 1)
	c.exec("CREATE TABLE kv (k INT, v INT)")
	r := c.nodes[0]
	_, err := r.ExecBatch("", 0, []string{"CREATE TABLE t2 (a INT)", "INSERT INTO t2 VALUES ('x')"})
	if err == nil {
		t.Fatal("mixed DDL batch accepted")
	}
	if _, err := r.Local().Query("SELECT COUNT(*) FROM t2"); err == nil {
		t.Error("table from the refused batch exists")
	}
	if _, err := r.ExecBatch("", 0, []string{"INSERT INTO kv VALUES (1, 1)", "CREATE INDEX kv_k ON kv (k)"}); err == nil {
		t.Error("CREATE INDEX mixed into a batch accepted")
	}
	// Alone, DDL still works, and so do batches without it.
	c.exec("CREATE TABLE t2 (a INT)")
	if _, err := r.ExecBatch("", 0, []string{"INSERT INTO t2 VALUES (1)", "INSERT INTO t2 VALUES (2)"}); err != nil {
		t.Fatal(err)
	}
}
