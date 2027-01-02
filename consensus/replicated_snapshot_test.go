package consensus

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// Snapshots and membership changes on replicated SQL. The completion
// criterion: a node that caught up from a snapshot answers exactly like
// the others, AS OF history included, and adding and removing nodes one at
// a time loses no committed statement.

// history is node i's answer to a sum query AS OF every CSN, plus its last
// CSN and its exactly-once table: everything a snapshot must carry over.
func (c *sqlCluster) history(i int) string {
	db := c.nodes[i].Local()
	var b strings.Builder
	last := db.LastCSN()
	fmt.Fprintf(&b, "last=%d;", last)
	for csn := uint64(1); csn <= uint64(last); csn++ {
		res, err := db.Query(fmt.Sprintf("SELECT COUNT(*), SUM(v) FROM kv AS OF %d", csn))
		if err != nil {
			fmt.Fprintf(&b, "%d:%v;", csn, err)
			continue
		}
		fmt.Fprintf(&b, "%d:%v/%v;", csn, res.Rows[0][0], res.Rows[0][1])
	}
	res, err := db.Query("SELECT client, seq FROM _clients ORDER BY client")
	if err != nil {
		return b.String() + err.Error()
	}
	for _, row := range res.Rows {
		fmt.Fprintf(&b, "%v=%v;", row[0], row[1])
	}
	return b.String()
}

func (c *sqlCluster) waitSameHistory(nodes ...int) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		h0 := c.history(nodes[0])
		same := true
		for _, i := range nodes[1:] {
			if c.history(i) != h0 {
				same = false
			}
		}
		if same {
			return
		}
		if time.Now().After(deadline) {
			for _, i := range nodes {
				c.t.Logf("node %d: %s", i, c.history(i))
			}
			c.t.Fatal("nodes disagree on AS OF history")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *sqlCluster) leader() *Replicated {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, r := range c.nodes {
			if r != nil && r.IsLeader() {
				return r
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return nil
}

// writes runs a mix of inserts, updates and deletes (so AS OF history has
// superseded and deleted versions) plus exactly-once batches.
func (c *sqlCluster) writes(from, to int) {
	c.t.Helper()
	for k := from; k < to; k++ {
		c.exec(fmt.Sprintf("INSERT INTO kv VALUES (%d, %d)", k, k))
		switch k % 4 {
		case 1:
			c.exec(fmt.Sprintf("UPDATE kv SET v = v + 100 WHERE k = %d", k-1))
		case 3:
			c.exec(fmt.Sprintf("DELETE FROM kv WHERE k = %d", k-2))
		}
		if k%5 == 0 {
			if _, err := c.batch("writer", uint64(k/5+1), fmt.Sprintf("INSERT INTO kv VALUES (%d, 1)", 10000+k)); err != nil {
				c.t.Fatal(err)
			}
		}
	}
}

// A follower cut off while the others compact their logs past its gap
// catches up by installing a copy of the leader's database, and then
// answers every AS OF query exactly as the others do.
func TestReplicatedSnapshotCatchUp(t *testing.T) {
	c := newSQLClusterOpts(t, 3, &ReplicatedOptions{SnapshotEntries: 10})
	c.exec("CREATE TABLE kv (k INT, v INT)")
	c.writes(0, 5)
	f := (c.leaderID() + 1) % 3
	c.net.Connect(f, false)
	c.writes(5, 40)
	c.net.Connect(f, true)
	c.writes(40, 45)
	c.waitSameHistory(0, 1, 2)
	if c.nodes[f].installs.Load() == 0 {
		t.Fatal("the lagging follower caught up without installing a snapshot")
	}
	for i := 0; i < 3; i++ {
		if st := c.nodes[i].Raft().Stats(); st.SnapIndex == 0 || st.LogLen > 30 {
			t.Fatalf("node %d: snapIndex %d, %d entries kept", i, st.SnapIndex, st.LogLen)
		}
	}
	// AS OF through the log, answered by whichever node leads.
	c.exec("SELECT COUNT(*) FROM kv AS OF 3")
}

// Every node crashes after compacting; each restarts from its own
// directory (Raft hands back its snapshot, which the directory already
// contains, so nothing is reinstalled) and the cluster carries on.
func TestReplicatedSnapshotRestart(t *testing.T) {
	c := newSQLClusterOpts(t, 3, &ReplicatedOptions{SnapshotEntries: 10})
	c.exec("CREATE TABLE kv (k INT, v INT)")
	c.writes(0, 30)
	c.waitSameHistory(0, 1, 2)
	before := c.history(0)
	for i := 0; i < 3; i++ {
		c.crash(i)
	}
	for i := 0; i < 3; i++ {
		c.start(i)
		if got := c.history(i); got != before {
			t.Fatalf("node %d after restart:\n%s\nwant\n%s", i, got, before)
		}
	}
	c.writes(30, 35)
	c.waitSameHistory(0, 1, 2)
	for i := 0; i < 3; i++ {
		if n := c.nodes[i].installs.Load(); n != 0 {
			t.Fatalf("node %d reinstalled a snapshot its own directory already holds", i)
		}
	}
}

// A crash in the middle of swapping in an installed snapshot: the old
// directory was moved aside and the new one not yet moved into place. At
// restart the old directory is put back, and since Raft saved the
// snapshot before handing it over, it is delivered and installed again.
func TestReplicatedInstallCrashRecovery(t *testing.T) {
	c := newSQLClusterOpts(t, 3, &ReplicatedOptions{SnapshotEntries: 10})
	c.exec("CREATE TABLE kv (k INT, v INT)")
	c.writes(0, 5)
	f := (c.leaderID() + 1) % 3
	c.net.Connect(f, false)
	c.crash(f)
	// Keep the follower's pre-install directory.
	backup := c.dirs[f] + ".backup"
	if out, err := exec.Command("cp", "-a", c.dirs[f], backup).CombinedOutput(); err != nil {
		t.Fatalf("cp: %v %s", err, out)
	}
	c.writes(5, 40)
	c.start(f)
	c.net.Connect(f, true)
	c.writes(40, 42)
	c.waitSameHistory(0, 1, 2)
	if c.nodes[f].installs.Load() == 0 {
		t.Fatal("no snapshot installed")
	}
	// Crash between the two renames of the swap: the directory is gone,
	// the pre-install copy sits at .old, a half-written .install remains.
	c.net.Connect(f, false)
	c.crash(f)
	if err := os.RemoveAll(c.dirs[f]); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(backup, c.dirs[f]+".old"); err != nil {
		t.Fatal(err)
	}
	os.MkdirAll(c.dirs[f]+".install", 0o755)
	os.WriteFile(c.dirs[f]+".install/junk", []byte("torn"), 0o644)
	c.start(f)
	// Still cut off: the reinstall comes from this node's own saved
	// snapshot, not from the leader.
	deadline := time.Now().Add(5 * time.Second)
	for c.nodes[f].installs.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the saved snapshot was not installed again over the old directory")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := os.Stat(c.dirs[f] + ".install"); !os.IsNotExist(err) {
		t.Fatal("leftover .install directory")
	}
	if _, err := os.Stat(c.dirs[f] + ".old"); !os.IsNotExist(err) {
		t.Fatal("leftover .old directory")
	}
	c.net.Connect(f, true)
	c.writes(42, 44)
	c.waitSameHistory(0, 1, 2)
}

// Adding a node to a running SQL cluster (it catches up from a snapshot
// of a compacted log), then removing the leader: no committed statement
// is lost, and the new three-voter cluster keeps committing with one of
// its members down.
func TestReplicatedAddRemoveNode(t *testing.T) {
	c := newSQLClusterOpts(t, 3, &ReplicatedOptions{SnapshotEntries: 10})
	c.exec("CREATE TABLE kv (k INT, v INT)")
	c.writes(0, 30)

	n := len(c.nodes)
	c.dirs = append(c.dirs, fmt.Sprintf("%s/node%d", c.base, n))
	c.ps = append(c.ps, &MemoryPersister{})
	c.boot = append(c.boot, Config{})
	c.nodes = append(c.nodes, nil)
	c.start(n)
	c.net.Connect(n, true)
	if err := c.leader().AddNode(n, "", 15*time.Second); err != nil {
		t.Fatal(err)
	}
	c.writes(30, 35)
	c.waitSameHistory(0, 1, 2, n)
	if c.nodes[n].installs.Load() == 0 {
		t.Fatal("new node caught up without a snapshot although the log was compacted")
	}

	old := c.leaderID()
	if err := c.nodes[old].RemoveNode(old, 15*time.Second); err != nil {
		t.Fatal(err)
	}
	rest := []int{}
	for i := 0; i <= n; i++ {
		if i != old {
			rest = append(rest, i)
		}
	}
	c.writes(35, 40)
	c.waitSameHistory(rest...)
	// Removed: its copy stops where it left.
	if c.history(old) == c.history(rest[0]) {
		t.Fatal("removed node still receives entries")
	}
	// Three voters left: one more can go down.
	c.net.Connect(rest[0], false)
	c.writes(40, 43)
	c.net.Connect(rest[0], true)
	c.waitSameHistory(rest...)
}

func (c *sqlCluster) leaderID() int {
	c.t.Helper()
	l := c.leader()
	for i, r := range c.nodes {
		if r == l {
			return i
		}
	}
	return -1
}
