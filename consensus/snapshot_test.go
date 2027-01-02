package consensus

import (
	"fmt"
	"math/rand"
	"testing"
	"time"
)

// Log compaction tests, in the style of 6.824's lab 3D. Every node
// snapshots its applied commands every snapEvery entries; the harness
// checks state machine safety across snapshots (a snapshot counts as
// applying every command in it).

const snapEvery = 10

// The log stays short: every node trims it at its snapshots, and the
// persisted state shrinks with it.
func TestSnapshotBasic(t *testing.T) {
	c := newSnapCluster(t, 3, true, snapEvery)
	for i := 0; i < 5*snapEvery; i++ {
		c.one(fmt.Sprint("c", i), 3, true)
	}
	for i := 0; i < 3; i++ {
		st := c.node(i).Stats()
		if st.SnapIndex == 0 {
			t.Fatalf("node %d never compacted its log", i)
		}
		if st.LogLen > 2*snapEvery {
			t.Fatalf("node %d keeps %d entries after its snapshot", i, st.LogLen)
		}
		if c.persisters[i].SnapshotSize() == 0 {
			t.Fatalf("node %d saved no snapshot", i)
		}
	}
}

// A follower that missed more than the leader still has in its log can
// only catch up through InstallSnapshot.
func TestSnapshotInstall(t *testing.T) {
	c := newSnapCluster(t, 3, true, snapEvery)
	c.one("first", 3, true)
	l := c.checkOneLeader()
	victim := (l + 1) % 3
	c.disconnect(victim)
	for i := 0; i < 4*snapEvery; i++ {
		c.one(fmt.Sprint("while-away-", i), 2, true)
	}
	if st := c.node(l).Stats(); st.SnapIndex <= c.lastApplied(victim) {
		t.Fatalf("leader's snapshot (%d) does not yet cover the victim's gap (%d)", st.SnapIndex, c.lastApplied(victim))
	}
	c.connect(victim)
	c.one("after", 3, true)
	if c.installCount(victim) == 0 {
		t.Fatal("the lagging follower caught up without a snapshot being installed")
	}
}

// The same with lost, delayed and reordered messages, and several rounds
// of disconnecting a random node (possibly the leader).
func TestSnapshotInstallUnreliable(t *testing.T) {
	snapshotChurn(t, false, false)
}

// Nodes crash and restart from their persisted state and snapshot.
func TestSnapshotInstallCrash(t *testing.T) {
	snapshotChurn(t, true, true)
}

func TestSnapshotInstallUnreliableCrash(t *testing.T) {
	snapshotChurn(t, false, true)
}

func snapshotChurn(t *testing.T, reliable, crash bool) {
	c := newSnapCluster(t, 3, reliable, snapEvery)
	c.one("first", 3, true)
	for iter := 0; iter < 10; iter++ {
		victim := rand.Intn(3)
		if rand.Intn(2) == 0 {
			victim = c.checkOneLeader()
		}
		if crash {
			c.crash(victim)
			c.mu.Lock()
			c.connected[victim] = false
			c.mu.Unlock()
		} else {
			c.disconnect(victim)
		}
		for i := 0; i < snapEvery+1; i++ {
			c.one(fmt.Sprintf("%d-%d", iter, i), 2, true)
		}
		if crash {
			c.start(victim)
		}
		c.connect(victim)
		c.one(fmt.Sprint("rejoined-", iter), 3, true)
	}
}

// Every node crashes at once, repeatedly; each restarts from its snapshot
// plus the log after it, and agreement continues at the next index.
func TestSnapshotAllCrash(t *testing.T) {
	c := newSnapCluster(t, 3, true, snapEvery)
	c.one("first", 3, true)
	for iter := 0; iter < 5; iter++ {
		for i := 0; i < snapEvery+3; i++ {
			c.one(fmt.Sprintf("%d-%d", iter, i), 3, true)
		}
		before := c.one(fmt.Sprint("before-", iter), 3, true)
		installs := make([]int, 3)
		for i := 0; i < 3; i++ {
			installs[i] = c.installCount(i)
			c.crash(i)
		}
		for i := 0; i < 3; i++ {
			c.start(i)
		}
		after := c.one(fmt.Sprint("after-", iter), 3, true)
		if after <= before {
			t.Fatalf("index went back after a full restart: %d then %d", before, after)
		}
		// Each restarted node got its snapshot back first.
		for i := 0; i < 3; i++ {
			if c.installCount(i) == installs[i] {
				t.Fatalf("node %d restarted without its snapshot", i)
			}
		}
	}
}

// A leader that compacted away entries a follower conflicts with (an
// old, uncommitted suffix from a deposed leader) still brings the follower
// in line: the snapshot replaces its whole divergent log.
func TestSnapshotReplacesDivergentLog(t *testing.T) {
	c := newSnapCluster(t, 5, true, snapEvery)
	c.one("first", 5, true)
	l := c.checkOneLeader()
	// The old leader and one follower are cut off and append entries that
	// can never commit.
	f := (l + 1) % 5
	c.net.Partition([]int{l, f}, []int{(l + 2) % 5, (l + 3) % 5, (l + 4) % 5})
	for i := 0; i < 20; i++ {
		c.node(l).Start([]byte(fmt.Sprint("doomed-", i)))
	}
	time.Sleep(electionTimeoutMax)
	// The majority moves on far enough to compact past the divergence.
	for i := 0; i < 4*snapEvery; i++ {
		c.one(fmt.Sprint("majority-", i), 3, true)
	}
	c.net.Heal()
	c.one("healed", 5, true)
	if c.installCount(l)+c.installCount(f) == 0 {
		t.Fatal("neither divergent node needed a snapshot")
	}
}

func (c *cluster) lastApplied(i int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastApp[i]
}

func (c *cluster) installCount(i int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.installs[i]
}
