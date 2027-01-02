package consensus

import (
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"
)

// Membership change tests. The harness's leader monitor fails any test in
// which two nodes lead in the same term, across every configuration the
// cluster passes through; its applier checks that no committed entry is
// lost or replaced (state machine safety).

// change proposes ch at whichever node leads, retrying through elections
// and ErrConfigPending, and returns once the configuration entry is
// applied on some node.
func (c *cluster) change(ch ConfigChange) {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		for i := 0; i < c.size(); i++ {
			if !c.isConnected(i) {
				continue
			}
			rf := c.node(i)
			idx, _, err := rf.ChangeConfig(ch)
			if errors.Is(err, ErrBadChange) && applied(rf.Config(), ch) {
				return // an earlier attempt went through
			}
			if errors.Is(err, ErrBadChange) {
				c.t.Fatalf("change %+v: %v", ch, err)
			}
			if err != nil {
				continue
			}
			want := "config " + rf.Config().String()
			for t0 := time.Now(); time.Since(t0) < 3*time.Second; time.Sleep(20 * time.Millisecond) {
				if n, v := c.nCommitted(idx); n > 0 {
					if v == want {
						return
					}
					break // another entry committed there: leadership was lost
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("change %+v never committed", ch)
}

// waitConfig waits until every listed node's latest configuration has
// exactly these voters.
func (c *cluster) waitConfig(nodes []int, voters ...int) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		ok := true
		for _, i := range nodes {
			if !slices.Equal(c.node(i).Config().Voters, voters) {
				ok = false
			}
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			for _, i := range nodes {
				c.t.Logf("node %d: %v", i, c.node(i).Config())
			}
			c.t.Fatalf("nodes %v never agreed on voters %v", nodes, voters)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A new server joins as a learner, receives the whole log without voting,
// and is then promoted. After that it counts toward majorities: with two
// of the original voters gone, the remaining original and the new voter
// are only half of four and must not commit; a majority of three is
// needed.
func TestAddLearnerThenPromote(t *testing.T) {
	c := newCluster(t, 3, true)
	for i := 0; i < 5; i++ {
		c.one(fmt.Sprint("c", i), 3, true)
	}
	n := c.addNode()
	if _, ok := c.node(n).State(); ok {
		t.Fatal("a server outside the configuration leads")
	}
	c.change(ConfigChange{Op: AddLearner, ID: n})
	c.one("learner-sees-this", 4, true)
	if cfg := c.node(n).Config(); !cfg.IsLearner(n) {
		t.Fatalf("new server's config = %v, want it as a learner", cfg)
	}
	c.change(ConfigChange{Op: Promote, ID: n})
	c.waitConfig([]int{0, 1, 2, n}, 0, 1, 2, n)
	c.one("four-voters", 4, true)

	l := c.checkOneLeader()
	others := []int{}
	for i := 0; i < 4; i++ {
		if i != l {
			others = append(others, i)
		}
	}
	// Leader plus one other: 2 of 4 voters, not a majority.
	c.disconnect(others[0])
	c.disconnect(others[1])
	index, _, ok := c.node(l).Start([]byte("must-not-commit"))
	if !ok {
		t.Fatal("leader refused a command")
	}
	time.Sleep(2 * electionTimeoutMax)
	if n, _ := c.nCommitted(index); n > 0 {
		t.Fatal("2 of 4 voters committed an entry")
	}
	c.connect(others[0])
	c.connect(others[1])
	c.one("healed", 4, true)
}

// A server added after the leader compacted its log gets the snapshot.
func TestAddServerCatchesUpFromSnapshot(t *testing.T) {
	c := newSnapCluster(t, 3, true, snapEvery)
	for i := 0; i < 4*snapEvery; i++ {
		c.one(fmt.Sprint("c", i), 3, true)
	}
	n := c.addNode()
	c.change(ConfigChange{Op: AddLearner, ID: n})
	c.one("after-add", 4, true)
	if c.installCount(n) == 0 {
		t.Fatal("new server caught up without a snapshot although the log was compacted")
	}
	c.change(ConfigChange{Op: Promote, ID: n})
	c.waitConfig([]int{0, 1, 2, n}, 0, 1, 2, n)
	c.one("promoted", 4, true)
}

// A learner that lags behind cannot be promoted yet.
func TestPromoteRequiresCaughtUpLearner(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("first", 3, true)
	n := c.addNode()
	c.disconnect(n) // it can never catch up
	c.change(ConfigChange{Op: AddLearner, ID: n})
	c.one("more", 3, true)
	l := c.checkOneLeader()
	if _, _, err := c.node(l).ChangeConfig(ConfigChange{Op: Promote, ID: n}); !errors.Is(err, ErrNotCaughtUp) {
		t.Fatalf("promoting a learner that has nothing: err = %v, want ErrNotCaughtUp", err)
	}
}

// Removing a follower: the other four carry on, and the removed server,
// still running and cut off from heartbeats, cannot disrupt the cluster by
// campaigning.
func TestRemoveFollower(t *testing.T) {
	c := newCluster(t, 5, true)
	c.one("first", 5, true)
	l := c.checkOneLeader()
	gone := (l + 1) % 5
	c.change(ConfigChange{Op: Remove, ID: gone})
	rest := []int{}
	for i := 0; i < 5; i++ {
		if i != gone {
			rest = append(rest, i)
		}
	}
	c.waitConfig(rest, rest...)
	c.one("four-left", 4, true)

	// The removed server no longer gets heartbeats (the leader replicates
	// only to members), times out, and campaigns with higher terms. The
	// cluster must ignore it: the leader and the term stay the same.
	l = c.checkOneLeader()
	term, _ := c.node(l).State()
	time.Sleep(4 * electionTimeoutMax)
	if t2, ok := c.node(l).State(); !ok || t2 != term {
		t.Fatalf("removed server disrupted the cluster: leader %d now term %d leader=%v (was term %d)", l, t2, ok, term)
	}
	if gt, _ := c.node(gone).State(); gt <= term {
		t.Logf("removed server did not campaign (term %d)", gt)
	}
	c.one("still-fine", 4, true)
}

// The leader removes itself: it keeps leading until the configuration
// without it commits, then steps down, and the others elect a new leader
// among themselves.
func TestRemoveLeader(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("first", 3, true)
	l := c.checkOneLeader()
	c.change(ConfigChange{Op: Remove, ID: l})
	rest := []int{(l + 1) % 3, (l + 2) % 3}
	slices.Sort(rest)
	c.waitConfig(rest, rest...)
	deadline := time.Now().Add(3 * electionTimeoutMax)
	for {
		if _, ok := c.node(l).State(); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("removed leader still leads")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The old leader may stay connected: it must never lead again.
	idx := c.one("new-leader", 2, true)
	if _, v := c.nCommitted(idx); v != "new-leader" {
		t.Fatal("wrong command committed")
	}
	nl := c.checkOneLeader()
	if nl == l {
		t.Fatal("the removed leader was elected again")
	}
}

// At most one change at a time: a second change is refused while the
// first is uncommitted.
func TestOneConfigChangeAtATime(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("first", 3, true)
	l := c.checkOneLeader()
	a, b := c.addNode(), c.addNode()
	// Cut the leader off so nothing it appends can commit.
	c.net.Partition([]int{l, a, b}, []int{(l + 1) % 3, (l + 2) % 3})
	if _, _, err := c.node(l).ChangeConfig(ConfigChange{Op: AddLearner, ID: a}); err != nil {
		t.Fatalf("first change: %v", err)
	}
	if _, _, err := c.node(l).ChangeConfig(ConfigChange{Op: AddLearner, ID: b}); !errors.Is(err, ErrConfigPending) {
		t.Fatalf("second change while the first is uncommitted: err = %v, want ErrConfigPending", err)
	}
	c.net.Heal()
	c.one("healed", 3, true)
}

// A new leader must commit an entry of its own term before it changes the
// configuration (the single-server change bug fix): its first attempt
// appends a no-op and is refused.
func TestNewLeaderCommitsBeforeChanging(t *testing.T) {
	c := newCluster(t, 3, true)
	n := c.addNode()
	l := c.checkOneLeader()
	// No entry of this term is committed yet.
	if _, _, err := c.node(l).ChangeConfig(ConfigChange{Op: AddLearner, ID: n}); !errors.Is(err, ErrConfigPending) {
		t.Fatalf("change before any own-term commit: err = %v, want ErrConfigPending", err)
	}
	c.change(ConfigChange{Op: AddLearner, ID: n})
}

// An uncommitted configuration entry that a new leader overwrites takes
// its configuration with it: the server goes back to the previous one.
func TestUncommittedConfigIsRolledBack(t *testing.T) {
	c := newCluster(t, 5, true)
	c.one("first", 5, true)
	l := c.checkOneLeader()
	n := c.addNode()
	f := (l + 1) % 5
	c.net.Partition([]int{l, f, n}, []int{(l + 2) % 5, (l + 3) % 5, (l + 4) % 5})
	if _, _, err := c.node(l).ChangeConfig(ConfigChange{Op: AddLearner, ID: n}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond) // reaches f, can't reach a majority
	if !c.node(f).Config().IsLearner(n) {
		t.Fatal("follower did not adopt the uncommitted configuration")
	}
	for i := 0; i < 3; i++ {
		c.one(fmt.Sprint("majority-", i), 3, true)
	}
	c.net.Heal()
	c.one("healed", 5, true)
	for _, i := range []int{l, f} {
		if c.node(i).Config().IsLearner(n) {
			t.Fatalf("node %d kept a configuration entry that was overwritten", i)
		}
	}
}

// Churn: on an unreliable network, with snapshots, nodes crash and restart
// while servers are added (as learners, then promoted) and removed one at
// a time. Voters never drop below three. Throughout, no term has two
// leaders and no committed entry changes; at the end every member agrees.
func TestMembershipChurnUnreliable(t *testing.T) {
	c := newSnapCluster(t, 3, false, snapEvery)
	c.one("start", 3, true)
	voters := []int{0, 1, 2}
	spare := []int{} // running servers not in the configuration
	for iter := 0; iter < 8; iter++ {
		if len(voters) > 3 && rand.Intn(2) == 0 {
			gone := voters[rand.Intn(len(voters))]
			c.change(ConfigChange{Op: Remove, ID: gone})
			voters = slices.DeleteFunc(voters, func(v int) bool { return v == gone })
			spare = append(spare, gone)
		} else {
			var n int
			if len(spare) > 0 && rand.Intn(2) == 0 {
				// Re-adding a removed server: its old log is a prefix of
				// or conflicts with the current one; either way the
				// leader brings it in line.
				n, spare = spare[0], spare[1:]
			} else {
				n = c.addNode()
			}
			c.change(ConfigChange{Op: AddLearner, ID: n})
			c.one(fmt.Sprint("learner-", iter), len(voters), true)
			c.change(ConfigChange{Op: Promote, ID: n}) // retries until it caught up
			voters = append(voters, n)
			slices.Sort(voters)
		}
		for i := 0; i < 5; i++ {
			c.one(fmt.Sprintf("%d-%d", iter, i), len(voters)/2+1, true)
		}
		// Crash and restart one voter, possibly the leader.
		v := voters[rand.Intn(len(voters))]
		c.crash(v)
		c.one(fmt.Sprint("crashed-", iter), len(voters)/2+1, true)
		c.start(v)
		c.connect(v)
	}
	c.net.SetReliable(true)
	c.waitConfig(voters, voters...)
	c.one("end", len(voters), true)
}

// Learners receive the log but never count: with two learners and the
// leader reachable, but two of the three voters gone, nothing commits and
// no learner is elected.
func TestLearnersDoNotCount(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("first", 3, true)
	a, b := c.addNode(), c.addNode()
	c.change(ConfigChange{Op: AddLearner, ID: a})
	c.change(ConfigChange{Op: AddLearner, ID: b})
	c.one("five-copies", 5, true)
	l := c.checkOneLeader()
	c.disconnect((l + 1) % 3)
	c.disconnect((l + 2) % 3)
	index, _, ok := c.node(l).Start([]byte("must-not-commit"))
	if ok {
		time.Sleep(2 * electionTimeoutMax)
		if n, _ := c.nCommitted(index); n > 0 {
			t.Fatal("an entry committed on the leader and two learners, one voter of three")
		}
	}
	for _, i := range []int{a, b} {
		if _, lead := c.node(i).State(); lead {
			t.Fatalf("learner %d leads", i)
		}
	}
	c.connect((l + 1) % 3)
	c.connect((l + 2) % 3)
	c.one("healed", 5, true)
}
