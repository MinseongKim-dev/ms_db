package consensus

import (
	"fmt"
	"math/rand"
	"net"
	"sync"
	"testing"
	"time"
)

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3, true)
	c.checkOneLeader()
	time.Sleep(50 * time.Millisecond)
	term1 := c.checkTerms()
	if term1 < 1 {
		t.Fatalf("term %d after election", term1)
	}
	// With no failures, nobody should start a new election.
	time.Sleep(2 * electionTimeoutMax)
	if term2 := c.checkTerms(); term1 != term2 {
		t.Logf("warning: term changed %d -> %d with no failures", term1, term2)
	}
	c.checkOneLeader()
}

func TestReElection(t *testing.T) {
	c := newCluster(t, 3, true)
	l1 := c.checkOneLeader()

	c.disconnect(l1) // leader gone: the other two elect one
	c.checkOneLeader()

	c.connect(l1) // the old leader rejoins as a follower
	l2 := c.checkOneLeader()

	c.disconnect(l2) // no quorum: no leader
	c.disconnect((l2 + 1) % 3)
	time.Sleep(2 * electionTimeoutMax)
	c.checkNoLeader()

	c.connect((l2 + 1) % 3) // quorum again
	c.checkOneLeader()
	c.connect(l2)
	c.checkOneLeader()
}

func TestManyElections(t *testing.T) {
	c := newCluster(t, 7, true)
	c.checkOneLeader()
	for iter := 0; iter < 8; iter++ {
		a, b, d := rand.Intn(7), rand.Intn(7), rand.Intn(7)
		c.disconnect(a)
		c.disconnect(b)
		c.disconnect(d)
		// At most 3 of 7 down: a majority remains and must elect.
		c.checkOneLeader()
		c.connect(a)
		c.connect(b)
		c.connect(d)
	}
	c.checkOneLeader()
}

func TestBasicAgree(t *testing.T) {
	c := newCluster(t, 3, true)
	for i := 1; i <= 3; i++ {
		if n, _ := c.nCommitted(i); n > 0 {
			t.Fatal("committed before Start")
		}
		if idx := c.one(fmt.Sprint(i*100), 3, false); idx != i {
			t.Fatalf("got index %d, want %d", idx, i)
		}
	}
}

func TestFailAgree(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("101", 3, false)
	l := c.checkOneLeader()
	c.disconnect((l + 1) % 3) // a follower is gone; 2 of 3 still agree
	c.one("102", 2, false)
	c.one("103", 2, false)
	time.Sleep(electionTimeoutMax)
	c.one("104", 2, false)
	c.connect((l + 1) % 3) // it catches up
	c.one("106", 3, true)
	time.Sleep(electionTimeoutMax)
	c.one("107", 3, true)
}

// A leader cut off from a majority can accept commands but never commit
// them; after healing, the cluster still agrees.
func TestFailNoAgree(t *testing.T) {
	c := newCluster(t, 5, true)
	c.one("10", 5, false)
	l := c.checkOneLeader()
	for k := 1; k <= 3; k++ {
		c.disconnect((l + k) % 5)
	}
	idx, _, ok := c.node(l).Start([]byte("20"))
	if !ok || idx != 2 {
		t.Fatalf("Start on isolated leader: ok=%v index=%d", ok, idx)
	}
	time.Sleep(2 * electionTimeoutMax)
	if n, _ := c.nCommitted(idx); n > 0 {
		t.Fatalf("%d nodes committed without a majority", n)
	}
	for k := 1; k <= 3; k++ {
		c.connect((l + k) % 5)
	}
	l2 := c.checkOneLeader()
	if idx2, _, ok := c.node(l2).Start([]byte("30")); !ok || idx2 < 2 || idx2 > 3 {
		t.Fatalf("unexpected index %d after heal", idx2)
	}
	c.one("1000", 5, true)
}

// Explicit network partition: the majority side keeps committing, the
// minority side cannot, and after healing every log converges.
func TestPartitionMajorityProgress(t *testing.T) {
	c := newCluster(t, 5, true)
	c.one("start", 5, true)
	l := c.checkOneLeader()
	minority := []int{l, (l + 1) % 5} // the old leader lands in the minority
	majority := []int{(l + 2) % 5, (l + 3) % 5, (l + 4) % 5}
	c.net.Partition(minority, majority)

	stale, _, _ := c.node(l).Start([]byte("lost-in-minority"))
	for i := 0; i < 5; i++ {
		c.oneIn(majority, fmt.Sprint("maj-", i))
	}
	if n, v := c.nCommitted(stale); n > 0 && v == "lost-in-minority" {
		t.Fatal("minority committed an entry")
	}
	c.net.Heal()
	c.one("after-heal", 5, true)
	// Every node applied the same prefix.
	last := c.one("final", 5, true)
	for idx := 1; idx <= last; idx++ {
		if n, _ := c.nCommitted(idx); n != 5 {
			t.Fatalf("index %d applied by %d nodes after heal", idx, n)
		}
	}
}

// oneIn is one restricted to nodes in group (a partition side).
func (c *cluster) oneIn(group []int, cmd string) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, i := range group {
			if idx, _, ok := c.node(i).Start([]byte(cmd)); ok {
				t0 := time.Now()
				for time.Since(t0) < 2*time.Second {
					if n, v := c.nCommitted(idx); n >= len(group) && v == cmd {
						return
					}
					time.Sleep(20 * time.Millisecond)
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("partition %v could not commit %q", group, cmd)
}

// An old leader that accepted entries while partitioned must discard them
// when it rejoins (log matching / conflicting suffix deletion).
func TestRejoin(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("101", 3, true)
	l1 := c.checkOneLeader()
	c.disconnect(l1)
	c.node(l1).Start([]byte("102"))
	c.node(l1).Start([]byte("103"))
	c.node(l1).Start([]byte("104"))

	c.one("103b", 2, true) // new leader with the other two
	l2 := c.checkOneLeader()
	c.disconnect(l2)
	c.connect(l1) // old leader back: its 3 uncommitted entries must go
	c.one("104b", 2, true)
	c.connect(l2)
	c.one("105", 3, true)
}

// Large divergent logs: followers far behind or with long conflicting
// suffixes must be brought in line quickly (fast backup).
func TestBackup(t *testing.T) {
	c := newCluster(t, 5, true)
	c.one(fmt.Sprint(rand.Int()), 5, true)
	l1 := c.checkOneLeader()
	c.disconnect((l1 + 2) % 5)
	c.disconnect((l1 + 3) % 5)
	c.disconnect((l1 + 4) % 5)
	for i := 0; i < 50; i++ { // uncommittable on the isolated pair
		c.node(l1).Start([]byte(fmt.Sprint("x", i)))
	}
	time.Sleep(electionTimeoutMax)
	c.disconnect(l1)
	c.disconnect((l1 + 1) % 5)
	c.connect((l1 + 2) % 5)
	c.connect((l1 + 3) % 5)
	c.connect((l1 + 4) % 5)
	for i := 0; i < 50; i++ {
		c.one(fmt.Sprint("y", i), 3, true)
	}
	// Bring everyone back; the 50 stale entries must be replaced.
	c.connect(l1)
	c.connect((l1 + 1) % 5)
	c.one("z", 5, true)
	if c.net.RPCCount() > 20000 {
		t.Fatalf("too many RPCs (%d): backup is not fast", c.net.RPCCount())
	}
}

// Term, vote and log survive crashes: restarting every node, or the
// leader, keeps every committed entry and the cluster keeps agreeing.
func TestPersistCrashRestart(t *testing.T) {
	c := newCluster(t, 3, true)
	c.one("11", 3, true)
	for i := 0; i < 3; i++ { // crash and restart everyone
		c.start(i)
	}
	for i := 0; i < 3; i++ {
		c.disconnect(i)
		c.connect(i)
	}
	c.one("12", 3, true)

	l := c.checkOneLeader()
	c.disconnect(l)
	c.start(l)
	c.connect(l)
	c.one("13", 3, true)

	l2 := c.checkOneLeader()
	c.disconnect(l2)
	c.one("14", 2, true)
	c.start(l2)
	c.connect(l2)
	c.waitCommitted(4, 3) // the restarted node re-applies everything
	f := (l2 + 1) % 3
	c.disconnect(f)
	c.one("15", 2, true)
	c.start(f)
	c.connect(f)
	c.one("16", 3, true)
}

// Figure 8 of the paper with an unreliable network: random crashes,
// restarts, dropped and reordered messages. Safety is checked on every
// apply; at the end the cluster must still agree.
func TestFigure8Unreliable(t *testing.T) {
	c := newCluster(t, 5, false)
	c.one(fmt.Sprint(rand.Int()%10000), 1, true)
	up := 5
	for iter := 0; iter < 120; iter++ {
		if iter == 100 {
			c.net.SetReliable(true)
		}
		leader := -1
		for i := 0; i < 5; i++ {
			if c.isConnected(i) {
				if _, _, ok := c.node(i).Start([]byte(fmt.Sprint(rand.Int() % 10000))); ok {
					leader = i
				}
			}
		}
		if rand.Intn(1000) < 100 {
			time.Sleep(time.Duration(rand.Int63n(int64(electionTimeoutMax / 2))))
		} else {
			time.Sleep(time.Duration(rand.Intn(13)) * time.Millisecond)
		}
		if leader != -1 && rand.Intn(1000) < int(electionTimeoutMax/time.Millisecond)/2 {
			c.crash(leader)
			c.disconnect(leader)
			up--
		}
		if up < 3 {
			s := rand.Intn(5)
			if !c.isConnected(s) {
				c.start(s)
				c.connect(s)
				up++
			}
		}
	}
	for i := 0; i < 5; i++ {
		if !c.isConnected(i) {
			c.start(i)
			c.connect(i)
		}
	}
	c.one(fmt.Sprint(rand.Int()%10000), 5, true)
}

// Many concurrent clients over an unreliable network.
func TestUnreliableAgree(t *testing.T) {
	c := newCluster(t, 5, false)
	var wg sync.WaitGroup
	for iter := 1; iter < 30; iter++ {
		for j := 0; j < 4; j++ {
			wg.Add(1)
			go func(cmd string) {
				defer wg.Done()
				c.one(cmd, 1, true)
			}(fmt.Sprint(iter*100 + j))
		}
		c.one(fmt.Sprint(iter), 1, true)
	}
	c.net.SetReliable(true)
	wg.Wait()
	c.one("100", 5, true)
}

// The same Raft over real TCP connections with net/rpc, as separate
// processes would use it.
func TestRPCTransport(t *testing.T) {
	const n = 3
	ls := make([]net.Listener, n)
	addrs := make([]string, n)
	for i := range ls {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ls[i], addrs[i] = l, l.Addr().String()
	}
	rafts := make([]*Raft, n)
	chs := make([]chan ApplyMsg, n)
	trs := make([]*RPCTransport, n)
	for i := range rafts {
		chs[i] = make(chan ApplyMsg, 100)
		trs[i] = NewRPCTransport(addrs)
		rafts[i] = Make(i, n, trs[i], &MemoryPersister{}, chs[i])
		go Serve(rafts[i], ls[i])
	}
	defer func() {
		for i := range rafts {
			rafts[i].Kill()
			ls[i].Close()
			trs[i].Close()
		}
	}()

	deadline := time.Now().Add(10 * time.Second)
	submitted := 0
	for submitted < 3 && time.Now().Before(deadline) {
		for _, rf := range rafts {
			if _, _, ok := rf.Start([]byte(fmt.Sprint("cmd", submitted))); ok {
				submitted++
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if submitted < 3 {
		t.Fatal("no leader over TCP")
	}
	for i, ch := range chs {
		for k := 0; k < 3; k++ {
			select {
			case m := <-ch:
				if want := fmt.Sprint("cmd", k); string(m.Command) != want || m.Index != k+1 {
					t.Fatalf("node %d applied %q at %d, want %q at %d", i, m.Command, m.Index, want, k+1)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("node %d applied only %d entries", i, k)
			}
		}
	}
}

// Figure 8 rule (5.4.2), deterministically: a leader in term 4 holding an
// entry from term 2 that a majority stores must NOT commit it by counting
// replicas, because a later leader (with a term-3 entry at that index) can
// still overwrite it. It commits only once an entry of its own term is
// replicated on a majority, which commits the earlier one indirectly.
func TestFigure8CommitRule(t *testing.T) {
	rf := &Raft{me: 0, role: leader, term: 4, config: Bootstrap(5), configIndex: 0}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.log = []Entry{{Term: 0}, {Term: 1}, {Term: 2}}
	rf.matchIndex = map[int]int{0: 2, 1: 2, 2: 2, 3: 1, 4: 1} // a majority stores the term-2 entry
	rf.advanceCommit()
	if rf.commitIndex == 2 {
		t.Fatal("leader of term 4 committed a term-2 entry by counting replicas (Figure 8)")
	}
	rf.log = append(rf.log, Entry{Term: 4})
	rf.matchIndex = map[int]int{0: 3, 1: 3, 2: 3, 3: 1, 4: 1}
	rf.advanceCommit()
	if rf.commitIndex != 3 {
		t.Fatalf("commitIndex = %d, want 3 once a term-4 entry is on a majority", rf.commitIndex)
	}
}

// CheckQuorum: a leader that can no longer reach a majority steps down
// within about an election timeout rather than leading forever.
func TestIsolatedLeaderStepsDown(t *testing.T) {
	c := newCluster(t, 3, true)
	l := c.checkOneLeader()
	c.net.Partition([]int{l}, []int{(l + 1) % 3, (l + 2) % 3})
	deadline := time.Now().Add(3 * electionTimeoutMax)
	for {
		if _, ok := c.node(l).State(); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("isolated leader still believes it leads")
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.net.Heal()
	c.one("after", 3, true)
}
