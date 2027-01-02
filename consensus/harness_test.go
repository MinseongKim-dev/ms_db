package consensus

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"
)

// cluster is a test harness in the style of MIT 6.824's Raft config: n nodes
// on a simulated network, with crash/restart and partition controls, and a
// checker that every applied entry agrees across nodes.
type cluster struct {
	t          *testing.T
	n          int
	net        *Network
	mu         sync.Mutex
	rafts      []*Raft
	persisters []*MemoryPersister
	connected  []bool
	gen        []int            // incarnation of each node's applier
	applied    []map[int]string // per node: index -> command
	lastApp    []int
	failure    string

	boot      []Config // configuration each node starts with
	snapEvery int      // >0: every node snapshots every snapEvery entries
	installs  []int    // snapshots delivered to each node by Raft
	leaderOf  map[int]int
	stopMon   chan struct{}
}

func newCluster(t *testing.T, n int, reliable bool) *cluster {
	return newSnapCluster(t, n, reliable, 0)
}

// newSnapCluster is newCluster with every node taking a snapshot of its
// applied commands every snapEvery entries.
func newSnapCluster(t *testing.T, n int, reliable bool, snapEvery int) *cluster {
	c := &cluster{
		t: t, n: n, net: NewNetwork(),
		rafts: make([]*Raft, n), persisters: make([]*MemoryPersister, n),
		connected: make([]bool, n), gen: make([]int, n),
		applied: make([]map[int]string, n), lastApp: make([]int, n),
		boot: make([]Config, n), installs: make([]int, n), snapEvery: snapEvery,
		leaderOf: map[int]int{}, stopMon: make(chan struct{}),
	}
	c.net.SetReliable(reliable)
	for i := 0; i < n; i++ {
		c.boot[i] = Bootstrap(n)
		c.persisters[i] = &MemoryPersister{}
		c.start(i)
		c.connect(i)
	}
	go c.monitorLeaders()
	t.Cleanup(c.cleanup)
	return c
}

// addNode starts a new, empty server that is not in any configuration yet
// (it must be added with a membership change) and returns its ID.
func (c *cluster) addNode() int {
	c.mu.Lock()
	i := c.n
	c.n++
	c.rafts = append(c.rafts, nil)
	c.persisters = append(c.persisters, &MemoryPersister{})
	c.connected = append(c.connected, false)
	c.gen = append(c.gen, 0)
	c.applied = append(c.applied, map[int]string{})
	c.lastApp = append(c.lastApp, 0)
	c.boot = append(c.boot, Config{})
	c.installs = append(c.installs, 0)
	c.mu.Unlock()
	c.start(i)
	c.connect(i)
	return i
}

// monitorLeaders samples every node often and fails the test if two nodes
// ever lead in the same term (election safety), across membership changes.
func (c *cluster) monitorLeaders() {
	for {
		select {
		case <-c.stopMon:
			return
		case <-time.After(5 * time.Millisecond):
		}
		c.mu.Lock()
		rafts := append([]*Raft(nil), c.rafts...)
		c.mu.Unlock()
		for id, rf := range rafts {
			if rf == nil {
				continue
			}
			if term, ok := rf.State(); ok {
				c.mu.Lock()
				if other, seen := c.leaderOf[term]; seen && other != id && c.failure == "" {
					c.failure = fmt.Sprintf("term %d has two leaders: %d and %d", term, other, id)
				}
				c.leaderOf[term] = id
				c.mu.Unlock()
			}
		}
	}
}

func (c *cluster) cleanup() {
	close(c.stopMon)
	for i := range c.rafts {
		if c.rafts[i] != nil {
			c.rafts[i].Kill()
		}
	}
	c.checkFailure()
}

func (c *cluster) checkFailure() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failure != "" {
		c.t.Fatal(c.failure)
	}
}

// start (re)starts node i from its persisted state.
func (c *cluster) start(i int) {
	c.crash(i)
	c.mu.Lock()
	c.gen[i]++
	gen := c.gen[i]
	c.applied[i] = map[int]string{}
	c.lastApp[i] = 0
	c.mu.Unlock()
	ch := make(chan ApplyMsg)
	c.mu.Lock()
	boot := c.boot[i]
	c.mu.Unlock()
	rf := MakeNode(i, boot, c.net.End(i), c.persisters[i], ch)
	c.mu.Lock()
	c.rafts[i] = rf
	c.mu.Unlock()
	c.net.Attach(i, rf)
	go c.applier(i, gen, ch)
}

// crash kills node i; its persisted state survives for a restart.
func (c *cluster) crash(i int) {
	c.mu.Lock()
	rf := c.rafts[i]
	c.rafts[i] = nil
	c.mu.Unlock()
	if rf != nil {
		rf.Kill()
		// The dead node must not keep writing to the "disk" the next
		// incarnation reads.
		c.persisters[i] = c.persisters[i].Copy()
	}
}

// applier checks state machine safety: no two nodes apply different
// commands at the same index, and each node applies in order. Snapshots
// count as applying every command they contain.
func (c *cluster) applier(i, gen int, ch <-chan ApplyMsg) {
	for m := range ch {
		c.mu.Lock()
		if c.gen[i] != gen {
			c.mu.Unlock()
			continue
		}
		if m.SnapshotValid {
			c.installSnapshot(i, m)
			c.mu.Unlock()
			continue
		}
		cmd := string(m.Command)
		switch m.Kind {
		case KindNoop:
			cmd = "noop"
		case KindConfig:
			cmd = "config " + m.Config.String()
		}
		c.check(i, m.Index, cmd)
		if m.Index != c.lastApp[i]+1 && c.failure == "" {
			c.failure = fmt.Sprintf("node %d applied index %d after %d", i, m.Index, c.lastApp[i])
		}
		c.lastApp[i] = m.Index
		c.applied[i][m.Index] = cmd
		rf := c.rafts[i]
		var snap []byte
		if c.snapEvery > 0 && m.Index%c.snapEvery == 0 {
			snap = c.encodeApplied(i, m.Index)
		}
		c.mu.Unlock()
		if snap != nil && rf != nil {
			rf.Snapshot(m.Index, snap)
		}
	}
}

// check records a safety violation if another node applied something else
// at index. Caller holds mu.
func (c *cluster) check(i, index int, cmd string) {
	for j := 0; j < c.n; j++ {
		if old, ok := c.applied[j][index]; ok && old != cmd && c.failure == "" {
			c.failure = fmt.Sprintf("safety violated at index %d: node %d applied %q, node %d applied %q", index, j, old, i, cmd)
		}
	}
}

// encodeApplied is node i's snapshot: its applied commands 1..upto in
// order. Caller holds mu.
func (c *cluster) encodeApplied(i, upto int) []byte {
	cmds := make([]string, upto)
	for k := 1; k <= upto; k++ {
		v, ok := c.applied[i][k]
		if !ok && c.failure == "" {
			c.failure = fmt.Sprintf("node %d snapshots at %d without having applied %d", i, upto, k)
		}
		cmds[k-1] = v
	}
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(cmds); err != nil {
		panic(err)
	}
	return b.Bytes()
}

// installSnapshot replaces node i's applied commands with a snapshot's.
// Caller holds mu.
func (c *cluster) installSnapshot(i int, m ApplyMsg) {
	var cmds []string
	if err := gob.NewDecoder(bytes.NewReader(m.Snapshot)).Decode(&cmds); err != nil {
		c.failure = fmt.Sprintf("node %d: undecodable snapshot: %v", i, err)
		return
	}
	if len(cmds) != m.SnapshotIndex && c.failure == "" {
		c.failure = fmt.Sprintf("node %d: snapshot at %d holds %d commands", i, m.SnapshotIndex, len(cmds))
	}
	if m.SnapshotIndex < c.lastApp[i] && c.failure == "" {
		c.failure = fmt.Sprintf("node %d: snapshot at %d would move it back from %d", i, m.SnapshotIndex, c.lastApp[i])
	}
	c.installs[i]++
	c.applied[i] = map[int]string{}
	for k, cmd := range cmds {
		c.check(i, k+1, cmd)
		c.applied[i][k+1] = cmd
	}
	c.lastApp[i] = m.SnapshotIndex
}

func (c *cluster) connect(i int) {
	c.mu.Lock()
	c.connected[i] = true
	c.mu.Unlock()
	c.net.Connect(i, true)
}

func (c *cluster) disconnect(i int) {
	c.mu.Lock()
	c.connected[i] = false
	c.mu.Unlock()
	c.net.Connect(i, false)
}

func (c *cluster) node(i int) *Raft {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rafts[i]
}

func (c *cluster) isConnected(i int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected[i] && c.rafts[i] != nil
}

// checkOneLeader waits until exactly one connected node leads in the
// latest term, and fails if any term ever has two leaders.
func (c *cluster) checkOneLeader() int {
	c.t.Helper()
	for iter := 0; iter < 10; iter++ {
		time.Sleep(time.Duration(450+rand.Intn(100)) * time.Millisecond)
		leaders := map[int][]int{}
		for i := 0; i < c.n; i++ {
			if !c.isConnected(i) {
				continue
			}
			if term, ok := c.node(i).State(); ok {
				leaders[term] = append(leaders[term], i)
			}
		}
		last := -1
		for term, ls := range leaders {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ls), ls)
			}
			if term > last {
				last = term
			}
		}
		if last >= 0 {
			return leaders[last][0]
		}
	}
	c.t.Fatal("no leader elected")
	return -1
}

func (c *cluster) checkNoLeader() {
	c.t.Helper()
	for i := 0; i < c.n; i++ {
		if c.isConnected(i) {
			if _, ok := c.node(i).State(); ok {
				c.t.Fatalf("node %d leads but should not be able to", i)
			}
		}
	}
}

// checkTerms returns the term all connected nodes agree on.
func (c *cluster) checkTerms() int {
	c.t.Helper()
	term := -1
	for i := 0; i < c.n; i++ {
		if c.isConnected(i) {
			t, _ := c.node(i).State()
			if term == -1 {
				term = t
			} else if t != term {
				c.t.Fatalf("nodes disagree on term: %d vs %d", term, t)
			}
		}
	}
	return term
}

// nCommitted counts nodes that applied index, and returns the command.
func (c *cluster) nCommitted(index int) (int, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failure != "" {
		c.t.Fatal(c.failure)
	}
	count, cmd := 0, ""
	for i := 0; i < c.n; i++ {
		if v, ok := c.applied[i][index]; ok {
			count++
			cmd = v
		}
	}
	return count, cmd
}

// one submits cmd to whichever node leads and waits until at least
// expected nodes applied it at the same index. With retry, a submission
// that loses leadership is tried again. It returns the index.
func (c *cluster) one(cmd string, expected int, retry bool) int {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	start := 0
	for time.Now().Before(deadline) {
		index := -1
		n := c.size()
		for k := 0; k < n; k++ {
			start = (start + 1) % n
			if !c.isConnected(start) {
				continue
			}
			if i, _, ok := c.node(start).Start([]byte(cmd)); ok {
				index = i
				break
			}
		}
		if index != -1 {
			t0 := time.Now()
			for time.Since(t0) < 2*time.Second {
				if n, v := c.nCommitted(index); n >= expected && v == cmd {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !retry {
				c.t.Fatalf("one(%q) failed to reach agreement", cmd)
			}
		} else {
			time.Sleep(50 * time.Millisecond)
		}
	}
	c.t.Fatalf("one(%q) failed to reach agreement before the deadline", cmd)
	return -1
}

func (c *cluster) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

// waitCommitted waits for at least n nodes to apply index.
func (c *cluster) waitCommitted(index, n int) string {
	c.t.Helper()
	for to := 10 * time.Millisecond; ; to *= 2 {
		if k, v := c.nCommitted(index); k >= n {
			return v
		}
		if to > time.Second {
			c.t.Fatalf("only %d nodes applied index %d, want %d", func() int { k, _ := c.nCommitted(index); return k }(), index, n)
		}
		time.Sleep(to)
	}
}
