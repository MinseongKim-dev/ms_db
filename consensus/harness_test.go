package consensus

import (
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
}

func newCluster(t *testing.T, n int, reliable bool) *cluster {
	c := &cluster{
		t: t, n: n, net: NewNetwork(),
		rafts: make([]*Raft, n), persisters: make([]*MemoryPersister, n),
		connected: make([]bool, n), gen: make([]int, n),
		applied: make([]map[int]string, n), lastApp: make([]int, n),
	}
	c.net.SetReliable(reliable)
	for i := 0; i < n; i++ {
		c.persisters[i] = &MemoryPersister{}
		c.start(i)
		c.connect(i)
	}
	t.Cleanup(c.cleanup)
	return c
}

func (c *cluster) cleanup() {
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
	rf := Make(i, c.n, c.net.End(i), c.persisters[i], ch)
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
// commands at the same index, and each node applies in order.
func (c *cluster) applier(i, gen int, ch <-chan ApplyMsg) {
	for m := range ch {
		c.mu.Lock()
		if c.gen[i] != gen {
			c.mu.Unlock()
			continue
		}
		cmd := string(m.Command)
		for j := 0; j < c.n; j++ {
			if old, ok := c.applied[j][m.Index]; ok && old != cmd && c.failure == "" {
				c.failure = fmt.Sprintf("safety violated at index %d: node %d applied %q, node %d applied %q", m.Index, j, old, i, cmd)
			}
		}
		if m.Index != c.lastApp[i]+1 && c.failure == "" {
			c.failure = fmt.Sprintf("node %d applied index %d after %d", i, m.Index, c.lastApp[i])
		}
		c.lastApp[i] = m.Index
		c.applied[i][m.Index] = cmd
		c.mu.Unlock()
	}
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
		for k := 0; k < c.n; k++ {
			start = (start + 1) % c.n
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
