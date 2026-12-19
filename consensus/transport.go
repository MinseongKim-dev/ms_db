package consensus

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Transport sends one RPC to peer `to` and reports whether a reply came
// back. A false return means the request or reply was lost or the call
// timed out; the caller must not assume the peer did or did not act on it.
type Transport interface {
	Call(to int, method string, args, reply any) bool
}

// Persister stores a node's Raft state across crashes.
type Persister interface {
	Save(state []byte)
	Load() []byte
}

// MemoryPersister keeps state in memory; Copy hands the "disk" of a crashed
// node to its replacement.
type MemoryPersister struct {
	mu    sync.Mutex
	state []byte
}

func (p *MemoryPersister) Save(state []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = append([]byte(nil), state...)
}

func (p *MemoryPersister) Load() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.state...)
}

// Copy returns an independent persister holding the same state.
func (p *MemoryPersister) Copy() *MemoryPersister {
	return &MemoryPersister{state: p.Load()}
}

// FilePersister keeps state in a file, replaced atomically on every save.
type FilePersister struct {
	mu   sync.Mutex
	path string
}

func NewFilePersister(path string) *FilePersister { return &FilePersister{path: path} }

func (p *FilePersister) Save(state []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	tmp := p.path + ".tmp"
	f, err := os.Create(tmp)
	if err == nil {
		_, err = f.Write(state)
		if err == nil {
			err = f.Sync()
		}
		f.Close()
	}
	if err == nil {
		err = os.Rename(tmp, p.path)
	}
	if err == nil {
		// The rename itself must be durable too, or a power loss could
		// bring back the previous state (and a vote already granted).
		var d *os.File
		if d, err = os.Open(filepath.Dir(p.path)); err == nil {
			err = d.Sync()
			d.Close()
		}
	}
	if err != nil {
		// Raft must not answer an RPC whose effect it could not persist.
		panic(fmt.Sprintf("consensus: persisting raft state: %v", err))
	}
}

// Load returns the saved state, or nothing for a node that never saved.
// Any other read error is fatal: starting from an empty term and vote
// after losing the real ones could grant a second vote in a term.
func (p *FilePersister) Load() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	b, err := os.ReadFile(p.path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		panic(fmt.Sprintf("consensus: reading raft state: %v", err))
	}
	return b
}

// dispatch routes an RPC by name to a node's handlers.
func dispatch(rf *Raft, method string, args, reply any) bool {
	if rf.dead.Load() {
		return false // a dead node does not answer
	}
	switch method {
	case "RequestVote":
		rf.HandleRequestVote(args.(*RequestVoteArgs), reply.(*RequestVoteReply))
	case "AppendEntries":
		rf.HandleAppendEntries(args.(*AppendEntriesArgs), reply.(*AppendEntriesReply))
	default:
		return false
	}
	return true
}

// ---- simulated network (for tests, in the style of MIT 6.824 labrpc) ----

// Network connects nodes in one process. It can disconnect nodes, split
// them into partitions, and drop, delay or reorder messages. Arguments and
// replies are copied through gob, so nodes never share memory.
type Network struct {
	mu        sync.Mutex
	nodes     map[int]*Raft
	connected map[int]bool
	group     map[int]int // partition id; nodes talk only within a group
	reliable  bool
	rpcs      int
}

func NewNetwork() *Network {
	return &Network{nodes: map[int]*Raft{}, connected: map[int]bool{}, group: map[int]int{}, reliable: true}
}

// Attach registers rf as node id (replacing a previous incarnation).
func (n *Network) Attach(id int, rf *Raft) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nodes[id] = rf
}

// Connect or disconnect node id from everyone.
func (n *Network) Connect(id int, on bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.connected[id] = on
}

// Partition puts each listed set of nodes in its own group. Nodes in
// different groups cannot talk; Heal undoes it.
func (n *Network) Partition(groups ...[]int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for g, ids := range groups {
		for _, id := range ids {
			n.group[id] = g
		}
	}
}

func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = map[int]int{}
}

// SetReliable(false) drops about 10% of requests and replies and delays
// every message by up to 27ms, which also reorders them.
func (n *Network) SetReliable(r bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.reliable = r
}

// RPCCount is the number of RPCs attempted so far.
func (n *Network) RPCCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.rpcs
}

// End returns node from's view of the network.
func (n *Network) End(from int) Transport { return &netEnd{n: n, from: from} }

type netEnd struct {
	n    *Network
	from int
}

func (e *netEnd) Call(to int, method string, args, reply any) bool {
	n := e.n
	n.mu.Lock()
	n.rpcs++
	ok := n.connected[e.from] && n.connected[to] && n.group[e.from] == n.group[to]
	target := n.nodes[to]
	reliable := n.reliable
	n.mu.Unlock()

	if !reliable {
		time.Sleep(time.Duration(rand.Intn(27)) * time.Millisecond)
		if rand.Intn(10) == 0 {
			return false // request lost
		}
	}
	if !ok || target == nil {
		// A dead link times out rather than failing fast.
		time.Sleep(time.Duration(10+rand.Intn(40)) * time.Millisecond)
		return false
	}
	in, err := gobCopy(args)
	if err != nil {
		return false
	}
	out := newReply(method)
	if out == nil || !dispatch(target, method, in, out) {
		return false
	}
	// The receiver may have been cut off while handling the call.
	n.mu.Lock()
	still := n.connected[e.from] && n.connected[to] && n.group[e.from] == n.group[to]
	n.mu.Unlock()
	if !still || (!reliable && rand.Intn(10) == 0) {
		return false // reply lost
	}
	return gobInto(out, reply) == nil
}

func newReply(method string) any {
	switch method {
	case "RequestVote":
		return &RequestVoteReply{}
	case "AppendEntries":
		return &AppendEntriesReply{}
	}
	return nil
}

func gobCopy(v any) (any, error) {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(v); err != nil {
		return nil, err
	}
	switch v.(type) {
	case *RequestVoteArgs:
		out := &RequestVoteArgs{}
		return out, gob.NewDecoder(&b).Decode(out)
	case *AppendEntriesArgs:
		out := &AppendEntriesArgs{}
		return out, gob.NewDecoder(&b).Decode(out)
	}
	return nil, fmt.Errorf("consensus: unknown RPC args %T", v)
}

func gobInto(src, dst any) error {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(src); err != nil {
		return err
	}
	return gob.NewDecoder(&b).Decode(dst)
}

// ---- net/rpc transport (real processes) ----

// RaftService exposes a node's handlers over net/rpc.
type RaftService struct{ rf *Raft }

var errDead = errors.New("consensus: node is dead")

func (s *RaftService) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	if !dispatch(s.rf, "RequestVote", args, reply) {
		return errDead
	}
	return nil
}

func (s *RaftService) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	if !dispatch(s.rf, "AppendEntries", args, reply) {
		return errDead
	}
	return nil
}

// Serve answers Raft RPCs for rf on l until l is closed.
func Serve(rf *Raft, l net.Listener) {
	srv := rpc.NewServer()
	if err := srv.RegisterName("Raft", &RaftService{rf: rf}); err != nil {
		panic(err)
	}
	srv.Accept(l)
}

// RPCTransport calls peers over TCP with net/rpc, redialing broken
// connections and giving each call a deadline.
type RPCTransport struct {
	addrs   []string
	timeout time.Duration
	mu      sync.Mutex
	clients map[int]*rpc.Client
}

func NewRPCTransport(addrs []string) *RPCTransport {
	return &RPCTransport{addrs: addrs, timeout: 200 * time.Millisecond, clients: map[int]*rpc.Client{}}
}

func (t *RPCTransport) client(to int) (*rpc.Client, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c := t.clients[to]; c != nil {
		return c, nil
	}
	conn, err := net.DialTimeout("tcp", t.addrs[to], t.timeout)
	if err != nil {
		return nil, err
	}
	c := rpc.NewClient(conn)
	t.clients[to] = c
	return c, nil
}

func (t *RPCTransport) drop(to int, c *rpc.Client) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.clients[to] == c {
		delete(t.clients, to)
		c.Close()
	}
}

// Call runs the RPC in its own goroutine (net/rpc writes synchronously and
// could block on a full send buffer) and gives up after the timeout. On a
// timeout or error the connection is dropped, which also unblocks that
// goroutine, and the next call redials: a silently dead connection is never
// reused. The caller must not read reply after a false return.
func (t *RPCTransport) Call(to int, method string, args, reply any) bool {
	c, err := t.client(to)
	if err != nil {
		return false
	}
	done := make(chan error, 1)
	go func() { done <- c.Call("Raft."+method, args, reply) }()
	select {
	case err := <-done:
		if err != nil {
			t.drop(to, c)
			return false
		}
		return true
	case <-time.After(t.timeout):
		t.drop(to, c)
		return false
	}
}

// Close closes every connection.
func (t *RPCTransport) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for to, c := range t.clients {
		c.Close()
		delete(t.clients, to)
	}
}
