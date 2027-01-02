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

// Persister stores a node's Raft state and its latest snapshot across
// crashes. SaveStateAndSnapshot must replace both atomically: a crash may
// leave the old pair or the new pair, never a mix.
type Persister interface {
	Save(state []byte)
	SaveStateAndSnapshot(state, snapshot []byte)
	Load() []byte
	LoadSnapshot() []byte
}

// MemoryPersister keeps state in memory; Copy hands the "disk" of a crashed
// node to its replacement.
type MemoryPersister struct {
	mu       sync.Mutex
	state    []byte
	snapshot []byte
}

func (p *MemoryPersister) Save(state []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = append([]byte(nil), state...)
}

func (p *MemoryPersister) SaveStateAndSnapshot(state, snapshot []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = append([]byte(nil), state...)
	p.snapshot = append([]byte(nil), snapshot...)
}

func (p *MemoryPersister) Load() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.state...)
}

func (p *MemoryPersister) LoadSnapshot() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.snapshot...)
}

// StateSize and SnapshotSize report how much is stored (for tests).
func (p *MemoryPersister) StateSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.state)
}

func (p *MemoryPersister) SnapshotSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.snapshot)
}

// Copy returns an independent persister holding the same state.
func (p *MemoryPersister) Copy() *MemoryPersister {
	return &MemoryPersister{state: p.Load(), snapshot: p.LoadSnapshot()}
}

// FilePersister keeps state in a file, replaced atomically on every save.
// A snapshot goes to a file of its own, named with a sequence number; the
// state file records that name, so replacing the state file is what
// switches to a new snapshot, and a crash in between leaves the old pair.
type FilePersister struct {
	mu   sync.Mutex
	path string
	snap string // file name (in the same directory) of the current snapshot
	seq  int
}

func NewFilePersister(path string) *FilePersister { return &FilePersister{path: path} }

// fileState is the state file's content.
type fileState struct {
	State    []byte
	Snapshot string
}

func (p *FilePersister) Save(state []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.writeState(state)
}

func (p *FilePersister) SaveStateAndSnapshot(state, snapshot []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	old := p.snap
	p.seq++
	name := fmt.Sprintf("%s.snap.%d", filepath.Base(p.path), p.seq)
	if err := writeFileSync(filepath.Join(filepath.Dir(p.path), name), snapshot); err != nil {
		panic(fmt.Sprintf("consensus: persisting snapshot: %v", err))
	}
	p.snap = name
	p.writeState(state) // the switch: from here on the new pair is loaded
	if old != "" && old != name {
		os.Remove(filepath.Join(filepath.Dir(p.path), old))
	}
}

// writeState replaces the state file atomically. Caller holds mu.
func (p *FilePersister) writeState(state []byte) {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(fileState{State: state, Snapshot: p.snap}); err != nil {
		panic(err)
	}
	if err := writeFileSync(p.path, b.Bytes()); err != nil {
		// Raft must not answer an RPC whose effect it could not persist.
		panic(fmt.Sprintf("consensus: persisting raft state: %v", err))
	}
}

// writeFileSync writes path through a temp file, fsyncs it, renames it
// into place and fsyncs the directory, so the rename itself is durable
// (else a power loss could bring back the previous state and a vote
// already granted).
func writeFileSync(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err == nil {
		_, err = f.Write(data)
		if err == nil {
			err = f.Sync()
		}
		f.Close()
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err == nil {
		var d *os.File
		if d, err = os.Open(filepath.Dir(path)); err == nil {
			err = d.Sync()
			d.Close()
		}
	}
	return err
}

// Load returns the saved state, or nothing for a node that never saved.
// Any other read error is fatal: starting from an empty term and vote
// after losing the real ones could grant a second vote in a term.
func (p *FilePersister) Load() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	b, err := os.ReadFile(p.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		panic(fmt.Sprintf("consensus: reading raft state: %v", err))
	}
	var fs fileState
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&fs); err != nil {
		// A file written before snapshots existed holds the raw state.
		return b
	}
	p.snap = fs.Snapshot
	if _, err := fmt.Sscanf(fs.Snapshot, filepath.Base(p.path)+".snap.%d", &p.seq); err != nil {
		p.seq = 0
	}
	p.removeStaleSnapshots()
	return fs.State
}

// LoadSnapshot returns the snapshot the state file refers to.
func (p *FilePersister) LoadSnapshot() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.snap == "" {
		return nil
	}
	b, err := os.ReadFile(filepath.Join(filepath.Dir(p.path), p.snap))
	if err != nil {
		panic(fmt.Sprintf("consensus: reading snapshot: %v", err))
	}
	return b
}

// removeStaleSnapshots deletes snapshot files a crash left behind (written
// but never switched to, or switched away from but not yet deleted).
func (p *FilePersister) removeStaleSnapshots() {
	dir := filepath.Dir(p.path)
	names, _ := filepath.Glob(filepath.Join(dir, filepath.Base(p.path)+".snap.*"))
	for _, n := range names {
		if filepath.Base(n) != p.snap {
			os.Remove(n)
		}
	}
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
	case "InstallSnapshot":
		rf.HandleInstallSnapshot(args.(*InstallSnapshotArgs), reply.(*InstallSnapshotReply))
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
	case "InstallSnapshot":
		return &InstallSnapshotReply{}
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
	case *InstallSnapshotArgs:
		out := &InstallSnapshotArgs{}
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

func (s *RaftService) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	if !dispatch(s.rf, "InstallSnapshot", args, reply) {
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
	timeout     time.Duration
	snapTimeout time.Duration // InstallSnapshot carries a whole database copy
	mu          sync.Mutex
	addrs       map[int]string
	clients     map[int]*rpc.Client
}

// NewRPCTransport starts with node i at addrs[i]. Servers that join later
// are added with SetAddr (Raft calls it from configuration entries).
func NewRPCTransport(addrs []string) *RPCTransport {
	t := &RPCTransport{timeout: 200 * time.Millisecond, snapTimeout: 5 * time.Second,
		addrs: map[int]string{}, clients: map[int]*rpc.Client{}}
	for i, a := range addrs {
		t.addrs[i] = a
	}
	return t
}

// SetAddr sets (or changes) node id's address.
func (t *RPCTransport) SetAddr(id int, addr string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.addrs[id] == addr {
		return
	}
	t.addrs[id] = addr
	if c := t.clients[id]; c != nil {
		c.Close()
		delete(t.clients, id)
	}
}

func (t *RPCTransport) client(to int) (*rpc.Client, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c := t.clients[to]; c != nil {
		return c, nil
	}
	addr, ok := t.addrs[to]
	if !ok {
		return nil, fmt.Errorf("consensus: no address for node %d", to)
	}
	conn, err := net.DialTimeout("tcp", addr, t.timeout)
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
	timeout := t.timeout
	if method == "InstallSnapshot" {
		timeout = t.snapTimeout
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
	case <-time.After(timeout):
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
