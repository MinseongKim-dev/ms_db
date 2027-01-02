// Package consensus implements Raft (Ongaro & Ousterhout, 2014): leader
// election and log replication, with persistence of term, vote and log so a
// node survives crashes, log compaction through snapshots (section 7), and
// cluster membership changes one server at a time (Ongaro's dissertation,
// chapter 4).
//
// The implementation follows Figure 2 of the paper closely; comments point
// at the rule each step implements. Everything a node does happens under
// one mutex, and no RPC or channel send is ever made while holding it.
//
// Log indexes are absolute: they keep counting across snapshots. rf.log[0]
// is a sentinel that stands for the last entry covered by the snapshot
// (index snapIndex, term snapTerm); with no snapshot it is index 0, term 0.
package consensus

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// EntryKind tells commands apart from entries Raft adds for itself. The
// zero value is a command, so logs persisted before kinds existed still
// decode as commands.
type EntryKind uint8

const (
	KindCommand EntryKind = iota
	// KindNoop carries nothing. A new leader appends one before its first
	// membership change (see ChangeConfig).
	KindNoop
	// KindConfig carries a new cluster configuration.
	KindConfig
)

// Entry is one log entry.
type Entry struct {
	Term    int
	Kind    EntryKind
	Command []byte
	Config  *Config // KindConfig only
}

// Config is a cluster configuration. Voters elect leaders and make up
// majorities; learners only receive the log (a new server catches up as a
// learner before it is allowed to vote, dissertation section 4.2.1). Addrs
// optionally maps node IDs to transport addresses, so a real-network
// transport can reach a server that joined after it started.
type Config struct {
	Voters   []int
	Learners []int
	Addrs    map[int]string
}

// IsVoter and IsLearner report membership.
func (c Config) IsVoter(id int) bool   { return slices.Contains(c.Voters, id) }
func (c Config) IsLearner(id int) bool { return slices.Contains(c.Learners, id) }

// Members are voters and learners: everyone a leader replicates to.
func (c Config) Members() []int { return append(slices.Clone(c.Voters), c.Learners...) }

func (c Config) clone() Config {
	out := Config{Voters: slices.Clone(c.Voters), Learners: slices.Clone(c.Learners)}
	if c.Addrs != nil {
		out.Addrs = make(map[int]string, len(c.Addrs))
		for k, v := range c.Addrs {
			out.Addrs[k] = v
		}
	}
	return out
}

func (c Config) String() string {
	return fmt.Sprintf("voters=%v learners=%v", c.Voters, c.Learners)
}

// Bootstrap is the configuration of a cluster that starts with nodes
// 0..n-1 as voters.
func Bootstrap(n int) Config {
	c := Config{}
	for i := 0; i < n; i++ {
		c.Voters = append(c.Voters, i)
	}
	return c
}

// ApplyMsg delivers, in log order, either a committed entry or a snapshot
// that replaces everything the state machine applied so far.
type ApplyMsg struct {
	Index   int
	Term    int
	Kind    EntryKind
	Command []byte  // KindCommand
	Config  *Config // KindConfig

	// SnapshotValid: install Snapshot, which covers every entry up to and
	// including SnapshotIndex. The next entry delivered is SnapshotIndex+1.
	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex int
	SnapshotTerm  int
}

type role int

const (
	follower role = iota
	candidate
	leader
)

// Timing. Heartbeats must be much shorter than the election timeout, and
// the timeout randomized so that split votes resolve.
const (
	heartbeatInterval  = 50 * time.Millisecond
	electionTimeoutMin = 250 * time.Millisecond
	electionTimeoutMax = 500 * time.Millisecond
	tickInterval       = 10 * time.Millisecond
)

// Errors from ChangeConfig.
var (
	ErrRaftNotLeader = errors.New("consensus: not the leader")
	// ErrConfigPending: an earlier change is not committed yet, or this
	// leader has not yet committed an entry of its own term. Retry shortly.
	ErrConfigPending = errors.New("consensus: a configuration change is still in progress; retry")
	// ErrNotCaughtUp: the learner to promote lags behind the commit index.
	ErrNotCaughtUp = errors.New("consensus: learner has not caught up with the log yet; retry")
	ErrBadChange   = errors.New("consensus: invalid configuration change")
)

// Raft is one node.
type Raft struct {
	mu        sync.Mutex
	me        int
	tr        Transport
	persister Persister
	applyCh   chan<- ApplyMsg
	applyCond *sync.Cond
	dead      atomic.Bool
	killed    chan struct{} // closed by Kill
	killOnce  sync.Once

	// Persistent state (Figure 2), saved before answering any RPC.
	term     int
	votedFor int     // -1: none
	log      []Entry // log[0] is the sentinel at snapIndex

	// Snapshot (section 7): everything up to snapIndex lives only in the
	// snapshot. Saved together with the trimmed log.
	snapIndex  int
	snapTerm   int
	snapConfig Config // configuration in force at snapIndex
	snapshot   []byte

	// config is the latest configuration in the log, committed or not:
	// with single-server changes a server uses a new configuration as soon
	// as the entry is in its log (dissertation 4.1). configIndex is that
	// entry's index (snapIndex if the configuration came from the
	// snapshot).
	config      Config
	configIndex int

	// Volatile state.
	role          role
	leaderID      int // last known leader of the current term, -1 unknown
	commitIndex   int
	lastApplied   int
	lastHeard     time.Time     // last valid leader contact or granted vote
	leaderContact time.Time     // last AppendEntries/InstallSnapshot from a current leader
	timeout       time.Duration // current randomized election timeout
	lastBeat      time.Time     // leader: last heartbeat round
	preVoteSeq    int           // invalidates replies to an earlier pre-vote round

	// Leader state, reinitialized after each election. Keyed by node ID,
	// since membership changes.
	nextIndex  map[int]int
	matchIndex map[int]int
	lastAck    map[int]time.Time // last successful reply from each peer
}

// Make creates node me of a cluster that starts with nodes 0..n-1 as voters.
func Make(me, n int, tr Transport, p Persister, applyCh chan<- ApplyMsg) *Raft {
	return MakeNode(me, Bootstrap(n), tr, p, applyCh)
}

// MakeNode creates node me, restoring persisted state, and starts its
// background goroutines. boot is the configuration the cluster started
// with; every founding member must pass the same one. A server that will
// join an existing cluster passes an empty Config: it never starts an
// election and learns the real configuration from the leader. Committed
// entries and snapshots are sent on applyCh.
func MakeNode(me int, boot Config, tr Transport, p Persister, applyCh chan<- ApplyMsg) *Raft {
	rf := &Raft{
		me: me, tr: tr, persister: p, applyCh: applyCh,
		votedFor:   -1,
		leaderID:   -1,
		log:        []Entry{{Term: 0}},
		snapConfig: boot.clone(),
		killed:     make(chan struct{}),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.restore(p.Load(), p.LoadSnapshot())
	rf.recomputeConfig()
	rf.resetElectionTimer()
	go rf.ticker()
	go rf.applier()
	return rf
}

// ---- index helpers (caller holds mu) ----

func (rf *Raft) lastIndex() int     { return rf.snapIndex + len(rf.log) - 1 }
func (rf *Raft) lastTerm() int      { return rf.log[len(rf.log)-1].Term }
func (rf *Raft) termAt(i int) int   { return rf.log[i-rf.snapIndex].Term }
func (rf *Raft) entry(i int) Entry  { return rf.log[i-rf.snapIndex] }
func (rf *Raft) from(i int) []Entry { return rf.log[i-rf.snapIndex:] }

// State returns the current term and whether this node believes it leads.
func (rf *Raft) State() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.term, rf.role == leader
}

// Stats is a read-only picture of a node for observers (Studio).
type Stats struct {
	ID          int    `json:"id"`
	Term        int    `json:"term"`
	Role        string `json:"role"`
	Leader      int    `json:"leader"` // last known leader, -1 unknown
	CommitIndex int    `json:"commitIndex"`
	LastApplied int    `json:"lastApplied"`
	LogLen      int    `json:"logLen"`    // entries after the snapshot, excluding the sentinel
	SnapIndex   int    `json:"snapIndex"` // last index covered by the snapshot
	Voters      []int  `json:"voters"`
	Learners    []int  `json:"learners"`
}

// Stats reports the node's state.
func (rf *Raft) Stats() Stats {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return Stats{
		ID: rf.me, Term: rf.term, Role: [...]string{"follower", "candidate", "leader"}[rf.role],
		Leader: rf.leaderID, CommitIndex: rf.commitIndex, LastApplied: rf.lastApplied, LogLen: len(rf.log) - 1,
		SnapIndex: rf.snapIndex, Voters: slices.Clone(rf.config.Voters), Learners: slices.Clone(rf.config.Learners),
	}
}

// Config returns the latest configuration in this node's log.
func (rf *Raft) Config() Config {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.config.clone()
}

// Start proposes command. If this node is not the leader it returns false
// at once. Otherwise it returns the index the command will have if it is
// ever committed, and the current term. There is no guarantee it commits:
// leadership may be lost first.
func (rf *Raft) Start(command []byte) (index, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != leader || rf.dead.Load() {
		return -1, rf.term, false
	}
	return rf.appendOwn(Entry{Term: rf.term, Command: append([]byte(nil), command...)}), rf.term, true
}

// appendOwn appends an entry as leader and starts replicating it. Caller
// holds mu.
func (rf *Raft) appendOwn(e Entry) int {
	rf.log = append(rf.log, e)
	if e.Kind == KindConfig {
		rf.recomputeConfig()
	}
	rf.persist()
	idx := rf.lastIndex()
	rf.advanceCommit() // commits at once in a cluster of one
	rf.broadcastAppend()
	return idx
}

// Kill stops the node: no more RPCs are answered or sent and nothing more
// is applied. Its persisted state stays for a restart.
func (rf *Raft) Kill() {
	rf.dead.Store(true)
	rf.killOnce.Do(func() { close(rf.killed) })
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
}

// ---- persistence ----

type persistent struct {
	Term       int
	VotedFor   int
	Log        []Entry
	SnapIndex  int
	SnapTerm   int
	SnapConfig *Config // nil in state saved before snapshots existed
}

func (rf *Raft) encodeState() []byte {
	var b bytes.Buffer
	cfg := rf.snapConfig
	if err := gob.NewEncoder(&b).Encode(persistent{rf.term, rf.votedFor, rf.log, rf.snapIndex, rf.snapTerm, &cfg}); err != nil {
		panic(err) // encoding plain structs cannot fail
	}
	return b.Bytes()
}

// persist saves term, vote and log. Caller holds mu. A killed node saves
// nothing: its successor may already be using the same storage.
func (rf *Raft) persist() {
	if rf.dead.Load() {
		return
	}
	rf.persister.Save(rf.encodeState())
}

// persistWithSnapshot saves the state and the snapshot atomically: after a
// crash the trimmed log is never found without the snapshot that replaces
// the trimmed part.
func (rf *Raft) persistWithSnapshot() {
	if rf.dead.Load() {
		return
	}
	rf.persister.SaveStateAndSnapshot(rf.encodeState(), rf.snapshot)
}

func (rf *Raft) restore(data, snapshot []byte) {
	if len(data) == 0 {
		return
	}
	var ps persistent
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&ps); err != nil {
		panic("consensus: corrupt persisted state: " + err.Error())
	}
	rf.term, rf.votedFor, rf.log = ps.Term, ps.VotedFor, ps.Log
	rf.snapIndex, rf.snapTerm = ps.SnapIndex, ps.SnapTerm
	if ps.SnapConfig != nil {
		rf.snapConfig = *ps.SnapConfig
	}
	if rf.snapIndex > 0 {
		if len(snapshot) == 0 {
			panic("consensus: persisted state refers to a snapshot that is missing")
		}
		rf.snapshot = snapshot
		// Everything in the snapshot was committed. lastApplied stays 0, so
		// the applier hands the snapshot to the state machine first.
		rf.commitIndex = rf.snapIndex
	}
}

// recomputeConfig sets config from the last configuration entry in the
// log, or from the snapshot if there is none. It runs after any change to
// the log: an uncommitted configuration entry that a new leader truncates
// takes its configuration with it. Caller holds mu.
func (rf *Raft) recomputeConfig() {
	cfg, idx := rf.snapConfig, rf.snapIndex
	for i := len(rf.log) - 1; i > 0; i-- {
		if rf.log[i].Kind == KindConfig {
			cfg, idx = *rf.log[i].Config, rf.snapIndex+i
			break
		}
	}
	rf.config, rf.configIndex = cfg.clone(), idx
	if s, ok := rf.tr.(interface{ SetAddr(id int, addr string) }); ok {
		for id, a := range cfg.Addrs {
			s.SetAddr(id, a)
		}
	}
	if rf.role == leader {
		for _, p := range rf.config.Members() {
			if _, ok := rf.nextIndex[p]; !ok {
				rf.nextIndex[p] = rf.lastIndex() + 1
				rf.matchIndex[p] = 0
				rf.lastAck[p] = time.Now()
			}
		}
	}
}

// configAt returns the configuration in force at index i (> snapIndex).
// Caller holds mu.
func (rf *Raft) configAt(i int) Config {
	for j := i; j > rf.snapIndex; j-- {
		if e := rf.entry(j); e.Kind == KindConfig {
			return e.Config.clone()
		}
	}
	return rf.snapConfig.clone()
}

// ---- snapshots ----

// Snapshot tells Raft that the state machine has saved everything up to
// and including index in snapshot, so the log up to index can go. The
// state machine calls it only for an index it has applied, hence committed.
// (The applier counts an entry as applied only after the channel send
// returns, so lastApplied may still lag by one here; commitIndex does not.)
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead.Load() || index <= rf.snapIndex || index > rf.commitIndex {
		return
	}
	rf.snapConfig = rf.configAt(index)
	rf.snapTerm = rf.termAt(index)
	rf.log = append([]Entry{{Term: rf.snapTerm}}, rf.from(index+1)...)
	rf.snapIndex = index
	rf.snapshot = append([]byte(nil), snapshot...)
	rf.persistWithSnapshot()
}

// ---- timers ----

func (rf *Raft) resetElectionTimer() {
	rf.lastHeard = time.Now()
	span := int64(electionTimeoutMax - electionTimeoutMin)
	rf.timeout = electionTimeoutMin + time.Duration(rand.Int63n(span))
}

func (rf *Raft) ticker() {
	for !rf.dead.Load() {
		time.Sleep(tickInterval)
		rf.mu.Lock()
		switch {
		case rf.role == leader && !rf.hasQuorum():
			// CheckQuorum: a leader cut off from a majority steps down
			// instead of accepting commands it can never commit and
			// leaving clients waiting on it.
			rf.role = follower
			rf.leaderID = -1
			rf.resetElectionTimer()
		case rf.role == leader && time.Since(rf.lastBeat) >= heartbeatInterval:
			rf.broadcastAppend()
		case rf.role != leader && time.Since(rf.lastHeard) >= rf.timeout:
			// Only a voter may campaign: a learner, a server that is
			// still joining, or one removed from the cluster would only
			// disrupt it.
			if rf.config.IsVoter(rf.me) {
				rf.startPreVote()
			} else {
				rf.resetElectionTimer()
			}
		}
		rf.mu.Unlock()
	}
}

// becomeFollower adopts a newer term (rule for all servers: if an RPC
// carries term T > currentTerm, set currentTerm = T and convert to
// follower). Caller holds mu and persists.
func (rf *Raft) becomeFollower(term int) {
	if term > rf.term {
		rf.term = term
		rf.votedFor = -1
		rf.leaderID = -1
	}
	rf.role = follower
}

// Leader returns the node last known to lead the current term, or -1.
func (rf *Raft) Leader() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.leaderID
}

// ---- elections ----

// RequestVoteArgs and the other RPC types are exported for net/rpc and gob.
type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
	// PreVote asks "would you vote for me in Term?" without anyone
	// changing term or vote (dissertation 9.6).
	PreVote bool
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// startPreVote runs the pre-vote phase (dissertation 9.6): before
// incrementing its term, a would-be candidate asks the voters whether they
// would vote for it, and campaigns for real only if a majority would. A
// server that cannot win (its log is behind, or the others still hear a
// leader) therefore never raises its term. Without this, a server that
// was partitioned away, or removed from the cluster without learning it,
// keeps raising its term; once it can reach the others again, the leader
// sees that higher term in a reply and steps down, and while it is being
// re-added that can repeat forever, since its lower-term AppendEntries
// carrying the new configuration are all rejected. Caller holds mu.
func (rf *Raft) startPreVote() {
	rf.resetElectionTimer()
	rf.preVoteSeq++
	seq, term := rf.preVoteSeq, rf.term
	args := RequestVoteArgs{Term: term + 1, CandidateID: rf.me, LastLogIndex: rf.lastIndex(), LastLogTerm: rf.lastTerm(), PreVote: true}
	granted := map[int]bool{rf.me: true}
	if rf.isMajority(granted, rf.config.Voters) {
		rf.startElection()
		return
	}
	for _, p := range rf.config.Voters {
		if p == rf.me {
			continue
		}
		go func(p int) {
			var reply RequestVoteReply
			if !rf.tr.Call(p, "RequestVote", &args, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.dead.Load() {
				return
			}
			if reply.Term > rf.term {
				rf.becomeFollower(reply.Term)
				rf.persist()
				return
			}
			if rf.preVoteSeq != seq || rf.term != term || rf.role == leader || !reply.VoteGranted {
				return
			}
			if rf.leaderID != -1 && time.Since(rf.leaderContact) < electionTimeoutMin {
				return // a leader showed up meanwhile
			}
			granted[p] = true
			if rf.isMajority(granted, rf.config.Voters) {
				rf.preVoteSeq++ // count this round once
				rf.startElection()
			}
		}(p)
	}
}

// startElection: increment term, vote for self, reset the timer, ask
// every voter. Caller holds mu.
func (rf *Raft) startElection() {
	rf.role = candidate
	rf.leaderID = -1
	rf.term++
	rf.votedFor = rf.me
	rf.persist()
	rf.resetElectionTimer()
	term := rf.term
	args := RequestVoteArgs{Term: term, CandidateID: rf.me, LastLogIndex: rf.lastIndex(), LastLogTerm: rf.lastTerm()}
	granted := map[int]bool{rf.me: true}
	if rf.isMajority(granted, rf.config.Voters) { // a cluster of one
		rf.becomeLeader()
		return
	}
	for _, p := range rf.config.Voters {
		if p == rf.me {
			continue
		}
		go func(p int) {
			var reply RequestVoteReply
			if !rf.tr.Call(p, "RequestVote", &args, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.dead.Load() {
				return
			}
			if reply.Term > rf.term {
				rf.becomeFollower(reply.Term)
				rf.persist()
				return
			}
			// Ignore stale replies: another election may have started.
			if rf.role != candidate || rf.term != term || !reply.VoteGranted {
				return
			}
			granted[p] = true
			// Counted against this node's latest configuration. While it
			// stays a candidate in this term its log cannot change (any
			// AppendEntries of this term makes it a follower first), so
			// that is the configuration the election started with.
			if rf.isMajority(granted, rf.config.Voters) {
				rf.becomeLeader()
			}
		}(p)
	}
}

// isMajority reports whether the nodes in set make up a majority of
// voters.
func (rf *Raft) isMajority(set map[int]bool, voters []int) bool {
	count := 0
	for _, v := range voters {
		if set[v] {
			count++
		}
	}
	return count*2 > len(voters)
}

// hasQuorum reports whether a majority of voters (counting this leader if
// it is one) answered within the longest election timeout. Caller holds mu.
func (rf *Raft) hasQuorum() bool {
	heard := map[int]bool{}
	if rf.config.IsVoter(rf.me) {
		heard[rf.me] = true // a leader removing itself counts only the others
	}
	for _, p := range rf.config.Voters {
		if t, ok := rf.lastAck[p]; ok && p != rf.me && time.Since(t) < electionTimeoutMax {
			heard[p] = true
		}
	}
	return rf.isMajority(heard, rf.config.Voters)
}

func (rf *Raft) becomeLeader() {
	rf.role = leader
	rf.leaderID = rf.me
	rf.nextIndex = map[int]int{}
	rf.matchIndex = map[int]int{}
	rf.lastAck = map[int]time.Time{}
	// Count every peer as just heard from, so a new leader gets one full
	// timeout to establish itself before CheckQuorum applies.
	for _, p := range rf.config.Members() {
		rf.nextIndex[p] = rf.lastIndex() + 1
		rf.matchIndex[p] = 0
		rf.lastAck[p] = time.Now()
	}
	rf.matchIndex[rf.me] = rf.lastIndex()
	rf.broadcastAppend() // assert leadership at once
}

// HandleRequestVote is the RequestVote RPC receiver.
func (rf *Raft) HandleRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead.Load() {
		return
	}
	upToDate := args.LastLogTerm > rf.lastTerm() ||
		(args.LastLogTerm == rf.lastTerm() && args.LastLogIndex >= rf.lastIndex())
	leaderAlive := rf.role == leader || (rf.leaderID != -1 && time.Since(rf.leaderContact) < electionTimeoutMin)
	if args.PreVote {
		// Answer as a real vote would be answered, but change nothing.
		reply.Term = rf.term
		reply.VoteGranted = args.Term >= rf.term && !leaderAlive && upToDate
		return
	}
	// Disruptive servers (dissertation 4.2.3): a server removed from the
	// cluster no longer hears heartbeats and times out. Pre-vote keeps it
	// from raising its term in most cases; as a second line, while a
	// current leader is known to be alive, a vote request is ignored
	// without adopting its term. A leader knows it
	// is alive; a follower knows it if it heard from the leader within the
	// minimum election timeout, which no correct voter can undercut (it
	// only campaigns after at least that long without a leader).
	if args.Term > rf.term && leaderAlive {
		reply.Term = rf.term
		return
	}
	oldTerm, oldVote := rf.term, rf.votedFor
	defer func() {
		if rf.term != oldTerm || rf.votedFor != oldVote {
			rf.persist() // before the reply leaves (we still hold mu)
		}
	}()
	if args.Term > rf.term {
		rf.becomeFollower(args.Term)
	}
	reply.Term = rf.term
	if args.Term < rf.term {
		return
	}
	// Election restriction (5.4.1): only vote for a candidate whose log is
	// at least as up to date as ours (upToDate), so a leader always holds
	// every committed entry.
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateID) && upToDate {
		rf.votedFor = args.CandidateID
		reply.VoteGranted = true
		rf.resetElectionTimer() // granting a vote counts as contact
	}
}

// ---- replication ----

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []Entry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
	// On failure: where the leader should retry from (fast log backup,
	// section 5.3's optimization). ConflictTerm is -1 if the follower's log
	// is too short.
	ConflictIndex int
	ConflictTerm  int
}

// InstallSnapshotArgs carries a whole snapshot in one message (the paper
// splits it into chunks; a toy database fits in one RPC).
type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Config            Config // configuration in force at LastIncludedIndex
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

// broadcastAppend sends AppendEntries (with whatever each member is
// missing, possibly nothing: a heartbeat) or a snapshot to every peer.
// Caller holds mu.
func (rf *Raft) broadcastAppend() {
	rf.lastBeat = time.Now()
	for _, p := range rf.config.Members() {
		if p != rf.me {
			go rf.replicateTo(p, rf.term)
		}
	}
}

func (rf *Raft) replicateTo(p, term int) {
	rf.mu.Lock()
	if rf.role != leader || rf.term != term {
		rf.mu.Unlock()
		return
	}
	next, ok := rf.nextIndex[p]
	if !ok {
		rf.mu.Unlock()
		return
	}
	if next <= rf.snapIndex {
		// The entries p needs were compacted away: send the snapshot.
		args := InstallSnapshotArgs{
			Term: term, LeaderID: rf.me,
			LastIncludedIndex: rf.snapIndex, LastIncludedTerm: rf.snapTerm,
			Config: rf.snapConfig.clone(), Data: rf.snapshot,
		}
		rf.mu.Unlock()
		rf.sendSnapshot(p, term, &args)
		return
	}
	args := AppendEntriesArgs{
		Term:         term,
		LeaderID:     rf.me,
		PrevLogIndex: next - 1,
		PrevLogTerm:  rf.termAt(next - 1),
		Entries:      append([]Entry(nil), rf.from(next)...),
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	var reply AppendEntriesReply
	if !rf.tr.Call(p, "AppendEntries", &args, &reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead.Load() {
		return
	}
	if reply.Term > rf.term {
		rf.becomeFollower(reply.Term)
		rf.persist()
		return
	}
	if rf.role != leader || rf.term != term {
		return // stale reply from an earlier term
	}
	if _, ok := rf.nextIndex[p]; !ok {
		return
	}
	rf.lastAck[p] = time.Now() // any same-term reply proves contact
	if reply.Success {
		match := args.PrevLogIndex + len(args.Entries)
		if match > rf.matchIndex[p] { // replies can arrive out of order
			rf.matchIndex[p] = match
			rf.nextIndex[p] = match + 1
			rf.advanceCommit()
		}
		return
	}
	// Back up nextIndex past the conflict in one step.
	next = reply.ConflictIndex
	if reply.ConflictTerm >= 0 {
		for i := rf.lastIndex(); i > rf.snapIndex; i-- {
			if rf.termAt(i) == reply.ConflictTerm {
				next = i + 1
				break
			}
		}
	}
	rf.nextIndex[p] = max(next, 1) // at or below snapIndex: a snapshot goes next
	go rf.replicateTo(p, term)     // retry now rather than at the next heartbeat
}

func (rf *Raft) sendSnapshot(p, term int, args *InstallSnapshotArgs) {
	var reply InstallSnapshotReply
	if !rf.tr.Call(p, "InstallSnapshot", args, &reply) {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead.Load() {
		return
	}
	if reply.Term > rf.term {
		rf.becomeFollower(reply.Term)
		rf.persist()
		return
	}
	if rf.role != leader || rf.term != term {
		return
	}
	if _, ok := rf.nextIndex[p]; !ok {
		return
	}
	rf.lastAck[p] = time.Now()
	// The follower now holds everything up to LastIncludedIndex (from this
	// snapshot, or because it had already committed that far).
	if args.LastIncludedIndex > rf.matchIndex[p] {
		rf.matchIndex[p] = args.LastIncludedIndex
		rf.nextIndex[p] = args.LastIncludedIndex + 1
		rf.advanceCommit()
	}
}

// advanceCommit: if a majority of voters stores index N and log[N] is from
// the current term, N is committed (5.3, 5.4.2). Entries from earlier terms
// are committed only indirectly, through a current-term entry after them;
// counting replicas of an old-term entry is unsafe (Figure 8). Majorities
// are taken in the latest configuration in the log, committed or not
// (dissertation 4.1). Caller holds mu.
func (rf *Raft) advanceCommit() {
	if rf.role != leader {
		return
	}
	rf.matchIndex[rf.me] = rf.lastIndex()
	for n := rf.lastIndex(); n > rf.commitIndex && n > rf.snapIndex; n-- {
		if rf.termAt(n) != rf.term {
			break // older entries can't be counted; neither can these below
		}
		stored := map[int]bool{}
		for _, p := range rf.config.Voters {
			if rf.matchIndex[p] >= n {
				stored[p] = true
			}
		}
		if rf.isMajority(stored, rf.config.Voters) {
			rf.commitIndex = n
			rf.applyCond.Broadcast()
			break
		}
	}
	// A leader that removed itself keeps leading until the configuration
	// without it commits, then steps down (dissertation 4.2.2). It is no
	// longer a voter, so it will not campaign again.
	if !rf.config.IsVoter(rf.me) && rf.commitIndex >= rf.configIndex {
		rf.role = follower
		rf.leaderID = -1
		rf.resetElectionTimer()
	}
}

// HandleAppendEntries is the AppendEntries RPC receiver.
func (rf *Raft) HandleAppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead.Load() {
		return
	}
	reply.Term = rf.term
	if args.Term < rf.term {
		return // 1. reply false if term < currentTerm
	}
	oldTerm, oldVote := rf.term, rf.votedFor
	logChanged := false
	defer func() {
		if logChanged {
			rf.recomputeConfig()
		}
		// Persist before replying (we still hold mu), but only when
		// something durable changed: a plain heartbeat writes nothing.
		if logChanged || rf.term != oldTerm || rf.votedFor != oldVote {
			rf.persist()
		}
	}()
	rf.becomeFollower(args.Term) // a valid leader for this term exists
	rf.leaderID = args.LeaderID
	reply.Term = rf.term
	rf.resetElectionTimer()
	rf.leaderContact = time.Now()

	prev, entries := args.PrevLogIndex, args.Entries
	if prev < rf.snapIndex {
		// Everything up to snapIndex is committed and in the snapshot, so
		// it matches the leader's log; skip the part of the RPC that
		// overlaps it.
		skip := rf.snapIndex - prev
		if skip >= len(entries) {
			entries = nil
		} else {
			entries = entries[skip:]
		}
		prev = rf.snapIndex
	} else {
		// 2. reply false if the log has no entry at PrevLogIndex matching
		// PrevLogTerm, telling the leader where to back up to.
		if prev > rf.lastIndex() {
			reply.ConflictIndex, reply.ConflictTerm = rf.lastIndex()+1, -1
			return
		}
		if t := rf.termAt(prev); t != args.PrevLogTerm {
			reply.ConflictTerm = t
			i := prev
			for i > rf.snapIndex+1 && rf.termAt(i-1) == t {
				i--
			}
			reply.ConflictIndex = i
			return
		}
	}
	// 3./4. Delete a conflicting suffix and append new entries. An entry
	// that already matches is kept: truncating on a stale, reordered RPC
	// could drop entries a newer RPC already appended and the leader
	// already counted as replicated.
	for i, e := range entries {
		idx := prev + 1 + i
		if idx <= rf.lastIndex() {
			if rf.termAt(idx) == e.Term {
				continue
			}
			rf.log = rf.log[:idx-rf.snapIndex]
		}
		rf.log = append(rf.log, entries[i:]...)
		logChanged = true
		break
	}
	reply.Success = true
	// 5. advance commitIndex, but only as far as this RPC proved the log
	// matches the leader's.
	if args.LeaderCommit > rf.commitIndex {
		last := args.PrevLogIndex + len(args.Entries)
		if c := min(args.LeaderCommit, last); c > rf.commitIndex {
			rf.commitIndex = c
			rf.applyCond.Broadcast()
		}
	}
}

// HandleInstallSnapshot is the InstallSnapshot RPC receiver (Figure 13).
func (rf *Raft) HandleInstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead.Load() {
		return
	}
	reply.Term = rf.term
	if args.Term < rf.term {
		return
	}
	oldTerm, oldVote := rf.term, rf.votedFor
	rf.becomeFollower(args.Term)
	rf.leaderID = args.LeaderID
	reply.Term = rf.term
	rf.resetElectionTimer()
	rf.leaderContact = time.Now()

	// Nothing to do if this node already committed that far: its log holds
	// the same entries, and replacing the state machine would move it
	// backwards.
	if args.LastIncludedIndex <= rf.commitIndex {
		if rf.term != oldTerm || rf.votedFor != oldVote {
			rf.persist()
		}
		return
	}
	// Keep the log after the snapshot if it holds the snapshot's last entry
	// (same index and term, so the same prefix); otherwise discard it all.
	var rest []Entry
	if args.LastIncludedIndex <= rf.lastIndex() && args.LastIncludedIndex > rf.snapIndex &&
		rf.termAt(args.LastIncludedIndex) == args.LastIncludedTerm {
		rest = rf.from(args.LastIncludedIndex + 1)
	}
	rf.log = append([]Entry{{Term: args.LastIncludedTerm}}, rest...)
	rf.snapIndex, rf.snapTerm = args.LastIncludedIndex, args.LastIncludedTerm
	rf.snapConfig = args.Config.clone()
	rf.snapshot = args.Data
	rf.commitIndex = args.LastIncludedIndex
	rf.recomputeConfig()
	// Saved before the reply and before the state machine sees it: after a
	// crash the snapshot is delivered again from storage.
	rf.persistWithSnapshot()
	rf.applyCond.Broadcast() // the applier delivers it (lastApplied < snapIndex)
}

// applier delivers committed entries and installed snapshots in order,
// outside the lock.
func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for !rf.dead.Load() {
		var msg ApplyMsg
		switch {
		case rf.lastApplied < rf.snapIndex:
			// The entries after lastApplied are gone from the log: the
			// state machine must install the snapshot first (after an
			// InstallSnapshot, or at startup).
			msg = ApplyMsg{SnapshotValid: true, Snapshot: rf.snapshot, SnapshotIndex: rf.snapIndex, SnapshotTerm: rf.snapTerm}
		case rf.lastApplied < rf.commitIndex:
			i := rf.lastApplied + 1
			e := rf.entry(i)
			msg = ApplyMsg{Index: i, Term: e.Term, Kind: e.Kind, Command: e.Command, Config: e.Config}
		default:
			rf.applyCond.Wait()
			continue
		}
		rf.mu.Unlock()
		select {
		case rf.applyCh <- msg:
		case <-rf.killed: // nobody may be reading any more
			rf.mu.Lock()
			return
		}
		rf.mu.Lock()
		// A snapshot may have been installed while the lock was free; if
		// it covers what was just sent, the next iteration delivers it.
		if msg.SnapshotValid {
			rf.lastApplied = max(rf.lastApplied, msg.SnapshotIndex)
		} else if msg.Index == rf.lastApplied+1 {
			rf.lastApplied = msg.Index
		}
	}
}

// ---- membership changes ----

// ChangeOp is a single-server membership change.
type ChangeOp int

const (
	// AddLearner adds a server that receives the log but does not vote.
	AddLearner ChangeOp = iota
	// Promote turns a caught-up learner into a voter.
	Promote
	// Remove takes a voter or learner out of the cluster.
	Remove
)

// ConfigChange is one membership change. Addr is optional (AddLearner).
type ConfigChange struct {
	Op   ChangeOp
	ID   int
	Addr string
}

// ChangeConfig proposes one single-server membership change and returns
// the index of its configuration entry. The new configuration takes effect
// on each server as soon as the entry is in its log; the change is done
// once that index commits.
//
// Single-server changes (dissertation 4.1) instead of joint consensus:
// adding or removing one voter at a time means any majority of the old
// voters and any majority of the new ones share a server, so two leaders
// can never be elected in one term across the switch, with no intermediate
// joint configuration. Two rules keep that true:
//   - at most one change is in flight: the previous configuration entry
//     must be committed before the next is proposed;
//   - a new leader must commit an entry of its own term before its first
//     change (the fix Ongaro posted to raft-dev in 2015: otherwise a change
//     from a deposed leader that never committed and a change from the new
//     leader can each reach an overlapping majority of different
//     configurations). If it has none yet, a no-op is appended and
//     ErrConfigPending returned.
func (rf *Raft) ChangeConfig(ch ConfigChange) (index, term int, err error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != leader || rf.dead.Load() {
		return -1, rf.term, ErrRaftNotLeader
	}
	if rf.configIndex > rf.commitIndex {
		return -1, rf.term, ErrConfigPending
	}
	// termAt(snapIndex) is the sentinel's snapTerm, so this also works when
	// the last committed entry was just compacted into a snapshot.
	if rf.termAt(rf.commitIndex) != rf.term {
		if rf.lastTerm() != rf.term {
			rf.appendOwn(Entry{Term: rf.term, Kind: KindNoop})
		}
		return -1, rf.term, ErrConfigPending
	}
	cfg := rf.config.clone()
	switch ch.Op {
	case AddLearner:
		if cfg.IsVoter(ch.ID) || cfg.IsLearner(ch.ID) {
			return -1, rf.term, fmt.Errorf("%w: node %d is already a member", ErrBadChange, ch.ID)
		}
		cfg.Learners = append(cfg.Learners, ch.ID)
		if ch.Addr != "" {
			if cfg.Addrs == nil {
				cfg.Addrs = map[int]string{}
			}
			cfg.Addrs[ch.ID] = ch.Addr
		}
	case Promote:
		if !cfg.IsLearner(ch.ID) {
			return -1, rf.term, fmt.Errorf("%w: node %d is not a learner", ErrBadChange, ch.ID)
		}
		if rf.matchIndex[ch.ID] < rf.commitIndex {
			return -1, rf.term, ErrNotCaughtUp
		}
		cfg.Learners = slices.DeleteFunc(cfg.Learners, func(v int) bool { return v == ch.ID })
		cfg.Voters = append(cfg.Voters, ch.ID)
	case Remove:
		switch {
		case cfg.IsLearner(ch.ID):
			cfg.Learners = slices.DeleteFunc(cfg.Learners, func(v int) bool { return v == ch.ID })
		case cfg.IsVoter(ch.ID):
			if len(cfg.Voters) == 1 {
				return -1, rf.term, fmt.Errorf("%w: cannot remove the last voter", ErrBadChange)
			}
			cfg.Voters = slices.DeleteFunc(cfg.Voters, func(v int) bool { return v == ch.ID })
		default:
			return -1, rf.term, fmt.Errorf("%w: node %d is not a member", ErrBadChange, ch.ID)
		}
		delete(cfg.Addrs, ch.ID)
	default:
		return -1, rf.term, fmt.Errorf("%w: unknown operation %d", ErrBadChange, ch.Op)
	}
	slices.Sort(cfg.Voters)
	slices.Sort(cfg.Learners)
	idx := rf.appendOwn(Entry{Term: rf.term, Kind: KindConfig, Config: &cfg})
	return idx, rf.term, nil
}

// Committed reports whether index is committed on this node (for callers
// waiting on a ChangeConfig).
func (rf *Raft) Committed(index int) bool {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return index <= rf.commitIndex
}
