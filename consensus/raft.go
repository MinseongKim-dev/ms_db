// Package consensus implements Raft (Ongaro & Ousterhout, 2014): leader
// election and log replication, with persistence of term, vote and log so a
// node survives crashes. Log compaction (snapshots) and membership changes
// are deferred.
//
// The implementation follows Figure 2 of the paper closely; comments point
// at the rule each step implements. Everything a node does happens under
// one mutex, and no RPC or channel send is ever made while holding it.
package consensus

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// Entry is one log entry. Index 0 of every log is a sentinel (term 0).
type Entry struct {
	Term    int
	Command []byte
}

// ApplyMsg delivers a committed command to the state machine, in log order.
type ApplyMsg struct {
	Index   int
	Term    int
	Command []byte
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

// Raft is one node.
type Raft struct {
	mu        sync.Mutex
	me        int
	n         int // cluster size
	tr        Transport
	persister Persister
	applyCh   chan<- ApplyMsg
	applyCond *sync.Cond
	dead      atomic.Bool
	killed    chan struct{} // closed by Kill
	killOnce  sync.Once

	// Persistent state (Figure 2), saved before answering any RPC.
	term     int
	votedFor int // -1: none
	log      []Entry

	// Volatile state.
	role        role
	leaderID    int // last known leader of the current term, -1 unknown
	commitIndex int
	lastApplied int
	lastHeard   time.Time     // last valid leader contact or granted vote
	timeout     time.Duration // current randomized election timeout
	lastBeat    time.Time     // leader: last heartbeat round

	// Leader state, reinitialized after each election.
	nextIndex  []int
	matchIndex []int
	lastAck    []time.Time // last successful reply from each peer
}

// Make creates node me of a cluster of n, restoring persisted state, and
// starts its background goroutines. Committed commands are sent on applyCh.
func Make(me, n int, tr Transport, p Persister, applyCh chan<- ApplyMsg) *Raft {
	rf := &Raft{
		me: me, n: n, tr: tr, persister: p, applyCh: applyCh,
		votedFor: -1,
		leaderID: -1,
		log:      []Entry{{Term: 0}},
		killed:   make(chan struct{}),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.restore(p.Load())
	rf.resetElectionTimer()
	go rf.ticker()
	go rf.applier()
	return rf
}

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
	LogLen      int    `json:"logLen"` // entries, excluding the sentinel
}

// Stats reports the node's state.
func (rf *Raft) Stats() Stats {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return Stats{
		ID: rf.me, Term: rf.term, Role: [...]string{"follower", "candidate", "leader"}[rf.role],
		Leader: rf.leaderID, CommitIndex: rf.commitIndex, LastApplied: rf.lastApplied, LogLen: len(rf.log) - 1,
	}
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
	rf.log = append(rf.log, Entry{Term: rf.term, Command: append([]byte(nil), command...)})
	rf.persist()
	rf.matchIndex[rf.me] = len(rf.log) - 1
	rf.advanceCommit() // commits at once in a cluster of one
	rf.broadcastAppend()
	return len(rf.log) - 1, rf.term, true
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
	Term     int
	VotedFor int
	Log      []Entry
}

// persist saves term, vote and log. Caller holds mu. A killed node saves
// nothing: its successor may already be using the same storage.
func (rf *Raft) persist() {
	if rf.dead.Load() {
		return
	}
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(persistent{rf.term, rf.votedFor, rf.log}); err != nil {
		panic(err) // encoding plain structs cannot fail
	}
	rf.persister.Save(b.Bytes())
}

func (rf *Raft) restore(data []byte) {
	if len(data) == 0 {
		return
	}
	var ps persistent
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&ps); err != nil {
		panic("consensus: corrupt persisted state: " + err.Error())
	}
	rf.term, rf.votedFor, rf.log = ps.Term, ps.VotedFor, ps.Log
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
			rf.startElection()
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
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// startElection: increment term, vote for self, reset the timer, ask
// everyone. Caller holds mu.
func (rf *Raft) startElection() {
	rf.role = candidate
	rf.leaderID = -1
	rf.term++
	rf.votedFor = rf.me
	rf.persist()
	rf.resetElectionTimer()
	term := rf.term
	args := RequestVoteArgs{Term: term, CandidateID: rf.me, LastLogIndex: len(rf.log) - 1, LastLogTerm: rf.log[len(rf.log)-1].Term}
	votes := 1
	if votes*2 > rf.n { // a cluster of one
		rf.becomeLeader()
		return
	}
	for p := 0; p < rf.n; p++ {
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
			votes++
			if votes*2 > rf.n {
				rf.becomeLeader()
			}
		}(p)
	}
}

// hasQuorum reports whether a majority (counting this leader) answered
// within the longest election timeout. Caller holds mu.
func (rf *Raft) hasQuorum() bool {
	count := 1
	for p, t := range rf.lastAck {
		if p != rf.me && time.Since(t) < electionTimeoutMax {
			count++
		}
	}
	return count*2 > rf.n
}

func (rf *Raft) becomeLeader() {
	rf.role = leader
	rf.leaderID = rf.me
	rf.nextIndex = make([]int, rf.n)
	rf.matchIndex = make([]int, rf.n)
	// Count every peer as just heard from, so a new leader gets one full
	// timeout to establish itself before CheckQuorum applies.
	rf.lastAck = make([]time.Time, rf.n)
	for i := range rf.lastAck {
		rf.lastAck[i] = time.Now()
	}
	for i := range rf.nextIndex {
		rf.nextIndex[i] = len(rf.log)
	}
	rf.matchIndex[rf.me] = len(rf.log) - 1
	rf.broadcastAppend() // assert leadership at once
}

// HandleRequestVote is the RequestVote RPC receiver.
func (rf *Raft) HandleRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead.Load() {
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
	// at least as up to date as ours, so a leader always holds every
	// committed entry.
	lastTerm := rf.log[len(rf.log)-1].Term
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= len(rf.log)-1)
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

// broadcastAppend sends AppendEntries (with whatever each follower is
// missing, possibly nothing: a heartbeat) to every peer. Caller holds mu.
func (rf *Raft) broadcastAppend() {
	rf.lastBeat = time.Now()
	for p := 0; p < rf.n; p++ {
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
	next := rf.nextIndex[p]
	args := AppendEntriesArgs{
		Term:         term,
		LeaderID:     rf.me,
		PrevLogIndex: next - 1,
		PrevLogTerm:  rf.log[next-1].Term,
		Entries:      append([]Entry(nil), rf.log[next:]...),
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
	if reply.ConflictTerm >= 0 {
		last := -1
		for i := len(rf.log) - 1; i > 0; i-- {
			if rf.log[i].Term == reply.ConflictTerm {
				last = i
				break
			}
		}
		if last >= 0 {
			rf.nextIndex[p] = last + 1
		} else {
			rf.nextIndex[p] = reply.ConflictIndex
		}
	} else {
		rf.nextIndex[p] = reply.ConflictIndex
	}
	if rf.nextIndex[p] < 1 {
		rf.nextIndex[p] = 1
	}
	go rf.replicateTo(p, term) // retry now rather than at the next heartbeat
}

// advanceCommit: if a majority stores index N and log[N] is from the
// current term, N is committed (5.3, 5.4.2). Entries from earlier terms
// are committed only indirectly, through a current-term entry after them;
// counting replicas of an old-term entry is unsafe (Figure 8). Caller
// holds mu.
func (rf *Raft) advanceCommit() {
	for n := len(rf.log) - 1; n > rf.commitIndex; n-- {
		if rf.log[n].Term != rf.term {
			break // older entries can't be counted; neither can these below
		}
		count := 0
		for p := 0; p < rf.n; p++ {
			if rf.matchIndex[p] >= n {
				count++
			}
		}
		if count*2 > rf.n {
			rf.commitIndex = n
			rf.applyCond.Broadcast()
			return
		}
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

	// 2. reply false if the log has no entry at PrevLogIndex matching
	// PrevLogTerm, telling the leader where to back up to.
	if args.PrevLogIndex >= len(rf.log) {
		reply.ConflictIndex, reply.ConflictTerm = len(rf.log), -1
		return
	}
	if t := rf.log[args.PrevLogIndex].Term; t != args.PrevLogTerm {
		reply.ConflictTerm = t
		i := args.PrevLogIndex
		for i > 1 && rf.log[i-1].Term == t {
			i--
		}
		reply.ConflictIndex = i
		return
	}
	// 3./4. Delete a conflicting suffix and append new entries. An entry
	// that already matches is kept: truncating on a stale, reordered RPC
	// could drop entries a newer RPC already appended and the leader
	// already counted as replicated.
	for i, e := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx < len(rf.log) {
			if rf.log[idx].Term == e.Term {
				continue
			}
			rf.log = rf.log[:idx]
		}
		rf.log = append(rf.log, args.Entries[i:]...)
		logChanged = true
		break
	}
	reply.Success = true
	// 5. advance commitIndex, but only as far as this RPC proved the log
	// matches the leader's.
	if args.LeaderCommit > rf.commitIndex {
		last := args.PrevLogIndex + len(args.Entries)
		rf.commitIndex = min(args.LeaderCommit, last)
		rf.applyCond.Broadcast()
	}
}

// applier delivers committed entries in order, outside the lock.
func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for !rf.dead.Load() {
		if rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
			continue
		}
		rf.lastApplied++
		e := rf.log[rf.lastApplied]
		msg := ApplyMsg{Index: rf.lastApplied, Term: e.Term, Command: e.Command}
		rf.mu.Unlock()
		select {
		case rf.applyCh <- msg:
		case <-rf.killed: // nobody may be reading any more
			rf.mu.Lock()
			return
		}
		rf.mu.Lock()
	}
}
