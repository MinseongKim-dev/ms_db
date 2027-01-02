# consensus

**Phase 5: Raft** (Ongaro & Ousterhout, 2014), plus SQL replicated through it.

- **Elections:** randomized timeouts of 250–500ms and heartbeats every 50ms. A node only votes for a candidate whose log is at least as up to date as its own (election restriction, §5.4.1). A leader that cannot reach a majority within an election timeout steps down (CheckQuorum).
- **Replication:** AppendEntries uses fast log backup (conflict term and index). The follower deletes a conflicting suffix and keeps entries that already match, so a reordered RPC can't truncate entries that a newer RPC appended.
- **Commit:** a leader counts replicas only for entries from its own term (the Figure 8 rule, §5.4.2). Earlier entries commit indirectly once a later own-term entry commits.
- **Persistence:** term, vote and log are saved before the RPC reply is sent, and only when one of them changed. `FilePersister` writes a temp file, fsyncs it, renames it into place and fsyncs the directory. A snapshot goes to its own numbered file, written first; the state file names it, so replacing the state file switches state and snapshot together.
- **Log compaction (section 7):** the state machine calls `Snapshot(index, data)`; Raft drops the log up to `index` and saves the trimmed log and the snapshot atomically. Indexes stay absolute (`log[0]` is a sentinel at the snapshot's index). A follower whose next entry was compacted away gets `InstallSnapshot` (one message, no chunks); Raft saves it before replying and hands it to the state machine on the apply channel, also again at every restart.
- **Membership changes (dissertation chapter 4):** one server at a time (`ChangeConfig`: add learner, promote, remove), not joint consensus. With one voter changing at a time, every old majority and every new majority overlap. A configuration takes effect when its entry is appended, and is recomputed from the log if the entry is overwritten. Only one change may be uncommitted, and a new leader commits an entry of its own term first (a no-op if needed) before its first change. A new server catches up as a learner and is promoted only once it has the commit index. A leader that removes itself steps down once the change commits.
- **Pre-vote (dissertation 9.6):** a server asks whether it could win before raising its term, and followers that heard from a leader within the minimum election timeout refuse. A partitioned or removed server therefore cannot force the leader to step down when it comes back.
- **Transports:**
  - `Network` simulates an in-process network for tests: it disconnects nodes, partitions them, and drops, delays and reorders messages. Messages are copied with gob, so nodes never share memory.
  - `RPCTransport`/`Serve` run Raft over net/rpc between processes.
- **`Replicated` snapshots:** a snapshot is a physical copy of the node's database directory taken right after a checkpoint, between two applied entries (`dbsnapshot.go`). A logical dump would lose the old row versions and the CSN numbering that `AS OF` reads through the log depend on. An installed copy replaces the directory by rename (`db.install` → `db`, old copy to `db.old`); a crash in between is repaired at startup and the snapshot is installed again. `RAFTINDEX` in the directory records the Raft index it is known to cover, so a node never installs a snapshot it is already past.
- **`Replicated` membership:** `NewReplicatedNode` with an empty `Config` starts a server outside the cluster; `AddNode` (learner, then voter) and `RemoveNode` run on the leader. `msdb --join` and `POST /membership` expose them.
- **`Replicated`:** every statement, reads included, goes through the log, so reads are linearizable. Every node executes statements in log order, which keeps all copies identical. `Local().Query` is a stale read of a node's own copy that leaves no trace. Each node's copy is an `engine.Open` database (WAL + ARIES), and each applied write commits with its Raft index in the TXNLOG commit record, in the same fsync as the commit itself. After a restart the node skips entries up to that index instead of replaying from the start, so no entry is applied twice. A storage or durability error while applying stops the node (fail-stop) rather than letting its copy diverge.

**Tests:** the harness, written in the style of MIT 6.824, checks state machine safety on every applied entry. The tests cover:
- elections, including re-election after a leader is lost and many elections under random disconnects
- agreement with failures and without a majority
- partitions where the majority makes progress and the minority cannot commit
- rejoin and fast backup of long divergent logs
- crash and restart with persistence
- Figure 8 on an unreliable network
- concurrent clients over an unreliable network
- the TCP transport
- replicated SQL
- a cluster of 3 real processes in which the leader process is killed and restarted, and one grown to 4 with `--join` and shrunk again
- snapshots: compaction, a lagging follower that needs `InstallSnapshot`, a divergent log replaced by a snapshot, crashes and restarts, all nodes crashing at once, an unreliable network
- membership: learner then voter, a new server that catches up from a snapshot, learners not counting toward majorities, removing a follower (which must not disrupt), removing the leader, one change at a time, the new-leader rule, rolling back an overwritten configuration, and churn on an unreliable network with crashes and snapshots; a monitor fails any test in which a term has two leaders
- replicated SQL with snapshots: a node that caught up from a snapshot has the same `AS OF` history, CSNs and `_clients` table as the others; restarts; a crash in the middle of swapping in a snapshot; adding a node and removing the leader

Mutation checks show that removing the election restriction, the conflicting-suffix deletion, or the Figure 8 commit rule makes the tests fail. The same holds for removing pre-vote (the churn test stops making progress), counting learners toward majorities, and installing a snapshot the database is already past.
