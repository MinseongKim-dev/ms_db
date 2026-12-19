# consensus

**Phase 5: Raft** (Ongaro & Ousterhout, 2014), plus SQL replicated through it.

- **Elections:** randomized timeouts of 250–500ms and heartbeats every 50ms. A node only votes for a candidate whose log is at least as up to date as its own (election restriction, §5.4.1). A leader that cannot reach a majority within an election timeout steps down (CheckQuorum).
- **Replication:** AppendEntries uses fast log backup (conflict term and index). The follower deletes a conflicting suffix and keeps entries that already match, so a reordered RPC can't truncate entries that a newer RPC appended.
- **Commit:** a leader counts replicas only for entries from its own term (the Figure 8 rule, §5.4.2). Earlier entries commit indirectly once a later own-term entry commits.
- **Persistence:** term, vote and log are saved before the RPC reply is sent, and only when one of them changed. `FilePersister` writes a temp file, fsyncs it, renames it into place and fsyncs the directory.
- **Transports:**
  - `Network` simulates an in-process network for tests: it disconnects nodes, partitions them, and drops, delays and reorders messages. Messages are copied with gob, so nodes never share memory.
  - `RPCTransport`/`Serve` run Raft over net/rpc between processes.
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
- a cluster of 3 real processes in which the leader process is killed and restarted

Mutation checks show that removing the election restriction, the conflicting-suffix deletion, or the Figure 8 commit rule makes the tests fail.
