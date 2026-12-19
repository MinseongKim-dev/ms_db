# transaction

**Phase 3a: strict two-phase locking.** This package is fully replaced by MVCC/SSI in Phase 3b, and the two are never kept side by side.

- **Locks:** multi-granularity locks (IS, IX, S, SIX, X) on tables and rows, held until commit or abort.
- **Grant rule:** a request is granted when it is compatible with every holder and every pending upgrade. Pending upgrades take priority, so a stream of new readers cannot starve an S→SIX upgrade. There is no FIFO queue.
- **Deadlocks:** a detector rebuilds the wait-for graph every 50ms from the same `blockers()` function the grant decision uses. It aborts the largest txn_id on each cycle and never a transaction that only waits into a cycle.
- **Commit and abort hooks:** undo actions run newest first on abort. Commit actions are post-commit cleanup; if one fails, the error wraps `ErrPostCommit`.

Known limits:
- A plain (non-upgrade) X request can starve.
- A retried transaction gets a new, larger ID, so under heavy contention it can be chosen as the victim again and again.
- There is no WAL (Phase 4).
