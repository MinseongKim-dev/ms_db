# transaction

**Phase 3b: MVCC with serializable snapshot isolation (SSI).** It fully replaced the Phase 3a strict-2PL lock manager, which can still be found in git history (PR #9).

- **Versions:** every row version has `xmin` (the transaction that created it) and `xmax` (the one that deleted or superseded it). An UPDATE stamps `xmax` on the old version and appends a new one.
- **Snapshots:** a transaction sees everything committed at or before its start CSN, plus its own writes. Readers never block and are never blocked.
- **Abort:** nothing has to be undone. Versions written by an aborted transaction are invisible, and its `xmax` stamps are ignored, because visibility is decided from the status table.
- **Write-write conflicts:** first-updater-wins. Stamping a version that a concurrent, non-aborted transaction already stamped fails at once with `ErrSerialization`.
- **SSI:**
  - Tracks rw-antidependencies at table granularity, which also catches phantoms.
  - Aborts the transaction that would complete a dangerous structure T0 →rw T1 →rw T2 (Cahill et al., 2008). A transaction that has both a live incoming and a live outgoing edge is also refused at commit.
- **AS OF:** `SnapshotAt(csn)` reads a past commit. No versions are ever garbage-collected yet.
- **Status log:** `TXNLOG` stores commit records and reserved transaction IDs. Anything not logged as committed counts as aborted after a restart, and IDs are never reused.

Known limits:
- Table-level read tracking causes false-positive aborts between transactions that touch different rows of the same table.
- There is no vacuum, so old and aborted versions pile up.
- The log is not fsynced; durability comes with the Phase 4 WAL.
- A retried transaction may hit the same conflict again; callers retry on `ErrSerialization`.
