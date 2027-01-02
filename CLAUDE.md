# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

MS_DB is a personal toy database engine written from scratch in Go (module `github.com/MinseongKim-dev/ms_db`, Go 1.22), following a 5-phase roadmap equivalent to CMU 15-445 BusTub. Implemented so far (Phase 1): `storage.DiskManager`, `storage.SlottedPage`, `storage.BufferPool` (LRU, pin/unpin), `storage.BTree` (B+Tree over int64 keys → RID, with delete rebalancing, on the buffer pool), and `storage.TableHeap` (linked chain of slotted pages with a pin-free scan iterator). Phase 2: `execution` has a catalog (one heap file per table), tuple encoding (INT/VARCHAR/NULL), Volcano executors (SeqScan, Filter, Projection, block NLJ, hash join, hash aggregation, sort) and `execution.DB.Exec`, which runs a SQL subset parsed by `execution/sql` (CREATE TABLE, INSERT, SELECT with WHERE, one JOIN, COUNT/SUM/MIN/MAX, GROUP BY, ORDER BY). Phase 3b: `transaction` is MVCC with serializable snapshot isolation (xmin/xmax row versions, snapshot reads, first-updater-wins write conflicts, table-level SSI rw-dependency tracking, persistent TXNLOG status log); it replaced the Phase 3a strict-2PL lock manager (see git history). `execution` has UPDATE/DELETE, `DB.Begin`/`Tx`, `Session` (BEGIN/COMMIT/ROLLBACK), `SELECT ... AS OF <csn>`, and a FORMAT version file per database directory. Phase 4: `recovery` has the write-ahead log (CRC'd records, torn-tail cut, monotonic LSNs across atomic checkpoints, full page images on first change after a checkpoint) and ARIES recovery (Analysis → Redo with pageLSN checks → Undo with CLRs and conditional logical undo); heap pages carry a pageLSN, the buffer pool enforces the WAL rule, commits flush the WAL before the TXNLOG commit record; `engine.Open` runs recovery and then opens `execution.DB` with the WAL attached (FORMAT 4). Phase 5: `consensus` is Raft (election restriction, fast backup, Figure-8 commit rule, CheckQuorum, pre-vote, persistence, snapshots with InstallSnapshot, single-server membership changes with learners) with a 6.824-style partition/unreliable-network harness, a net/rpc transport, and `Replicated` (SQL executed in log order on every node); `cmd/msdb --cluster` runs a node as a process with a SQL HTTP API. Integration rounds added:
- SQL secondary indexes: `CREATE INDEX` on INT columns, a B+Tree ordered by (key, RID) so keys may repeat, rebuilt at every open.
- Group commit: WAL and TXNLOG fsync outside their locks; commits become visible only once durable.
- Runtime sharp checkpoints (background, by log size).
- Exactly-once cluster requests: client/seq recorded in `_clients`; `/txn` batches.
- `msdb --data` single-node mode (HTTP + REPL).

Plus `telemetry.Bus`, a non-blocking engine event bus (buffer, B+Tree, transaction, WAL and checkpoint events), and Glass-Box Studio (`studio/` Go server + `web/` React UI). Studio runs on a real `engine.DB` and shows:
- a SQL console;
- the `demo_k` index tree and pools;
- transaction and WAL panels;
- `AS OF` time travel;
- a Raft cluster view (`--watch`). Everything else in the design below comes from the project PRD/TRD and describes the target, not existing code;  The binary entry point is `cmd/msdb`.

## Commands

```bash
go build ./...                          # build everything
go vet ./...                            # lint
go test ./...                           # all tests
go test ./storage -run TestName -v      # single test
go test -race ./...                     # required for txn/recovery/consensus work
make studio                             # build web/ (pnpm) + embed it, run Studio on 127.0.0.1:7461
make studio-dev                         # Vite dev server proxying /api to a running `bin/msdb --studio`
make e2e                                # Playwright smoke tests for Studio (pre-installed chromium)
```

`prototype/` holds Python sketches (e.g. `ra_iterator.py` for the relational-algebra iterator) used to explore ideas before writing Go; they are not part of the build.

## Architecture (target)

Single Go binary with layered modules. Dependency direction is strictly **storage → txn/query → recovery → consensus**; never add a reverse import. `telemetry/` is a leaf package (imports nothing from the engine) that any module may import to emit events; hooks call `bus.Emit(...)` on an optional `*telemetry.Bus` that is nil or disabled by default.

| Module | Current dir | Responsibility |
| --- | --- | --- |
| storage | `storage/` | DiskManager (4KB page I/O, per-page CRC32 checksum to detect torn pages), SlottedPage for variable-length tuples, B-Tree index, buffer pool (LRU, pin/unpin), vector-embedding byte layout (ANN/HNSW deferred to a later phase) |
| query | `execution/` | SQL parser → AST → relational-algebra plan nodes → Volcano-style iterators (Scan/Join/Project); Block Nested Loop Join and Hash Join. Optional Groq "Agentic Optimizer" with per-query-shape caching and a heuristic fallback (join smaller table first) on API failure/timeout |
| txn | `transaction/` | `sync.RWMutex`-based 2PL with wait-for-graph deadlock detection first, then **fully replaced** by MVCC (append-only tuple versions, `AS OF` snapshot queries). Never keep 2PL and MVCC side by side |
| recovery | `recovery/` (+ `engine/` wiring) | WALManager (log written before page modification), ARIES recovery (Analysis → Redo → Undo) |
| consensus | `consensus/` | Raft leader election + log replication across ≥3 processes, snapshots (log compaction) and single-server membership changes with pre-vote; net/rpc |
| dashboard | `studio/` + `web/` | Glass-Box Studio: React UI embedded via `go:embed` (build tag `studioui`; without it a stub page), fed by SSE frames from `studio.Hub`. Reads engine state only through observer-free paths (`BufferPool.PeekPage`/`Snapshot`, `BTree.Snapshot`) |
| wire (stretch) | `server/` | PostgreSQL wire-protocol emulation so a stock pgjdbc client (`jdbc:postgresql://localhost:5432/ms_db`) can talk to MS_DB. Top-most layer; see `server/README.md` for protocol scope and pgjdbc gotchas |

### Roadmap additions (from comparing with SWE3003 Assignment #3)

1. **Buffer pool (Phase 1 addendum, before Phase 2):** LRU page cache over DiskManager with `FetchPage`/`NewPage`/`UnpinPage`. Every fetch must be matched by an unpin; a leaked pin eventually exhausts the pool. The B+Tree moves from direct DiskManager access onto it. Phase 2 executors and Phase 4 ARIES (dirty pages) depend on it.
2. **B+Tree duplicate and VARCHAR keys (around Phase 2, for secondary indexes):** lookups return all RIDs for a key and delete removes an exact `(key, rid)` entry. The current `childIndex` goes right on a key equal to a separator, which is only correct for unique keys: with duplicates spanning leaves, search must go **left** on equality and then scan right along the leaf chain (insert may still go right).
3. **Hash join (Phase 2):** build a hash table from the right child keyed by the join column, then probe with each left tuple; duplicates on either side produce all combinations, and re-`Init` must restart cleanly. Runs alongside Block NLJ for comparison.
4. **Deadlock detection (Phase 3, part of 2PL completion):** periodically build a wait-for graph (A → B if A waits for a lock B holds), find a cycle, abort the transaction with the **largest txn_id on the cycle** (never one that only leads into a cycle), and wake waiters. Abort no one when there is no cycle.

### Wire-protocol track (demo/integration layer)

- Separate from the 5-phase learning core and the **first thing to defer** when the core slips; never let it block a phase.
- Developed in parallel against a stub executor (fixed responses like `SELECT 1`). `server/` defines the executor interface it needs; the stub implements it now, and `execution/` is plugged in once Phase 2 is done. `server/` may import `execution/`, never the reverse.
- Demo target is plain JDBC / JdbcTemplate (e.g. the school board app). JPA/Hibernate is out of scope because it requires emulating `pg_catalog`.

## Design rules

- **AI is observer-only in correctness-critical paths.** ARIES and Raft must be 100% deterministic code. The Ollama agent may only observe the WAL / deadlock queue and report anomalies; rollback decisions and execution belong to the deterministic engine.
- The engine→dashboard event bus uses buffered channels with **non-blocking send**, so a slow or broken dashboard can never back-pressure the engine.
- Complete each phase's required implementation (tests passing) before starting its "Advanced" stretch goal.

## Testing strategy

- Phases 1–2: write BusTub-style phase test specs **before** the implementation.
- Phase 4: crash/fault-injection tests for ARIES recovery.
- Phase 5: MIT 6.824-style harness that injects network partitions; Raft correctness is not considered verified without it.
- Playwright is limited to dashboard smoke tests (render, WebSocket connection, per-event color change); never use it to verify engine concurrency/failure behavior.

## Workflow conventions

- One Claude session per phase; at phase end the user writes a summary in `progress.md` and runs `/clear`.
- Guardrail hooks (planned): same-error circuit breaker (block after 2 consecutive identical `go build`/`go test` failures per file+error signature), race-detector output compressor, custom `go/ast`/`go/packages` dependency graph from Phase 3. All hooks must **fail open** (exit 0 on internal error).

## Working with the user (learning project)

The purpose of this repo is for the user to learn DB internals (DDIA + systems programming coursework), so these rules take priority over speed:

1. **Completion criterion first.** Every implementation request should open with a one-line completion criterion for the phase (e.g. "SlottedPage must not corrupt variable-length tuples at extreme sizes"). If a request lacks one, ask for it before implementing — do not invent your own criterion, since drifting criteria break consistency between modules.
2. **No commits of concurrency/recovery code before the user reviews it.** For MVCC (Phase 3), ARIES (Phase 4), and Raft (Phase 5), stop after tests pass and hand over for line-by-line review, even if tests are green. Point out the edge cases worth checking (e.g. "what happens if two transactions enter this lock at once?"), since bugs outside test coverage are not caught by passing tests.
3. **Be ready to justify design choices.** After delivering code, the user will ask why a data structure was chosen or what breaks without a given lock. Answer with the concrete failure scenario, not just the conclusion.
4. **Diagnose before fixing.** When a test fails, explain the root cause first and wait for the user before changing code. Do not jump straight to a fix.
5. **Do not write `progress.md` session summaries.** The user writes their own 3-line summary at the end of each session.
6. **When the circuit breaker trips, stop.** Do not retry or look for a workaround. Tell the user the approach is likely wrong and point to the relevant DDIA chapter or course material to re-read.
7. **Keep school assignments separate (academic integrity).** SWE3003 submissions are checked for similarity against each other and public implementations. Never write or translate code for an ongoing assignment, and never port MS_DB code into one; help with concepts and failure diagnosis only. Do not commit assignment code into this repository.
