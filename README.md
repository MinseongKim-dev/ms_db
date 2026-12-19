# MS_DB

A toy relational database engine written from scratch in Go, built as a learning project. It follows a five-phase roadmap modeled on CMU 15-445 (BusTub), DDIA and MIT 6.824.

| Phase | What it does | Package |
| --- | --- | --- |
| 1. Storage | 4KB pages with CRC32, slotted pages, an LRU buffer pool (pin/unpin), a B+Tree, and the table heap | `storage/` |
| 2. Query | A SQL parser, a catalog, and Volcano-style executors: scan, filter, project, block NLJ, hash join, aggregation, sort | `execution/`, `execution/sql/` |
| 3. Transactions | MVCC with serializable snapshot isolation (SSI), and `SELECT … AS OF <csn>`. Strict 2PL with deadlock detection came first and was fully replaced (see PR #9). | `transaction/` |
| 4. Recovery | A write-ahead log and ARIES recovery (Analysis → Redo → Undo with CLRs), plus full page images to repair torn pages | `recovery/`, `engine/` |
| 5. Consensus | Raft leader election and log replication over net/rpc, and SQL replicated through the log | `consensus/`, `cmd/msdb` |

Glass-Box Studio (`studio/` + `web/`) shows the buffer pool frames, the B+Tree and engine events live.

## Running

```bash
go test -race ./...    # every test, including crash injection and network partitions
make studio            # Glass-Box Studio at http://127.0.0.1:7461

# one crash-safe database (WAL + ARIES), over HTTP and an interactive SQL prompt
go build -o bin/msdb ./cmd/msdb
bin/msdb --data /tmp/db --http 127.0.0.1:8000 --repl
curl -d 'SELECT * FROM kv' 127.0.0.1:8000/sql   # autocommit; 409 after repeated serialization failures

# a 3-node replicated SQL cluster (three processes)
P=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
bin/msdb --cluster $P --cluster-id 0 --http 127.0.0.1:8001 --data /tmp/n0 &
bin/msdb --cluster $P --cluster-id 1 --http 127.0.0.1:8002 --data /tmp/n1 &
bin/msdb --cluster $P --cluster-id 2 --http 127.0.0.1:8003 --data /tmp/n2 &
curl -d 'CREATE TABLE kv (k INT, v INT)' 127.0.0.1:8001/sql   # a follower answers 421 with a leader hint
curl -d 'INSERT INTO kv VALUES (1, 10)'  127.0.0.1:8001/sql
curl -d 'SELECT * FROM kv'               127.0.0.1:8002/local  # that node's own copy, read without Raft
```

## SQL subset

- **Statements:** `CREATE TABLE` (INT, VARCHAR), `INSERT … VALUES`, `UPDATE … SET`, `DELETE`, `SELECT`
- **SELECT clauses:** `WHERE`, one `JOIN … ON`, `COUNT`/`SUM`/`MIN`/`MAX`, `GROUP BY`, `ORDER BY`, `AS OF <csn>`
- **Expressions:** `+` and `-`
- **Transactions:** `BEGIN`, `COMMIT`, `ROLLBACK` (in a `Session`)

## How the layers fit together

```
consensus.Replicated ── Raft log ──> every node applies SQL in log order
        │                                 (the commit record stores the Raft index,
        │                                  so a restart resumes after it)
engine.Open ── recovery.Recover (ARIES) ──> execution.DB (+ WAL)
                                              ├─ sql parser → planner → Volcano executors
                                              ├─ transaction.Manager (MVCC/SSI, TXNLOG)
                                              └─ storage: TableHeap → BufferPool → DiskManager
```

Packages may only import downward: storage → transaction/execution → recovery → engine → consensus.

## Known limits

- **Storage:** no vacuum, so old row versions accumulate.
- **Indexes:** the B+Tree is not used by SQL yet and is not WAL-logged.
- **Recovery:** no fuzzy checkpoints; the log only shrinks at a clean shutdown.
- **Raft:** no snapshots or membership changes. A restarted node keeps its copy (each node is a crash-safe engine) and applies only entries after the Raft index in its last commit record, but the Raft log itself is never compacted.
- **Cluster clients:** no exactly-once deduplication, so a client that retries after a timeout may apply a write twice; multi-statement transactions are only available on a single node.
- **SSI:** read tracking is per table, so transactions that touch different rows of the same table can still abort each other.
