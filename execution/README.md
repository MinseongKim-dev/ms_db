# execution

Phase 2 query layer: `sql.Parse` → `DB.planSelect` → Volcano executors over `storage.TableHeap`.

- `sql/`: lexer, recursive-descent parser and AST. It handles syntax only, with no catalog access.
- `types.go`: `Value`, `Schema` and the tuple encoding.
- `catalog.go`: maps tables to `<name>.tbl` heap files and stores their definitions in `catalog.db`.
- `expr.go`: bound expressions using SQL three-valued logic.
- `executor.go`: SeqScan, Filter, Projection, block nested loop join, hash join, aggregation and sort.
- `planner.go`: name resolution, join choice (hash join for equi-joins, built on the smaller table), and GROUP BY binding.
- `db.go`: the `Open` / `Exec` / `Close` entry point.
