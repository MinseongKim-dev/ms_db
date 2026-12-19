package execution

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/MinseongKim-dev/ms_db/execution/sql"
	"github.com/MinseongKim-dev/ms_db/storage"
)

// Index is a secondary B+Tree index over one INT column of a table.
//
// It holds one entry (value, RID) for every row version whose column is not
// NULL, visible or not: MVCC keeps old versions in the heap, and a reader
// with an old snapshot (or AS OF) must still find them. Readers therefore
// treat the index as a list of candidates and check each version's
// visibility and the WHERE predicate on the heap row, exactly as a
// sequential scan would.
//
// The index is derived data and is not write-ahead logged: every Open
// rebuilds it from the heap after recovery, so it can never disagree with
// the recovered rows. Its definition is a catalog row, so it survives.
//
// The index is changed only under its table's latch (with the heap insert
// that creates the version), so the single-threaded B+Tree is never used
// concurrently.
type Index struct {
	Name   string
	Table  string
	Column string
	col    int
	ti     *TableInfo

	tree *storage.BTree
	dm   *storage.DiskManager
	bp   *storage.BufferPool
}

// Tree exposes the index's B+Tree for read-only observers (Studio).
// Use Snapshot to read its shape consistently.
func (ix *Index) Tree() *storage.BTree { return ix.tree }

// Snapshot pictures the index's B+Tree under its table latch, so no insert
// is half-way through a split while it is read.
func (ix *Index) Snapshot(maxNodes int) (storage.TreeSnapshot, error) {
	ix.ti.latch.Lock()
	defer ix.ti.latch.Unlock()
	return ix.tree.Snapshot(maxNodes)
}

// Pool exposes the index's buffer pool for read-only observers.
func (ix *Index) Pool() *storage.BufferPool { return ix.bp }

// indexDefPrefix marks catalog rows that define an index rather than a
// table: (name, "INDEX table(column)").
const indexDefPrefix = "INDEX "

func indexDef(table, column string) string { return indexDefPrefix + table + "(" + column + ")" }

func parseIndexDef(s string) (table, column string, ok bool) {
	rest, ok := strings.CutPrefix(s, indexDefPrefix)
	if !ok {
		return "", "", false
	}
	table, rest, ok = strings.Cut(rest, "(")
	if !ok || !strings.HasSuffix(rest, ")") {
		return "", "", false
	}
	return table, strings.TrimSuffix(rest, ")"), true
}

// openIndex creates the index file from scratch and fills it from every
// version in ti's heap. Callers hold c.mu.
func (c *Catalog) openIndex(name string, ti *TableInfo, column string) (*Index, error) {
	col := -1
	for i, cl := range ti.Schema.Columns {
		if cl.Name == column {
			col = i
		}
	}
	if col < 0 {
		return nil, fmt.Errorf("execution: table %q has no column %q", ti.Name, column)
	}
	if ti.Schema.Columns[col].Type != TypeInt {
		return nil, fmt.Errorf("execution: only INT columns can be indexed (%s.%s)", ti.Name, column)
	}
	path := filepath.Join(c.dir, name+".idx")
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	dm, err := storage.OpenDiskManager(path)
	if err != nil {
		return nil, err
	}
	bp := storage.NewBufferPool(dm, c.poolSize)
	tree, err := storage.OpenBTree(bp, &storage.BTreeOptions{
		LeafMax: c.indexFanout, InternalMax: c.indexFanout, Duplicates: true,
	})
	if err != nil {
		dm.Close()
		return nil, err
	}
	ix := &Index{Name: name, Table: ti.Name, Column: column, col: col, ti: ti, tree: tree, dm: dm, bp: bp}

	// Build under the latch, so no version is inserted between the scan
	// and the moment the index joins ti.indexes.
	ti.latch.Lock()
	defer ti.latch.Unlock()
	it := ti.Heap.Iterator()
	for {
		rid, b, ok, err := it.Next()
		if err == nil && ok {
			err = ix.add(ti.Schema, rid, b)
		}
		if err != nil {
			dm.Close()
			return nil, err
		}
		if !ok {
			break
		}
	}
	ti.indexes = append(ti.indexes, ix)
	return ix, nil
}

// add indexes the version row (header + tuple) stored at rid.
func (ix *Index) add(s *Schema, rid storage.RID, row []byte) error {
	if len(row) < rowHeaderSize {
		return fmt.Errorf("%w: short row at %v", errCorruptTuple, rid)
	}
	t, err := DecodeTuple(s, rowTuple(row))
	if err != nil {
		return err
	}
	if v := t[ix.col]; !v.IsNull() {
		return ix.tree.Insert(v.Int(), rid)
	}
	return nil
}

// CreateIndex builds an index named name on table(column) and persists its
// definition.
func (c *Catalog) CreateIndex(name, table, column string) (*Index, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !identRE.MatchString(name) || name == "catalog" || sql.IsReserved(name) {
		return nil, fmt.Errorf("execution: invalid index name %q", name)
	}
	if _, ok := c.indexes[name]; ok {
		return nil, fmt.Errorf("execution: index %q already exists", name)
	}
	if _, ok := c.tables[name]; ok {
		return nil, fmt.Errorf("execution: %q is already a table name", name)
	}
	ti, ok := c.tables[table]
	if !ok {
		return nil, fmt.Errorf("execution: unknown table %q", table)
	}
	ix, err := c.openIndex(name, ti, column)
	if err != nil {
		return nil, err
	}
	if _, err := c.meta.Insert(Tuple{StrValue(name), StrValue(indexDef(table, column))}); err != nil {
		ti.dropIndex(ix)
		return nil, err
	}
	c.indexes[name] = ix
	return ix, nil
}

func (ti *TableInfo) dropIndex(ix *Index) {
	ti.latch.Lock()
	defer ti.latch.Unlock()
	for i, o := range ti.indexes {
		if o == ix {
			ti.indexes = append(ti.indexes[:i], ti.indexes[i+1:]...)
			break
		}
	}
	ix.dm.Close()
}

// Indexes returns every index, sorted by name.
func (c *Catalog) Indexes() []*Index {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]*Index, 0, len(c.indexes))
	for _, ix := range c.indexes {
		out = append(out, ix)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Index looks up an index by name.
func (c *Catalog) Index(name string) (*Index, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ix, ok := c.indexes[name]
	return ix, ok
}

// ---- access path ----

// keyRange is an inclusive range of index keys.
type keyRange struct {
	ix     *Index
	lo, hi int64
}

// chooseIndex looks for a conjunct of where of the form col op INT literal
// (op one of = < <= > >=, either side) on an indexed column of ti, and
// returns the narrowest key range they allow on one index. qual is the name
// the query uses for ti (alias); unqualified columns also match. The full
// predicate is still evaluated on every row the index returns.
func chooseIndex(ti *TableInfo, qual string, where sql.Expr) (keyRange, bool) {
	ti.latch.Lock()
	idx := append([]*Index(nil), ti.indexes...)
	ti.latch.Unlock()
	if where == nil || len(idx) == 0 {
		return keyRange{}, false
	}
	var conj []sql.Expr
	var split func(e sql.Expr)
	split = func(e sql.Expr) {
		if b, ok := e.(*sql.Binary); ok && b.Op == "AND" {
			split(b.L)
			split(b.R)
			return
		}
		conj = append(conj, e)
	}
	split(where)

	best, found := keyRange{}, false
	for _, ix := range idx {
		r, used := keyRange{ix: ix, lo: math.MinInt64, hi: math.MaxInt64}, false
		for _, e := range conj {
			b, ok := e.(*sql.Binary)
			if !ok {
				continue
			}
			op, col, lit, ok := columnVsInt(b)
			if !ok || col.Name != ix.Column || (col.Table != "" && col.Table != qual) {
				continue
			}
			v := lit.V
			switch op {
			case "=":
				r.lo, r.hi = max(r.lo, v), min(r.hi, v)
			case ">=":
				r.lo = max(r.lo, v)
			case "<=":
				r.hi = min(r.hi, v)
			case ">":
				if v == math.MaxInt64 {
					r.lo, r.hi = 1, 0 // empty
				} else {
					r.lo = max(r.lo, v+1)
				}
			case "<":
				if v == math.MinInt64 {
					r.lo, r.hi = 1, 0
				} else {
					r.hi = min(r.hi, v-1)
				}
			default:
				continue
			}
			used = true
		}
		// Prefer the narrowest range (equality beats an open range).
		if used && (!found || uint64(r.hi-r.lo) < uint64(best.hi-best.lo) || r.lo > r.hi) {
			best, found = r, true
		}
	}
	return best, found
}

// columnVsInt normalises b to "column op literal".
func columnVsInt(b *sql.Binary) (string, *sql.ColumnRef, *sql.IntLit, bool) {
	if c, ok := b.L.(*sql.ColumnRef); ok {
		if l, ok := b.R.(*sql.IntLit); ok {
			return b.Op, c, l, true
		}
	}
	if c, ok := b.R.(*sql.ColumnRef); ok {
		if l, ok := b.L.(*sql.IntLit); ok {
			flip := map[string]string{"=": "=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}
			op, ok := flip[b.Op]
			return op, c, l, ok
		}
	}
	return "", nil, nil, false
}

// indexIter returns the versions in r that vis accepts, in index order.
// The candidate RIDs are collected first under the latch, so no pin or
// latch is held between calls.
type indexIter struct {
	ti   *TableInfo
	vis  visibility
	rids []storage.RID
	pos  int
}

func (ti *TableInfo) indexRows(vis visibility, r keyRange) (*indexIter, error) {
	if vis == nil {
		vis = frozenOnly
	}
	it := &indexIter{ti: ti, vis: vis}
	if r.lo > r.hi {
		return it, nil
	}
	ti.latch.Lock()
	defer ti.latch.Unlock()
	err := r.ix.tree.RangeScan(r.lo, r.hi, func(_ int64, rid storage.RID) bool {
		it.rids = append(it.rids, rid)
		return true
	})
	return it, err
}

func (r *indexIter) Next() (storage.RID, Tuple, bool, error) {
	for r.pos < len(r.rids) {
		rid := r.rids[r.pos]
		r.pos++
		r.ti.latch.Lock()
		b, err := r.ti.Heap.Get(rid)
		r.ti.latch.Unlock()
		if errors.Is(err, storage.ErrSlotNotFound) {
			continue // the version is gone; the index entry is stale
		}
		if err != nil {
			return storage.RID{}, nil, false, err
		}
		if len(b) < rowHeaderSize {
			return storage.RID{}, nil, false, fmt.Errorf("%w: short row at %v", errCorruptTuple, rid)
		}
		if !r.vis(rowXmin(b), rowXmax(b)) {
			continue
		}
		t, err := DecodeTuple(r.ti.Schema, rowTuple(b))
		return rid, t, err == nil, err
	}
	return storage.RID{}, nil, false, nil
}

// rowSource is what scans read from: a heap scan or an index scan.
type rowSource interface {
	Next() (storage.RID, Tuple, bool, error)
}

// source opens the cheapest row source for rows of ti matching where.
func (ti *TableInfo) source(vis visibility, qual string, where sql.Expr) (rowSource, error) {
	if r, ok := chooseIndex(ti, qual, where); ok {
		return ti.indexRows(vis, r)
	}
	return ti.rows(vis), nil
}
