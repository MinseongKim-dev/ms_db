package execution

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/MinseongKim-dev/ms_db/execution/sql"
	"github.com/MinseongKim-dev/ms_db/storage"
)

// TableInfo is one table: its schema and the heap holding its rows.
//
// Each stored row is one flag byte followed by the encoded tuple. The flag
// marks a row deleted by a transaction that has not finished yet: the row
// stays in place (same RID, same length) so an abort can clear the flag
// again, and commit removes it physically. Scans skip flagged rows; under
// 2PL only the deleting transaction itself can reach them.
//
// latch protects the heap's pages and its first/last pointers for the length
// of one heap call. It is a short-term physical latch, not a transaction
// lock: transaction isolation comes from the lock manager.
type TableInfo struct {
	Name   string
	Schema *Schema
	Heap   *storage.TableHeap

	latch sync.Mutex
	dm    *storage.DiskManager
	bp    *storage.BufferPool
}

// Row layout. Every stored row is a header followed by the encoded tuple;
// these helpers are the only code that knows the header's shape, so a
// format change (MVCC version stamps in Phase 3b) is confined to them and
// to formatVersion.
const (
	rowHeaderSize      = 1
	rowLive       byte = 0
	rowDeleted    byte = 1
)

func makeRow(tuple []byte) []byte  { return append([]byte{rowLive}, tuple...) }
func rowIsDeleted(row []byte) bool { return row[0] == rowDeleted }
func rowTuple(row []byte) []byte   { return row[rowHeaderSize:] }
func setRowDeleted(row []byte, deleted bool) {
	row[0] = rowLive
	if deleted {
		row[0] = rowDeleted
	}
}

// Insert encodes t against the table schema and appends it as a live row.
// It takes no transaction lock and registers no undo: it is for loading the
// catalog and for executor tests. SQL INSERT goes through Tx.insertRow.
func (ti *TableInfo) Insert(t Tuple) (storage.RID, error) {
	b, err := EncodeTuple(ti.Schema, t)
	if err != nil {
		return storage.RID{}, err
	}
	return ti.insertEncoded(b)
}

func (ti *TableInfo) insertEncoded(b []byte) (storage.RID, error) {
	row := makeRow(b)
	if len(row) > storage.MaxHeapTupleSize {
		return storage.RID{}, fmt.Errorf("%w: row is %d bytes", storage.ErrTupleTooLarge, len(row))
	}
	ti.latch.Lock()
	defer ti.latch.Unlock()
	return ti.Heap.Insert(row)
}

// setDeleted flips the delete flag of the row at rid in place.
func (ti *TableInfo) setDeleted(rid storage.RID, deleted bool) error {
	ti.latch.Lock()
	defer ti.latch.Unlock()
	row, err := ti.Heap.Get(rid)
	if err != nil {
		return err
	}
	setRowDeleted(row, deleted)
	return ti.Heap.Overwrite(rid, row)
}

// remove deletes the row at rid physically.
func (ti *TableInfo) remove(rid storage.RID) error {
	ti.latch.Lock()
	defer ti.latch.Unlock()
	return ti.Heap.Delete(rid)
}

// rowIter returns live rows in RID order, taking the latch per row so other
// transactions' heap calls interleave between rows.
type rowIter struct {
	ti *TableInfo
	it *storage.TableIterator
}

func (ti *TableInfo) rows() *rowIter {
	ti.latch.Lock()
	defer ti.latch.Unlock()
	return &rowIter{ti: ti, it: ti.Heap.Iterator()}
}

func (r *rowIter) Next() (storage.RID, Tuple, bool, error) {
	for {
		r.ti.latch.Lock()
		rid, b, ok, err := r.it.Next()
		r.ti.latch.Unlock()
		if err != nil || !ok {
			return storage.RID{}, nil, false, err
		}
		if len(b) < rowHeaderSize {
			return storage.RID{}, nil, false, fmt.Errorf("%w: short row at %v", errCorruptTuple, rid)
		}
		if rowIsDeleted(b) {
			continue
		}
		t, err := DecodeTuple(r.ti.Schema, rowTuple(b))
		return rid, t, err == nil, err
	}
}

// count returns the number of live rows; the planner uses it to pick the
// hash-join build side. It takes no transaction lock, so it may count rows
// of uncommitted transactions; that only affects a heuristic.
func (ti *TableInfo) count() (int, error) {
	n := 0
	it := ti.rows()
	for {
		_, _, ok, err := it.Next()
		if err != nil || !ok {
			return n, err
		}
		n++
	}
}

// Catalog maps table names to tables. It lives in a directory:
//
//	catalog.db    a TableHeap of (name VARCHAR, columns VARCHAR) rows, where
//	              columns is "col:TYPE,col:TYPE"
//	<name>.tbl    one TableHeap file per table
//	FORMAT        the on-disk format version (formatVersion)
//
// Each file gets its own BufferPool of poolSize frames, because a
// BufferPool serves exactly one DiskManager.
type Catalog struct {
	mu       sync.RWMutex // guards tables
	dir      string
	poolSize int
	meta     *TableInfo
	tables   map[string]*TableInfo
}

var (
	identRE    = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)
	metaSchema = NewSchema(Column{Name: "name", Type: TypeVarchar}, Column{Name: "columns", Type: TypeVarchar})
)

// formatVersion is the on-disk layout this code reads and writes. Bump it
// whenever the row or page layout changes:
//
//	1  Phase 2: rows are bare encoded tuples (no FORMAT file)
//	2  Phase 3a: one header byte (delete flag) before each tuple
const formatVersion = 2

const formatFile = "FORMAT"

// ErrIncompatibleFormat means dir was written by a different on-disk format.
// There is no migration: the files would otherwise be misread silently.
var ErrIncompatibleFormat = errors.New("execution: database directory uses an incompatible on-disk format")

// checkFormat verifies dir's format version, stamping a new directory.
func checkFormat(dir string) error {
	path := filepath.Join(dir, formatFile)
	b, err := os.ReadFile(path)
	switch {
	case err == nil:
		v, perr := strconv.Atoi(strings.TrimSpace(string(b)))
		if perr != nil || v != formatVersion {
			return fmt.Errorf("%w: %s says %q, this build uses %d", ErrIncompatibleFormat, formatFile, strings.TrimSpace(string(b)), formatVersion)
		}
		return nil
	case !errors.Is(err, os.ErrNotExist):
		return err
	}
	if fi, err := os.Stat(filepath.Join(dir, "catalog.db")); err == nil && fi.Size() > 0 {
		return fmt.Errorf("%w: catalog has no %s file, so it predates format %d", ErrIncompatibleFormat, formatFile, formatVersion)
	}
	return os.WriteFile(path, []byte(strconv.Itoa(formatVersion)+"\n"), 0o644)
}

// OpenCatalog opens (or creates) the catalog in dir and every table in it.
func OpenCatalog(dir string, poolSize int) (*Catalog, error) {
	if err := checkFormat(dir); err != nil {
		return nil, err
	}
	c := &Catalog{dir: dir, poolSize: poolSize, tables: map[string]*TableInfo{}}
	meta, err := c.openHeap("catalog.db", "catalog", metaSchema)
	if err != nil {
		return nil, err
	}
	c.meta = meta

	it := meta.rows()
	for {
		_, row, ok, err := it.Next()
		if err != nil {
			c.Close()
			return nil, err
		}
		if !ok {
			break
		}
		cols, err := parseColumns(row[1].Str())
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("execution: catalog entry %q: %w", row[0].Str(), err)
		}
		if _, err := c.openTable(row[0].Str(), cols); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

func (c *Catalog) openHeap(file, name string, s *Schema) (*TableInfo, error) {
	dm, err := storage.OpenDiskManager(filepath.Join(c.dir, file))
	if err != nil {
		return nil, err
	}
	bp := storage.NewBufferPool(dm, c.poolSize)
	heap, err := storage.OpenTableHeap(bp)
	if err != nil {
		dm.Close()
		return nil, err
	}
	return &TableInfo{Name: name, Schema: s, Heap: heap, dm: dm, bp: bp}, nil
}

func (c *Catalog) openTable(name string, cols []Column) (*TableInfo, error) {
	for i := range cols {
		cols[i].Table = name
	}
	ti, err := c.openHeap(name+".tbl", name, NewSchema(cols...))
	if err != nil {
		return nil, err
	}
	c.tables[name] = ti
	return ti, nil
}

// CreateTable adds a table and persists its definition.
func (c *Catalog) CreateTable(name string, cols []Column) (*TableInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !identRE.MatchString(name) || name == "catalog" || sql.IsReserved(name) {
		return nil, fmt.Errorf("execution: invalid table name %q", name)
	}
	if _, ok := c.tables[name]; ok {
		return nil, fmt.Errorf("execution: table %q already exists", name)
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("execution: table %q has no columns", name)
	}
	seen := map[string]bool{}
	var spec []string
	for _, col := range cols {
		if !identRE.MatchString(col.Name) || seen[col.Name] || sql.IsReserved(col.Name) {
			return nil, fmt.Errorf("execution: invalid or duplicate column %q", col.Name)
		}
		if col.Type != TypeInt && col.Type != TypeVarchar {
			return nil, fmt.Errorf("execution: column %q has invalid type", col.Name)
		}
		seen[col.Name] = true
		spec = append(spec, col.Name+":"+col.Type.String())
	}
	ti, err := c.openTable(name, append([]Column(nil), cols...))
	if err != nil {
		return nil, err
	}
	// Persist the definition only after the table file opened, so a failure
	// never leaves a catalog entry without a table.
	if _, err := c.meta.Insert(Tuple{StrValue(name), StrValue(strings.Join(spec, ","))}); err != nil {
		delete(c.tables, name)
		ti.dm.Close()
		return nil, err
	}
	return ti, nil
}

func parseColumns(spec string) ([]Column, error) {
	var cols []Column
	for _, part := range strings.Split(spec, ",") {
		name, typ, ok := strings.Cut(part, ":")
		if !ok {
			return nil, fmt.Errorf("bad column spec %q", part)
		}
		col := Column{Name: name}
		switch typ {
		case "INT":
			col.Type = TypeInt
		case "VARCHAR":
			col.Type = TypeVarchar
		default:
			return nil, fmt.Errorf("bad column type %q", typ)
		}
		cols = append(cols, col)
	}
	return cols, nil
}

// Table looks up a table by name.
func (c *Catalog) Table(name string) (*TableInfo, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ti, ok := c.tables[name]
	if !ok {
		return nil, fmt.Errorf("execution: unknown table %q", name)
	}
	return ti, nil
}

// Tables returns the table names in sorted order.
func (c *Catalog) Tables() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	names := make([]string, 0, len(c.tables))
	for n := range c.tables {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// PinnedPages sums pinned pages across every pool; a finished query must
// leave it at zero.
func (c *Catalog) PinnedPages() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	n := 0
	if c.meta != nil {
		n += c.meta.bp.NumPinnedPages()
	}
	for _, ti := range c.tables {
		n += ti.bp.NumPinnedPages()
	}
	return n
}

// Close flushes every pool and closes every file, returning the first error.
func (c *Catalog) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var first error
	all := make([]*TableInfo, 0, len(c.tables)+1)
	for _, ti := range c.tables {
		all = append(all, ti)
	}
	if c.meta != nil {
		all = append(all, c.meta)
	}
	for _, ti := range all {
		if err := ti.bp.FlushAll(); err != nil && first == nil {
			first = err
		}
		if err := ti.dm.Close(); err != nil && first == nil {
			first = err
		}
	}
	c.tables, c.meta = map[string]*TableInfo{}, nil
	return first
}
