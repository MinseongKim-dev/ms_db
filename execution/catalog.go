package execution

import (
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/MinseongKim-dev/ms_db/storage"
)

// TableInfo is one table: its schema and the heap holding its rows.
type TableInfo struct {
	Name   string
	Schema *Schema
	Heap   *storage.TableHeap

	dm *storage.DiskManager
	bp *storage.BufferPool
}

// Insert encodes t against the table schema and appends it.
func (ti *TableInfo) Insert(t Tuple) (storage.RID, error) {
	b, err := EncodeTuple(ti.Schema, t)
	if err != nil {
		return storage.RID{}, err
	}
	return ti.Heap.Insert(b)
}

// count scans the heap; the planner uses it to pick the hash-join build side.
func (ti *TableInfo) count() (int, error) {
	n := 0
	it := ti.Heap.Iterator()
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
//
// Each file gets its own BufferPool of poolSize frames, because a
// BufferPool serves exactly one DiskManager.
type Catalog struct {
	dir      string
	poolSize int
	meta     *TableInfo
	tables   map[string]*TableInfo
}

var (
	identRE    = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)
	metaSchema = NewSchema(Column{Name: "name", Type: TypeVarchar}, Column{Name: "columns", Type: TypeVarchar})
)

// OpenCatalog opens (or creates) the catalog in dir and every table in it.
func OpenCatalog(dir string, poolSize int) (*Catalog, error) {
	c := &Catalog{dir: dir, poolSize: poolSize, tables: map[string]*TableInfo{}}
	meta, err := c.openHeap("catalog.db", "catalog", metaSchema)
	if err != nil {
		return nil, err
	}
	c.meta = meta

	it := meta.Heap.Iterator()
	for {
		_, b, ok, err := it.Next()
		if err != nil {
			c.Close()
			return nil, err
		}
		if !ok {
			break
		}
		row, err := DecodeTuple(metaSchema, b)
		if err != nil {
			c.Close()
			return nil, err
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
	if !identRE.MatchString(name) || name == "catalog" {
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
		if !identRE.MatchString(col.Name) || seen[col.Name] {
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
	ti, ok := c.tables[name]
	if !ok {
		return nil, fmt.Errorf("execution: unknown table %q", name)
	}
	return ti, nil
}

// Tables returns the table names in sorted order.
func (c *Catalog) Tables() []string {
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
