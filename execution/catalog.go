package execution

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/MinseongKim-dev/ms_db/execution/sql"
	"github.com/MinseongKim-dev/ms_db/storage"
	"github.com/MinseongKim-dev/ms_db/transaction"
	"github.com/MinseongKim-dev/ms_db/vfs"
)

// TableInfo is one table: its schema and the heap holding its rows.
//
// The heap holds row versions (MVCC). Each version is a header with xmin
// (creating transaction) and xmax (deleting/superseding transaction, 0 if
// none) followed by the encoded tuple. Versions are only ever appended or
// have their xmax stamped in place; which ones a reader sees is decided by
// its snapshot (transaction.Manager.Visible).
//
// latch protects the heap's pages and first/last pointers for the length of
// one heap call, and makes "check xmax, then stamp it" atomic. It is a
// short-term physical latch; isolation comes from MVCC/SSI.
type TableInfo struct {
	Name   string
	Schema *Schema
	Heap   *storage.TableHeap

	latch   sync.Mutex
	dm      *storage.DiskManager
	bp      *storage.BufferPool
	indexes []*Index // guarded by latch
}

// Pool exposes the table's buffer pool for read-only observers (Studio).
func (ti *TableInfo) Pool() *storage.BufferPool { return ti.bp }

// Row layout: xmin uint64 | xmax uint64 | encoded tuple (little-endian).
// These helpers are the only code that knows the header's shape; a layout
// change must also bump formatVersion.
const rowHeaderSize = 16

func makeRow(xmin transaction.TxnID, tuple []byte) []byte {
	row := make([]byte, rowHeaderSize, rowHeaderSize+len(tuple))
	binary.LittleEndian.PutUint64(row[0:8], uint64(xmin))
	return append(row, tuple...)
}
func rowXmin(row []byte) transaction.TxnID {
	return transaction.TxnID(binary.LittleEndian.Uint64(row[0:8]))
}
func rowXmax(row []byte) transaction.TxnID {
	return transaction.TxnID(binary.LittleEndian.Uint64(row[8:16]))
}
func setRowXmax(row []byte, x transaction.TxnID) {
	binary.LittleEndian.PutUint64(row[8:16], uint64(x))
}
func rowTuple(row []byte) []byte { return row[rowHeaderSize:] }

// visibility decides which versions a scan returns. nil means the frozen
// world: only versions created outside any transaction and never deleted
// (catalog rows, executor tests).
type visibility func(xmin, xmax transaction.TxnID) bool

func frozenOnly(xmin, xmax transaction.TxnID) bool {
	return xmin == transaction.Frozen && xmax == 0
}

// Insert encodes t and appends it as a frozen version, visible to everyone
// at once. It bypasses transactions: it is for the catalog and for
// executor tests. SQL INSERT goes through Tx.
func (ti *TableInfo) Insert(t Tuple) (storage.RID, error) {
	b, err := EncodeTuple(ti.Schema, t)
	if err != nil {
		return storage.RID{}, err
	}
	return ti.insertVersion(transaction.Frozen, b)
}

func (ti *TableInfo) insertVersion(xmin transaction.TxnID, b []byte) (storage.RID, error) {
	row := makeRow(xmin, b)
	if len(row) > storage.MaxHeapTupleSize {
		return storage.RID{}, fmt.Errorf("%w: row is %d bytes", storage.ErrTupleTooLarge, len(row))
	}
	ti.latch.Lock()
	defer ti.latch.Unlock()
	rid, err := ti.Heap.InsertTxn(uint64(xmin), row)
	if err != nil {
		return rid, err
	}
	// Index the new version in the same critical section, so an index
	// scan never sees the version without its entry. A failure here fails
	// the statement (and so its transaction); the version stays invisible.
	for _, ix := range ti.indexes {
		if err := ix.add(ti.Schema, rid, row); err != nil {
			return rid, fmt.Errorf("index %s: %w", ix.Name, err)
		}
	}
	return rid, nil
}

// stampXmax marks the version at rid deleted by t. Reading the current xmax,
// checking it with Claim and writing the new one happen under the latch, so
// two transactions can never both stamp the same version.
func (ti *TableInfo) stampXmax(m *transaction.Manager, t *transaction.Txn, rid storage.RID) error {
	ti.latch.Lock()
	defer ti.latch.Unlock()
	row, err := ti.Heap.Get(rid)
	if err != nil {
		return err
	}
	if err := m.Claim(t, rowXmax(row)); err != nil {
		return err
	}
	setRowXmax(row, t.ID())
	return ti.Heap.OverwriteTxn(uint64(t.ID()), rid, row)
}

// rowIter returns the versions vis accepts, in RID order, taking the latch
// per row so other transactions' heap calls interleave between rows.
type rowIter struct {
	ti  *TableInfo
	it  *storage.TableIterator
	vis visibility
}

func (ti *TableInfo) rows(vis visibility) *rowIter {
	if vis == nil {
		vis = frozenOnly
	}
	ti.latch.Lock()
	defer ti.latch.Unlock()
	return &rowIter{ti: ti, it: ti.Heap.Iterator(), vis: vis}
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
		if !r.vis(rowXmin(b), rowXmax(b)) {
			continue
		}
		t, err := DecodeTuple(r.ti.Schema, rowTuple(b))
		return rid, t, err == nil, err
	}
}

// count returns the number of rows vis accepts; the planner uses it to pick
// the hash-join build side.
func (ti *TableInfo) count(vis visibility) (int, error) {
	n := 0
	it := ti.rows(vis)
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
//	<name>.idx    one B+Tree file per index, rebuilt at every open; the
//	              index's catalog row is (name, "INDEX table(column)")
//	FORMAT        the on-disk format version (formatVersion)
//
// Each file gets its own BufferPool of poolSize frames, because a
// BufferPool serves exactly one DiskManager.
type Catalog struct {
	mu          sync.RWMutex   // guards tables and indexes
	log         storage.Logger // nil: no write-ahead logging
	dir         string
	poolSize    int
	indexFanout int    // B+Tree keys per node for indexes; 0: page-sized
	fs          vfs.FS // heap files (index files are derived and stay on the OS)
	// onIOFail hears of the first failed write or fsync of any heap file
	// (DB.Open points it at the transaction manager's Stop).
	onIOFail atomic.Pointer[func(error)]
	meta     *TableInfo
	tables   map[string]*TableInfo
	indexes  map[string]*Index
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
//	3  Phase 3b: xmin/xmax version header (16 bytes); TXNLOG status log
//	4  Phase 4: pageLSN in every heap page header; WAL file
const formatVersion = 4

const formatFile = "FORMAT"

// ErrIncompatibleFormat means dir was written by a different on-disk format.
// There is no migration: the files would otherwise be misread silently.
var ErrIncompatibleFormat = errors.New("execution: database directory uses an incompatible on-disk format")

// CheckFormat verifies dir's on-disk format version, stamping a new
// directory. Run it before anything else touches the files (recovery).
func CheckFormat(dir string) error {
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
	if err := os.WriteFile(path, []byte(strconv.Itoa(formatVersion)+"\n"), 0o644); err != nil {
		return err
	}
	return syncPathAndDir(path)
}

// syncPathAndDir fsyncs a file and its directory entry.
func syncPathAndDir(path string) error {
	for _, p := range []string{path, filepath.Dir(path)} {
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		err = f.Sync()
		f.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

// OpenCatalog opens (or creates) the catalog in dir and every table in it,
// without write-ahead logging.
func OpenCatalog(dir string, poolSize int) (*Catalog, error) {
	return OpenCatalogLogged(dir, poolSize, nil)
}

// OpenCatalogLogged is OpenCatalog with every heap logging to l.
func OpenCatalogLogged(dir string, poolSize int, l storage.Logger) (*Catalog, error) {
	return openCatalog(dir, poolSize, l, 0, nil)
}

func openCatalog(dir string, poolSize int, l storage.Logger, indexFanout int, fs vfs.FS) (*Catalog, error) {
	if err := CheckFormat(dir); err != nil {
		return nil, err
	}
	c := &Catalog{dir: dir, poolSize: poolSize, log: l, indexFanout: indexFanout, fs: vfs.Or(fs),
		tables: map[string]*TableInfo{}, indexes: map[string]*Index{}}
	meta, err := c.openHeap("catalog.db", "catalog", metaSchema)
	if err != nil {
		return nil, err
	}
	c.meta = meta

	type idxDef struct{ name, table, column string }
	var idxDefs []idxDef
	it := meta.rows(nil)
	for {
		_, row, ok, err := it.Next()
		if err != nil {
			c.Close()
			return nil, err
		}
		if !ok {
			break
		}
		if table, column, ok := parseIndexDef(row[1].Str()); ok {
			idxDefs = append(idxDefs, idxDef{row[0].Str(), table, column})
			continue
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
	// Indexes are rebuilt from the (already recovered) heaps.
	for _, d := range idxDefs {
		ti, ok := c.tables[d.table]
		if !ok {
			c.Close()
			return nil, fmt.Errorf("execution: index %q on unknown table %q", d.name, d.table)
		}
		ix, err := c.openIndex(d.name, ti, d.column)
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("execution: rebuilding index %q: %w", d.name, err)
		}
		c.indexes[d.name] = ix
	}
	return c, nil
}

func (c *Catalog) openHeap(file, name string, s *Schema) (*TableInfo, error) {
	dm, err := storage.OpenDiskManagerFS(c.fs, filepath.Join(c.dir, file))
	if err != nil {
		return nil, err
	}
	dm.SetOnFail(c.ioFailed)
	bp := storage.NewBufferPool(dm, c.poolSize)
	heap, err := storage.OpenTableHeapLogged(bp, c.log, file)
	if err != nil {
		dm.Close()
		return nil, err
	}
	return &TableInfo{Name: name, Schema: s, Heap: heap, dm: dm, bp: bp}, nil
}

// SetOnIOFail sets the function told about a failed write or fsync of a
// heap file.
func (c *Catalog) SetOnIOFail(fn func(error)) { c.onIOFail.Store(&fn) }

func (c *Catalog) ioFailed(err error) {
	if fn := c.onIOFail.Load(); fn != nil && *fn != nil {
		(*fn)(err)
	}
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
	if _, ok := c.indexes[name]; ok {
		return nil, fmt.Errorf("execution: %q is already an index name", name)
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
	for _, ix := range c.indexes {
		n += ix.bp.NumPinnedPages()
	}
	return n
}

// Checkpoint writes every dirty heap page to disk and fsyncs the files, then
// runs truncate (which empties the write-ahead log) before any heap can
// change again. It holds the catalog lock and every table latch throughout:
// every heap change happens under one of them, so no change can be logged
// between a page's flush and the truncation (its record would be dropped
// while the page on disk lacks the change).
//
// Transactions may be active: under MVCC an uncommitted version needs no
// physical undo to stay invisible (its xmin is not committed in TXNLOG, and
// its xmax stamps are ignored), so losing the log records of in-flight
// transactions only leaves invisible garbage behind, never wrong answers.
// Index files are derived data and are not flushed.
func (c *Catalog) Checkpoint(truncate func() error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	all := make([]*TableInfo, 0, len(c.tables)+1)
	for _, ti := range c.tables {
		all = append(all, ti)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].Name < all[j].Name })
	if c.meta != nil {
		all = append(all, c.meta)
	}
	for _, ti := range all {
		ti.latch.Lock()
		defer ti.latch.Unlock()
	}
	for _, ti := range all {
		if err := ti.bp.FlushAll(); err != nil {
			return err
		}
		if err := ti.dm.Sync(); err != nil {
			return err
		}
	}
	return truncate()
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
		// Hold the table latch so no statement still running changes a
		// page while it is flushed (the pool forbids concurrent use here).
		ti.latch.Lock()
		if err := ti.bp.FlushAll(); err != nil && first == nil {
			first = err
		}
		if err := ti.dm.Sync(); err != nil && first == nil {
			first = err
		}
		if err := ti.dm.Close(); err != nil && first == nil {
			first = err
		}
		// Index files are rebuilt at the next open: close without flushing.
		for _, ix := range ti.indexes {
			ix.dm.Close()
		}
		ti.indexes = nil
		ti.latch.Unlock()
	}
	c.tables, c.meta, c.indexes = map[string]*TableInfo{}, nil, map[string]*Index{}
	return first
}
