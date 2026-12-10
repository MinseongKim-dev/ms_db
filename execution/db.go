package execution

import (
	"fmt"

	"github.com/MinseongKim-dev/ms_db/execution/sql"
)

// JoinAlgorithm selects how the planner executes an equi-join.
type JoinAlgorithm uint8

const (
	// JoinAuto uses a hash join for a single equality between one column of
	// each table, building on the smaller table, and a block nested loop
	// join for any other ON condition.
	JoinAuto JoinAlgorithm = iota
	JoinNestedLoop
	JoinHash // like JoinAuto; falls back to nested loop for non-equi ON
)

// Options configures a DB. Zero values pick defaults.
type Options struct {
	PoolSize  int           // frames per table file (default 64)
	Join      JoinAlgorithm // default JoinAuto
	BlockSize int           // left rows per nested-loop block (default 128)
}

// Result is the outcome of one statement.
type Result struct {
	Columns      []string // SELECT only
	Rows         []Tuple  // SELECT only
	RowsAffected int      // INSERT only
}

// DB runs SQL statements against a catalog in a directory. Not safe for
// concurrent use (transactions are Phase 3).
type DB struct {
	cat  *Catalog
	opts Options
}

// Open opens or creates the database in dir.
func Open(dir string, opts *Options) (*DB, error) {
	o := Options{PoolSize: 64, BlockSize: 128}
	if opts != nil {
		o.Join = opts.Join
		if opts.PoolSize > 0 {
			o.PoolSize = opts.PoolSize
		}
		if opts.BlockSize > 0 {
			o.BlockSize = opts.BlockSize
		}
	}
	cat, err := OpenCatalog(dir, o.PoolSize)
	if err != nil {
		return nil, err
	}
	return &DB{cat: cat, opts: o}, nil
}

// Close flushes and closes every table.
func (db *DB) Close() error { return db.cat.Close() }

// PinnedPages reports pinned pages across all tables; zero between queries.
func (db *DB) PinnedPages() int { return db.cat.PinnedPages() }

// Catalog exposes the catalog for tools such as the Studio.
func (db *DB) Catalog() *Catalog { return db.cat }

// Exec parses, plans and runs one statement.
func (db *DB) Exec(query string) (*Result, error) {
	st, err := sql.Parse(query)
	if err != nil {
		return nil, err
	}
	switch s := st.(type) {
	case *sql.CreateTable:
		return db.createTable(s)
	case *sql.Insert:
		return db.insert(s)
	case *sql.Select:
		plan, names, err := db.planSelect(s)
		if err != nil {
			return nil, err
		}
		rows, err := Collect(plan)
		if err != nil {
			return nil, err
		}
		return &Result{Columns: names, Rows: rows}, nil
	}
	return nil, fmt.Errorf("execution: unsupported statement %T", st)
}

func (db *DB) createTable(s *sql.CreateTable) (*Result, error) {
	cols := make([]Column, len(s.Columns))
	for i, c := range s.Columns {
		cols[i] = Column{Name: c.Name, Type: TypeInt}
		if c.Type == "VARCHAR" {
			cols[i].Type = TypeVarchar
		}
	}
	if _, err := db.cat.CreateTable(s.Name, cols); err != nil {
		return nil, err
	}
	return &Result{}, nil
}

// insert validates and encodes every row before writing any, so a bad row
// leaves the table untouched.
func (db *DB) insert(s *sql.Insert) (*Result, error) {
	ti, err := db.cat.Table(s.Table)
	if err != nil {
		return nil, err
	}
	// pos[i] is the table column that the i-th listed value goes to.
	pos := make([]int, 0, ti.Schema.Len())
	if s.Columns == nil {
		for i := range ti.Schema.Columns {
			pos = append(pos, i)
		}
	} else {
		seen := map[int]bool{}
		for _, name := range s.Columns {
			i, err := ti.Schema.Find("", name)
			if err != nil {
				return nil, err
			}
			if seen[i] {
				return nil, fmt.Errorf("execution: column %q listed twice", name)
			}
			seen[i] = true
			pos = append(pos, i)
		}
	}

	encoded := make([][]byte, 0, len(s.Rows))
	for n, row := range s.Rows {
		if len(row) != len(pos) {
			return nil, fmt.Errorf("execution: row %d has %d values, want %d", n+1, len(row), len(pos))
		}
		t := make(Tuple, ti.Schema.Len()) // unlisted columns stay NULL
		for i, e := range row {
			switch lit := e.(type) {
			case *sql.IntLit:
				t[pos[i]] = IntValue(lit.V)
			case *sql.StrLit:
				t[pos[i]] = StrValue(lit.V)
			default:
				return nil, fmt.Errorf("execution: VALUES accepts only literals, got %s", e)
			}
		}
		b, err := EncodeTuple(ti.Schema, t)
		if err != nil {
			return nil, fmt.Errorf("execution: row %d: %w", n+1, err)
		}
		encoded = append(encoded, b)
	}
	for _, b := range encoded {
		if _, err := ti.Heap.Insert(b); err != nil {
			return nil, err
		}
	}
	return &Result{RowsAffected: len(encoded)}, nil
}
