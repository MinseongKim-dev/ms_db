package execution

import (
	"fmt"
	"sort"

	"github.com/MinseongKim-dev/ms_db/execution/sql"
)

// Executor is a Volcano-style iterator. Init (re)starts it from the
// beginning and may be called any number of times; Next returns the next row
// or ok=false when exhausted.
//
// Executors never hold a buffer-pool pin between calls (SeqScan relies on
// storage.TableIterator for that), so abandoning a plan midway leaks no
// frame, and readers take no locks (MVCC), so there is nothing else to
// release.
type Executor interface {
	Schema() *Schema
	Init() error
	Next() (t Tuple, ok bool, err error)
}

// Collect runs e from the start and returns every row.
func Collect(e Executor) ([]Tuple, error) {
	if err := e.Init(); err != nil {
		return nil, err
	}
	var rows []Tuple
	for {
		t, ok, err := e.Next()
		if err != nil {
			return nil, err
		}
		if !ok {
			return rows, nil
		}
		rows = append(rows, t)
	}
}

// ---- SeqScan ----

type seqScan struct {
	table  *TableInfo
	schema *Schema
	rc     *readCtx // nil: frozen rows only (executor tests)
	it     rowSource
	// where, if set, lets Init read through an index instead of the whole
	// heap (an index scan). The caller still filters every row with it.
	where sql.Expr
	alias string
}

// NewSeqScan scans the frozen (non-transactional) rows of table; alias
// qualifies its columns. The planner uses newTxnSeqScan.
func NewSeqScan(table *TableInfo, alias string) Executor {
	return newTxnSeqScan(nil, table, alias)
}

// newTxnSeqScan scans the versions visible in rc's snapshot. In Init it
// records a table-level SSI read, so a concurrent writer of any row of the
// table, including an insert (a phantom), forms a rw-dependency.
func newTxnSeqScan(rc *readCtx, table *TableInfo, alias string) Executor {
	cols := append([]Column(nil), table.Schema.Columns...)
	for i := range cols {
		cols[i].Table = alias
	}
	return &seqScan{table: table, schema: NewSchema(cols...), rc: rc, alias: alias}
}

// newTxnScan is newTxnSeqScan that may use an index matching where. It
// records the same table-level SSI read: the index only narrows which
// versions are fetched.
func newTxnScan(rc *readCtx, table *TableInfo, alias string, where sql.Expr) Executor {
	s := newTxnSeqScan(rc, table, alias).(*seqScan)
	s.where = where
	return s
}

// AccessPath describes how a scan reads its table, for EXPLAIN-style tests
// and observers: "seq" or "index <name> [lo, hi]".
func (s *seqScan) AccessPath() string {
	if r, ok := chooseIndex(s.table, s.alias, s.where); ok {
		return fmt.Sprintf("index %s [%d, %d]", r.ix.Name, r.lo, r.hi)
	}
	return "seq"
}

func (s *seqScan) Schema() *Schema { return s.schema }
func (s *seqScan) Init() error {
	var vis visibility
	if s.rc != nil {
		if err := s.rc.onRead(s.table.Name); err != nil {
			return err
		}
		vis = s.rc.visible
	}
	it, err := s.table.source(vis, s.alias, s.where)
	s.it = it
	return err
}
func (s *seqScan) Next() (Tuple, bool, error) {
	if s.it == nil {
		return nil, false, fmt.Errorf("execution: Next before Init")
	}
	_, t, ok, err := s.it.Next()
	return t, ok, err
}

// ---- Filter ----

type filter struct {
	child Executor
	pred  Expr
}

// NewFilter passes through rows for which pred is true (not false or NULL).
func NewFilter(child Executor, pred Expr) Executor { return &filter{child, pred} }

func (f *filter) Schema() *Schema { return f.child.Schema() }
func (f *filter) Init() error     { return f.child.Init() }
func (f *filter) Next() (Tuple, bool, error) {
	for {
		t, ok, err := f.child.Next()
		if err != nil || !ok {
			return nil, false, err
		}
		if m, err := matches(f.pred, t); err != nil || m {
			return t, err == nil, err
		}
	}
}

// ---- Projection ----

type projection struct {
	child  Executor
	exprs  []Expr
	schema *Schema
}

// NewProjection computes exprs for each row. Output column i is named
// names[i]; its type is taken from the first non-NULL value, or from the
// input column when exprs[i] is a plain column reference.
func NewProjection(child Executor, exprs []Expr, names []string) Executor {
	cols := make([]Column, len(exprs))
	in := child.Schema()
	for i, e := range exprs {
		cols[i] = Column{Name: names[i]}
		if c, ok := e.(colExpr); ok && c.idx < in.Len() {
			cols[i].Type, cols[i].Table = in.Columns[c.idx].Type, in.Columns[c.idx].Table
		}
	}
	return &projection{child: child, exprs: exprs, schema: NewSchema(cols...)}
}

func (p *projection) Schema() *Schema { return p.schema }
func (p *projection) Init() error     { return p.child.Init() }
func (p *projection) Next() (Tuple, bool, error) {
	t, ok, err := p.child.Next()
	if err != nil || !ok {
		return nil, false, err
	}
	out := make(Tuple, len(p.exprs))
	for i, e := range p.exprs {
		if out[i], err = e.Eval(t); err != nil {
			return nil, false, err
		}
	}
	return out, true, nil
}

func concat(l, r Tuple) Tuple {
	out := make(Tuple, 0, len(l)+len(r))
	return append(append(out, l...), r...)
}

// ---- Block nested loop join ----

type nestedLoopJoin struct {
	left, right Executor
	pred        Expr
	blockSize   int
	schema      *Schema

	block    []Tuple // current block of left rows
	leftDone bool
	rightRow Tuple // current right row, nil when a new one is needed
	blockIdx int   // next left row in block to pair with rightRow
}

// NewNestedLoopJoin joins by loading blockSize left rows at a time and
// scanning the whole right input once per block, emitting left++right rows
// for which pred (evaluated on the concatenated row) is true. Any predicate
// works, but the right input is re-Init-ed ceil(|left|/blockSize) times.
func NewNestedLoopJoin(left, right Executor, pred Expr, blockSize int) Executor {
	if blockSize < 1 {
		blockSize = 1
	}
	return &nestedLoopJoin{left: left, right: right, pred: pred, blockSize: blockSize,
		schema: Concat(left.Schema(), right.Schema())}
}

func (j *nestedLoopJoin) Schema() *Schema { return j.schema }

func (j *nestedLoopJoin) Init() error {
	if err := j.left.Init(); err != nil {
		return err
	}
	j.leftDone = false
	return j.loadBlock()
}

// loadBlock reads the next block of left rows and restarts the right input.
func (j *nestedLoopJoin) loadBlock() error {
	j.block = j.block[:0]
	for !j.leftDone && len(j.block) < j.blockSize {
		t, ok, err := j.left.Next()
		if err != nil {
			return err
		}
		if !ok {
			j.leftDone = true
			break
		}
		j.block = append(j.block, t)
	}
	j.rightRow, j.blockIdx = nil, 0
	if len(j.block) == 0 {
		return nil
	}
	return j.right.Init()
}

func (j *nestedLoopJoin) Next() (Tuple, bool, error) {
	for len(j.block) > 0 {
		if j.rightRow == nil {
			r, ok, err := j.right.Next()
			if err != nil {
				return nil, false, err
			}
			if !ok {
				if err := j.loadBlock(); err != nil {
					return nil, false, err
				}
				continue
			}
			j.rightRow, j.blockIdx = r, 0
		}
		for j.blockIdx < len(j.block) {
			out := concat(j.block[j.blockIdx], j.rightRow)
			j.blockIdx++
			m, err := matches(j.pred, out)
			if err != nil {
				return nil, false, err
			}
			if m {
				return out, true, nil
			}
		}
		j.rightRow = nil
	}
	return nil, false, nil
}

// ---- Hash join ----

type hashJoin struct {
	left, right       Executor
	leftKey, rightKey Expr
	buildLeft         bool
	schema            *Schema

	table    map[string][]Tuple // build side rows by key
	probeRow Tuple
	matches  []Tuple // build rows still to pair with probeRow
}

// NewHashJoin is an equi-join on leftKey (evaluated on left rows) =
// rightKey (on right rows). It builds an in-memory hash table from one side
// (the left if buildLeft, else the right) and streams the other. NULL keys
// never match. Output rows are always left++right regardless of build side,
// and every pair of rows with equal keys is emitted, so duplicates on both
// sides yield all combinations.
func NewHashJoin(left, right Executor, leftKey, rightKey Expr, buildLeft bool) Executor {
	return &hashJoin{left: left, right: right, leftKey: leftKey, rightKey: rightKey,
		buildLeft: buildLeft, schema: Concat(left.Schema(), right.Schema())}
}

func (j *hashJoin) Schema() *Schema { return j.schema }

func (j *hashJoin) sides() (build, probe Executor, buildKey, probeKey Expr) {
	if j.buildLeft {
		return j.left, j.right, j.leftKey, j.rightKey
	}
	return j.right, j.left, j.rightKey, j.leftKey
}

func (j *hashJoin) Init() error {
	build, probe, buildKey, _ := j.sides()
	if err := build.Init(); err != nil {
		return err
	}
	j.table = map[string][]Tuple{}
	for {
		t, ok, err := build.Next()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		k, err := buildKey.Eval(t)
		if err != nil {
			return err
		}
		if k.IsNull() {
			continue
		}
		j.table[k.hashKey()] = append(j.table[k.hashKey()], t)
	}
	j.probeRow, j.matches = nil, nil
	return probe.Init()
}

func (j *hashJoin) Next() (Tuple, bool, error) {
	_, probe, _, probeKey := j.sides()
	for len(j.matches) == 0 {
		t, ok, err := probe.Next()
		if err != nil || !ok {
			return nil, false, err
		}
		k, err := probeKey.Eval(t)
		if err != nil {
			return nil, false, err
		}
		if k.IsNull() {
			continue
		}
		j.probeRow, j.matches = t, j.table[k.hashKey()]
	}
	b := j.matches[0]
	j.matches = j.matches[1:]
	if j.buildLeft {
		return concat(b, j.probeRow), true, nil
	}
	return concat(j.probeRow, b), true, nil
}

// ---- Aggregation ----

// AggFunc is an aggregate function.
type AggFunc uint8

const (
	AggCount AggFunc = iota // COUNT(*) when Arg is nil, else COUNT(arg)
	AggSum
	AggMin
	AggMax
)

// AggCall is one aggregate in an Aggregation. Arg is nil only for COUNT(*).
type AggCall struct {
	Func AggFunc
	Arg  Expr
	Name string // output column name
}

type aggState struct {
	group Tuple
	vals  []Value // running result per aggregate; NULL until a value is seen
	count []int64
}

type aggregation struct {
	child   Executor
	groupBy []Expr
	aggs    []AggCall
	schema  *Schema

	out []Tuple
	pos int
}

// NewAggregation groups child rows by groupBy (NULL is its own group) and
// emits one row per group: the group values, then each aggregate. COUNT
// ignores NULL arguments and is 0 for no rows; SUM/MIN/MAX of no non-NULL
// values is NULL. With no groupBy it emits exactly one row, even for an
// empty input. Groups come out in first-seen order.
func NewAggregation(child Executor, groupBy []Expr, aggs []AggCall) Executor {
	var cols []Column
	in := child.Schema()
	for _, g := range groupBy {
		col := Column{}
		if c, ok := g.(colExpr); ok && c.idx < in.Len() {
			col = in.Columns[c.idx]
		}
		cols = append(cols, col)
	}
	for _, a := range aggs {
		col := Column{Name: a.Name, Type: TypeInt}
		if a.Func == AggMin || a.Func == AggMax {
			col.Type = 0
			if c, ok := a.Arg.(colExpr); ok && c.idx < in.Len() {
				col.Type = in.Columns[c.idx].Type
			}
		}
		cols = append(cols, col)
	}
	return &aggregation{child: child, groupBy: groupBy, aggs: aggs, schema: NewSchema(cols...)}
}

func (a *aggregation) Schema() *Schema { return a.schema }

func (a *aggregation) Init() error {
	if err := a.child.Init(); err != nil {
		return err
	}
	groups := map[string]*aggState{}
	var order []*aggState
	newState := func(g Tuple) *aggState {
		return &aggState{group: g, vals: make([]Value, len(a.aggs)), count: make([]int64, len(a.aggs))}
	}
	if len(a.groupBy) == 0 {
		st := newState(nil)
		groups[""] = st
		order = append(order, st)
	}
	for {
		t, ok, err := a.child.Next()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		g := make(Tuple, len(a.groupBy))
		key := ""
		for i, e := range a.groupBy {
			if g[i], err = e.Eval(t); err != nil {
				return err
			}
			key += g[i].hashKey() + "\x00"
		}
		st, ok := groups[key]
		if !ok {
			st = newState(g)
			groups[key] = st
			order = append(order, st)
		}
		if err := a.accumulate(st, t); err != nil {
			return err
		}
	}
	a.out, a.pos = a.out[:0], 0
	for _, st := range order {
		row := append(Tuple(nil), st.group...)
		for i, ag := range a.aggs {
			if ag.Func == AggCount {
				row = append(row, IntValue(st.count[i]))
			} else {
				row = append(row, st.vals[i])
			}
		}
		a.out = append(a.out, row)
	}
	return nil
}

func (a *aggregation) accumulate(st *aggState, t Tuple) error {
	for i, ag := range a.aggs {
		if ag.Arg == nil {
			st.count[i]++
			continue
		}
		v, err := ag.Arg.Eval(t)
		if err != nil {
			return err
		}
		if v.IsNull() {
			continue
		}
		st.count[i]++
		cur := st.vals[i]
		switch ag.Func {
		case AggSum:
			if v.Type() != TypeInt {
				return fmt.Errorf("%w: SUM of %s", ErrTypeMismatch, v.Type())
			}
			st.vals[i] = IntValue(cur.Int() + v.Int())
		case AggMin, AggMax:
			if cur.IsNull() {
				st.vals[i] = v
				continue
			}
			c, err := Compare(v, cur)
			if err != nil {
				return err
			}
			if (ag.Func == AggMin && c < 0) || (ag.Func == AggMax && c > 0) {
				st.vals[i] = v
			}
		}
	}
	return nil
}

func (a *aggregation) Next() (Tuple, bool, error) {
	if a.pos >= len(a.out) {
		return nil, false, nil
	}
	a.pos++
	return a.out[a.pos-1], true, nil
}

// ---- Sort ----

// SortKey is one ORDER BY key.
type SortKey struct {
	Expr Expr
	Desc bool
}

type sortExec struct {
	child Executor
	keys  []SortKey
	rows  []Tuple
	pos   int
}

// NewSort materialises its input and sorts it by keys (stable). NULL sorts
// before every value ascending, and therefore last descending.
func NewSort(child Executor, keys []SortKey) Executor { return &sortExec{child: child, keys: keys} }

func (s *sortExec) Schema() *Schema { return s.child.Schema() }

func (s *sortExec) Init() error {
	rows, err := Collect(s.child)
	if err != nil {
		return err
	}
	type keyed struct {
		row  Tuple
		keys []Value
	}
	ks := make([]keyed, len(rows))
	for i, r := range rows {
		ks[i].row = r
		for _, k := range s.keys {
			v, err := k.Expr.Eval(r)
			if err != nil {
				return err
			}
			ks[i].keys = append(ks[i].keys, v)
		}
	}
	var cmpErr error
	sort.SliceStable(ks, func(i, j int) bool {
		for n, k := range s.keys {
			a, b := ks[i].keys[n], ks[j].keys[n]
			var c int
			switch {
			case a.IsNull() && b.IsNull():
				c = 0
			case a.IsNull():
				c = -1
			case b.IsNull():
				c = 1
			default:
				var err error
				if c, err = Compare(a, b); err != nil && cmpErr == nil {
					cmpErr = err
				}
			}
			if k.Desc {
				c = -c
			}
			if c != 0 {
				return c < 0
			}
		}
		return false
	})
	if cmpErr != nil {
		return cmpErr
	}
	s.rows, s.pos = s.rows[:0], 0
	for _, k := range ks {
		s.rows = append(s.rows, k.row)
	}
	return nil
}

func (s *sortExec) Next() (Tuple, bool, error) {
	if s.pos >= len(s.rows) {
		return nil, false, nil
	}
	s.pos++
	return s.rows[s.pos-1], true, nil
}
