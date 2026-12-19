package execution

import (
	"fmt"

	"github.com/MinseongKim-dev/ms_db/execution/sql"
)

// planSelect turns a SELECT into an executor tree:
//
//	SeqScan|IndexScan [⋈ SeqScan] → Filter(WHERE) → [Aggregation] → [Sort] → Projection
//
// Sort runs before Projection so ORDER BY may use columns that are not
// selected.
func (db *DB) planSelect(s *sql.Select) (Executor, []string, error) {
	return db.planSelectRC(db.latestRC(), s)
}

// planSelectRC plans s to read the snapshot in rc.
func (db *DB) planSelectRC(rc *readCtx, s *sql.Select) (Executor, []string, error) {
	plan, err := db.planFrom(rc, s)
	if err != nil {
		return nil, nil, err
	}
	if s.Where != nil {
		pred, err := bindPredicate(s.Where, plan.Schema())
		if err != nil {
			return nil, nil, err
		}
		plan = NewFilter(plan, pred)
	}

	// ORDER BY may name a select-list alias; substitute its expression.
	orderBy := make([]sql.OrderItem, len(s.OrderBy))
	for i, o := range s.OrderBy {
		orderBy[i] = o
		if c, ok := o.Expr.(*sql.ColumnRef); ok && c.Table == "" {
			for _, it := range s.Items {
				if !it.Star && it.Alias == c.Name {
					orderBy[i].Expr = it.Expr
				}
			}
		}
	}

	// bind resolves select-list and ORDER BY expressions; aggregation
	// replaces it with one that reads the aggregation's output.
	in := plan.Schema()
	bind := func(e sql.Expr) (Expr, Type, error) { return bindExpr(e, in) }
	if needsAggregation(s, orderBy) {
		plan, bind, err = planAggregation(plan, s, orderBy)
		if err != nil {
			return nil, nil, err
		}
	}

	if len(orderBy) > 0 {
		keys := make([]SortKey, len(orderBy))
		for i, o := range orderBy {
			e, _, err := bind(o.Expr)
			if err != nil {
				return nil, nil, err
			}
			keys[i] = SortKey{Expr: e, Desc: o.Desc}
		}
		plan = NewSort(plan, keys)
	}

	var exprs []Expr
	var names []string
	for _, it := range s.Items {
		if it.Star {
			for i, c := range in.Columns {
				exprs, names = append(exprs, Col(i)), append(names, c.Name)
			}
			continue
		}
		e, _, err := bind(it.Expr)
		if err != nil {
			return nil, nil, err
		}
		exprs, names = append(exprs, e), append(names, itemName(it))
	}
	return NewProjection(plan, exprs, names), names, nil
}

func itemName(it sql.SelectItem) string {
	if it.Alias != "" {
		return it.Alias
	}
	if c, ok := it.Expr.(*sql.ColumnRef); ok {
		return c.Name
	}
	return it.Expr.String()
}

// planFrom plans the FROM table and the optional JOIN.
func (db *DB) planFrom(rc *readCtx, s *sql.Select) (Executor, error) {
	lt, err := db.cat.Table(s.From.Name)
	if err != nil {
		return nil, err
	}
	if s.Join == nil {
		// One table: WHERE may pick an index range (the Filter above still
		// checks every row).
		return newTxnScan(rc, lt, s.From.Alias, s.Where), nil
	}
	left := newTxnSeqScan(rc, lt, s.From.Alias)
	if s.Join.Table.Alias == s.From.Alias {
		return nil, fmt.Errorf("execution: table alias %q used twice; give one an alias", s.From.Alias)
	}
	rt, err := db.cat.Table(s.Join.Table.Name)
	if err != nil {
		return nil, err
	}
	right := newTxnSeqScan(rc, rt, s.Join.Table.Alias)

	if db.opts.Join != JoinNestedLoop {
		if lk, rk, ok := equiKeys(s.Join.On, left.Schema(), right.Schema()); ok {
			// Build the hash table on the smaller input: memory is
			// proportional to the build side, while the probe side streams.
			ln, err := lt.count(rc.visible)
			if err != nil {
				return nil, err
			}
			rn, err := rt.count(rc.visible)
			if err != nil {
				return nil, err
			}
			return NewHashJoin(left, right, lk, rk, ln < rn), nil
		}
	}
	pred, err := bindPredicate(s.Join.On, Concat(left.Schema(), right.Schema()))
	if err != nil {
		return nil, err
	}
	return NewNestedLoopJoin(left, right, pred, db.opts.BlockSize), nil
}

// equiKeys recognises ON a = b where one column belongs to each side and
// both have the same type, returning the key for each side.
func equiKeys(on sql.Expr, l, r *Schema) (Expr, Expr, bool) {
	b, ok := on.(*sql.Binary)
	if !ok || b.Op != "=" {
		return nil, nil, false
	}
	a, ok1 := b.L.(*sql.ColumnRef)
	c, ok2 := b.R.(*sql.ColumnRef)
	if !ok1 || !ok2 {
		return nil, nil, false
	}
	try := func(x, y *sql.ColumnRef) (Expr, Expr, bool) {
		li, err1 := l.Find(x.Table, x.Name)
		ri, err2 := r.Find(y.Table, y.Name)
		// The name must not also resolve on the other side, or the
		// unqualified reference would be ambiguous over the join output.
		_, other1 := r.Find(x.Table, x.Name)
		_, other2 := l.Find(y.Table, y.Name)
		if err1 != nil || err2 != nil || other1 == nil || other2 == nil ||
			l.Columns[li].Type != r.Columns[ri].Type {
			return nil, nil, false
		}
		return Col(li), Col(ri), true
	}
	if lk, rk, ok := try(a, c); ok {
		return lk, rk, true
	}
	return try(c, a)
}

// bindExpr resolves names against s and returns the bound expression and
// its static type (0 when unknown, e.g. a comparison result or NULL).
func bindExpr(e sql.Expr, s *Schema) (Expr, Type, error) {
	switch x := e.(type) {
	case *sql.ColumnRef:
		i, err := s.Find(x.Table, x.Name)
		if err != nil {
			return nil, 0, err
		}
		return Col(i), s.Columns[i].Type, nil
	case *sql.IntLit:
		return Const(IntValue(x.V)), TypeInt, nil
	case *sql.StrLit:
		return Const(StrValue(x.V)), TypeVarchar, nil
	case *sql.FuncCall:
		return nil, 0, fmt.Errorf("execution: aggregate %s is not allowed here", x)
	case *sql.Binary:
		l, lt, err := bindExpr(x.L, s)
		if err != nil {
			return nil, 0, err
		}
		r, rt, err := bindExpr(x.R, s)
		if err != nil {
			return nil, 0, err
		}
		return combine(x, l, lt, r, rt)
	}
	return nil, 0, fmt.Errorf("execution: unsupported expression %s", e)
}

// combine builds an arithmetic, comparison or logical node, rejecting comparisons whose
// operand types are known to differ.
func combine(x *sql.Binary, l Expr, lt Type, r Expr, rt Type) (Expr, Type, error) {
	switch x.Op {
	case "AND":
		return And(l, r), TypeInt, nil
	case "OR":
		return Or(l, r), TypeInt, nil
	case "+", "-":
		for _, t := range []Type{lt, rt} {
			if t != 0 && t != TypeInt {
				return nil, 0, fmt.Errorf("%w: %s applies %s to %s", ErrTypeMismatch, x, x.Op, t)
			}
		}
		if x.Op == "+" {
			return Add(l, r), TypeInt, nil
		}
		return Sub(l, r), TypeInt, nil
	}
	if lt != 0 && rt != 0 && lt != rt {
		return nil, 0, fmt.Errorf("%w: %s compares %s with %s", ErrTypeMismatch, x, lt, rt)
	}
	ops := map[string]CmpOp{"=": OpEq, "<>": OpNe, "<": OpLt, "<=": OpLe, ">": OpGt, ">=": OpGe}
	return Cmp(ops[x.Op], l, r), TypeInt, nil
}

func bindPredicate(e sql.Expr, s *Schema) (Expr, error) {
	p, _, err := bindExpr(e, s)
	return p, err
}

func hasAggregate(e sql.Expr) bool {
	switch x := e.(type) {
	case *sql.FuncCall:
		return true
	case *sql.Binary:
		return hasAggregate(x.L) || hasAggregate(x.R)
	}
	return false
}

func needsAggregation(s *sql.Select, orderBy []sql.OrderItem) bool {
	if len(s.GroupBy) > 0 {
		return true
	}
	for _, it := range s.Items {
		if !it.Star && hasAggregate(it.Expr) {
			return true
		}
	}
	for _, o := range orderBy {
		if hasAggregate(o.Expr) {
			return true
		}
	}
	return false
}

// planAggregation adds an Aggregation over plan and returns a binder for
// expressions evaluated on its output (group values, then aggregates).
// After grouping, a select-list or ORDER BY expression may use only group
// expressions, aggregates, literals and comparisons of those.
func planAggregation(plan Executor, s *sql.Select, orderBy []sql.OrderItem) (Executor, func(sql.Expr) (Expr, Type, error), error) {
	in := plan.Schema()
	for _, it := range s.Items {
		if it.Star {
			return nil, nil, fmt.Errorf("execution: SELECT * cannot be combined with GROUP BY or aggregates")
		}
	}

	// key identifies an expression after grouping. Column references key on
	// the column they resolve to, so GROUP BY name matches SELECT u.name.
	key := func(e sql.Expr) string {
		if c, ok := e.(*sql.ColumnRef); ok {
			if i, err := in.Find(c.Table, c.Name); err == nil {
				return fmt.Sprintf("#%d", i)
			}
		}
		return e.String()
	}
	slot := map[string]int{}
	types := map[string]Type{}

	var groupBy []Expr
	for _, g := range s.GroupBy {
		if hasAggregate(g) {
			return nil, nil, fmt.Errorf("execution: aggregate in GROUP BY")
		}
		e, t, err := bindExpr(g, in)
		if err != nil {
			return nil, nil, err
		}
		if _, dup := slot[key(g)]; !dup {
			slot[key(g)], types[key(g)] = len(groupBy), t
			groupBy = append(groupBy, e)
		}
	}

	var aggs []AggCall
	var collect func(e sql.Expr) error
	collect = func(e sql.Expr) error {
		switch x := e.(type) {
		case *sql.Binary:
			if err := collect(x.L); err != nil {
				return err
			}
			return collect(x.R)
		case *sql.FuncCall:
			k := x.String()
			if _, ok := slot[k]; ok {
				return nil
			}
			call := AggCall{Name: k}
			typ := TypeInt
			switch x.Name {
			case "COUNT":
				call.Func = AggCount
			case "SUM":
				call.Func = AggSum
			case "MIN":
				call.Func = AggMin
			case "MAX":
				call.Func = AggMax
			}
			if !x.Star {
				if hasAggregate(x.Arg) {
					return fmt.Errorf("execution: nested aggregate in %s", x)
				}
				arg, t, err := bindExpr(x.Arg, in)
				if err != nil {
					return err
				}
				if call.Func == AggSum && t != 0 && t != TypeInt {
					return fmt.Errorf("%w: SUM of %s", ErrTypeMismatch, t)
				}
				if call.Func == AggMin || call.Func == AggMax {
					typ = t
				}
				call.Arg = arg
			}
			slot[k], types[k] = len(s.GroupBy)+len(aggs), typ
			aggs = append(aggs, call)
		}
		return nil
	}
	for _, it := range s.Items {
		if err := collect(it.Expr); err != nil {
			return nil, nil, err
		}
	}
	for _, o := range orderBy {
		if err := collect(o.Expr); err != nil {
			return nil, nil, err
		}
	}
	// Aggregates were numbered assuming every GROUP BY entry got a slot;
	// renumber if duplicates were dropped.
	if d := len(s.GroupBy) - len(groupBy); d > 0 {
		for k, v := range slot {
			if v >= len(groupBy) {
				slot[k] = v - d
			}
		}
	}

	var bind func(e sql.Expr) (Expr, Type, error)
	bind = func(e sql.Expr) (Expr, Type, error) {
		if i, ok := slot[key(e)]; ok {
			return Col(i), types[key(e)], nil
		}
		switch x := e.(type) {
		case *sql.IntLit:
			return Const(IntValue(x.V)), TypeInt, nil
		case *sql.StrLit:
			return Const(StrValue(x.V)), TypeVarchar, nil
		case *sql.Binary:
			l, lt, err := bind(x.L)
			if err != nil {
				return nil, 0, err
			}
			r, rt, err := bind(x.R)
			if err != nil {
				return nil, 0, err
			}
			return combine(x, l, lt, r, rt)
		}
		if _, _, err := bindExpr(e, in); err != nil {
			return nil, 0, err // unknown column: report that first
		}
		return nil, 0, fmt.Errorf("execution: %s must appear in GROUP BY or inside an aggregate", e)
	}
	return NewAggregation(plan, groupBy, aggs), bind, nil
}
