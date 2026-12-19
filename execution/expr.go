package execution

import "fmt"

// Expr is a bound expression: column references are already resolved to
// indexes in the input tuple.
type Expr interface {
	Eval(t Tuple) (Value, error)
}

// CmpOp is a comparison operator.
type CmpOp uint8

const (
	OpEq CmpOp = iota
	OpNe
	OpLt
	OpLe
	OpGt
	OpGe
)

type colExpr struct{ idx int }
type constExpr struct{ v Value }
type cmpExpr struct {
	op   CmpOp
	l, r Expr
}
type logicExpr struct {
	and  bool
	l, r Expr
}

// Col reads column idx of the input tuple.
func Col(idx int) Expr { return colExpr{idx} }

// Const is a literal.
func Const(v Value) Expr { return constExpr{v} }

// Cmp compares two expressions. Comparing with NULL yields NULL.
func Cmp(op CmpOp, l, r Expr) Expr { return cmpExpr{op, l, r} }

// And and Or use SQL three-valued logic.
func And(l, r Expr) Expr { return logicExpr{true, l, r} }
func Or(l, r Expr) Expr  { return logicExpr{false, l, r} }

func (e colExpr) Eval(t Tuple) (Value, error) {
	if e.idx < 0 || e.idx >= len(t) {
		return Value{}, fmt.Errorf("execution: column index %d out of range for %d-column tuple", e.idx, len(t))
	}
	return t[e.idx], nil
}

func (e constExpr) Eval(Tuple) (Value, error) { return e.v, nil }

func boolValue(b bool) Value {
	if b {
		return IntValue(1)
	}
	return IntValue(0)
}

func (e cmpExpr) Eval(t Tuple) (Value, error) {
	l, err := e.l.Eval(t)
	if err != nil {
		return Value{}, err
	}
	r, err := e.r.Eval(t)
	if err != nil {
		return Value{}, err
	}
	if l.IsNull() || r.IsNull() {
		return Null(), nil
	}
	c, err := Compare(l, r)
	if err != nil {
		return Value{}, err
	}
	switch e.op {
	case OpEq:
		return boolValue(c == 0), nil
	case OpNe:
		return boolValue(c != 0), nil
	case OpLt:
		return boolValue(c < 0), nil
	case OpLe:
		return boolValue(c <= 0), nil
	case OpGt:
		return boolValue(c > 0), nil
	}
	return boolValue(c >= 0), nil
}

// truth maps a predicate value to true/false/unknown (NULL).
func truth(v Value) (b, known bool, err error) {
	if v.IsNull() {
		return false, false, nil
	}
	if v.Type() != TypeInt {
		return false, false, fmt.Errorf("%w: predicate is %s, not boolean", ErrTypeMismatch, v.Type())
	}
	return v.Int() != 0, true, nil
}

func (e logicExpr) Eval(t Tuple) (Value, error) {
	lv, err := e.l.Eval(t)
	if err != nil {
		return Value{}, err
	}
	l, lk, err := truth(lv)
	if err != nil {
		return Value{}, err
	}
	// Short-circuit only when the left side alone decides the result.
	if lk && l != e.and {
		return boolValue(l), nil
	}
	rv, err := e.r.Eval(t)
	if err != nil {
		return Value{}, err
	}
	r, rk, err := truth(rv)
	if err != nil {
		return Value{}, err
	}
	if rk && r != e.and {
		return boolValue(r), nil
	}
	if lk && rk {
		return boolValue(e.and), nil // both equal e.and
	}
	return Null(), nil
}

// matches evaluates a predicate; NULL counts as false, as in WHERE and ON.
func matches(pred Expr, t Tuple) (bool, error) {
	v, err := pred.Eval(t)
	if err != nil {
		return false, err
	}
	b, known, err := truth(v)
	return b && known, err
}

type arithExpr struct {
	sub  bool
	l, r Expr
}

// Add and Sub are INT arithmetic; NULL in, NULL out. Overflow wraps.
func Add(l, r Expr) Expr { return arithExpr{false, l, r} }
func Sub(l, r Expr) Expr { return arithExpr{true, l, r} }

func (e arithExpr) Eval(t Tuple) (Value, error) {
	l, err := e.l.Eval(t)
	if err != nil {
		return Value{}, err
	}
	r, err := e.r.Eval(t)
	if err != nil {
		return Value{}, err
	}
	if l.IsNull() || r.IsNull() {
		return Null(), nil
	}
	if l.Type() != TypeInt || r.Type() != TypeInt {
		return Value{}, fmt.Errorf("%w: arithmetic on %s and %s", ErrTypeMismatch, l.Type(), r.Type())
	}
	if e.sub {
		return IntValue(l.Int() - r.Int()), nil
	}
	return IntValue(l.Int() + r.Int()), nil
}
