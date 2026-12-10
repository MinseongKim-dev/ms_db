// Package execution turns SQL into Volcano-style iterator trees over
// storage.TableHeap and runs them: catalog, tuple encoding, expressions,
// executors, planner and the DB entry point.
package execution

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/MinseongKim-dev/ms_db/storage"
)

// Type is a column type.
type Type uint8

const (
	TypeInt     Type = 1 // int64
	TypeVarchar Type = 2 // UTF-8 string
)

func (t Type) String() string {
	switch t {
	case TypeInt:
		return "INT"
	case TypeVarchar:
		return "VARCHAR"
	}
	return fmt.Sprintf("Type(%d)", uint8(t))
}

// Value is a single SQL value: an INT, a VARCHAR, or NULL (typ == 0).
type Value struct {
	typ Type
	i   int64
	s   string
}

func IntValue(v int64) Value  { return Value{typ: TypeInt, i: v} }
func StrValue(v string) Value { return Value{typ: TypeVarchar, s: v} }
func Null() Value             { return Value{} }

func (v Value) IsNull() bool { return v.typ == 0 }

// Type returns the value's type, or 0 for NULL.
func (v Value) Type() Type  { return v.typ }
func (v Value) Int() int64  { return v.i }
func (v Value) Str() string { return v.s }

// Equal reports whether two values are identical (NULL equals NULL here;
// SQL comparison semantics live in Compare and the expression evaluator).
func (v Value) Equal(o Value) bool { return v == o }

func (v Value) String() string {
	switch v.typ {
	case TypeInt:
		return strconv.FormatInt(v.i, 10)
	case TypeVarchar:
		return v.s
	}
	return "NULL"
}

// hashKey is a map key that never collides across types.
func (v Value) hashKey() string {
	switch v.typ {
	case TypeInt:
		return "i" + strconv.FormatInt(v.i, 10)
	case TypeVarchar:
		return "s" + v.s
	}
	return "n"
}

var ErrTypeMismatch = errors.New("execution: type mismatch")

// Compare orders two non-NULL values of the same type.
func Compare(a, b Value) (int, error) {
	if a.IsNull() || b.IsNull() {
		return 0, fmt.Errorf("execution: cannot compare NULL")
	}
	if a.typ != b.typ {
		return 0, fmt.Errorf("%w: %s vs %s", ErrTypeMismatch, a.typ, b.typ)
	}
	if a.typ == TypeInt {
		switch {
		case a.i < b.i:
			return -1, nil
		case a.i > b.i:
			return 1, nil
		}
		return 0, nil
	}
	return strings.Compare(a.s, b.s), nil
}

// Column describes one output column. Table is the table name or alias it
// came from ("" for computed columns) and is used to resolve t.col.
type Column struct {
	Name  string
	Table string
	Type  Type
}

// Schema is an ordered list of columns.
type Schema struct {
	Columns []Column
}

func NewSchema(cols ...Column) *Schema { return &Schema{Columns: cols} }

func (s *Schema) Len() int { return len(s.Columns) }

// Find resolves [table.]name to a column index. An unqualified name that
// matches columns of more than one table is ambiguous.
func (s *Schema) Find(table, name string) (int, error) {
	found := -1
	for i, c := range s.Columns {
		if c.Name != name || (table != "" && c.Table != table) {
			continue
		}
		if found >= 0 {
			return 0, fmt.Errorf("execution: column %q is ambiguous", name)
		}
		found = i
	}
	if found < 0 {
		if table != "" {
			name = table + "." + name
		}
		return 0, fmt.Errorf("execution: unknown column %q", name)
	}
	return found, nil
}

// Concat returns the schema of a join output: left columns, then right.
func Concat(l, r *Schema) *Schema {
	cols := append(append([]Column(nil), l.Columns...), r.Columns...)
	return &Schema{Columns: cols}
}

// Tuple is one row; values follow the schema's column order.
type Tuple []Value

// Tuple encoding, per value: one tag byte (0 NULL, 1 INT, 2 VARCHAR), then
// 8 bytes little-endian for INT or a uint16 length plus bytes for VARCHAR.

// EncodeTuple serialises t, checking it against s.
func EncodeTuple(s *Schema, t Tuple) ([]byte, error) {
	if len(t) != s.Len() {
		return nil, fmt.Errorf("execution: tuple has %d values, schema has %d columns", len(t), s.Len())
	}
	var buf []byte
	for i, v := range t {
		if v.IsNull() {
			buf = append(buf, 0)
			continue
		}
		if v.typ != s.Columns[i].Type {
			return nil, fmt.Errorf("%w: column %q is %s, got %s", ErrTypeMismatch, s.Columns[i].Name, s.Columns[i].Type, v.typ)
		}
		buf = append(buf, byte(v.typ))
		switch v.typ {
		case TypeInt:
			buf = binary.LittleEndian.AppendUint64(buf, uint64(v.i))
		case TypeVarchar:
			if len(v.s) > storage.MaxHeapTupleSize {
				return nil, fmt.Errorf("%w: VARCHAR of %d bytes", storage.ErrTupleTooLarge, len(v.s))
			}
			buf = binary.LittleEndian.AppendUint16(buf, uint16(len(v.s)))
			buf = append(buf, v.s...)
		}
	}
	if len(buf) > storage.MaxHeapTupleSize {
		return nil, fmt.Errorf("%w: encoded tuple is %d bytes", storage.ErrTupleTooLarge, len(buf))
	}
	return buf, nil
}

var errCorruptTuple = errors.New("execution: corrupt tuple bytes")

// DecodeTuple parses bytes written by EncodeTuple with the same schema.
func DecodeTuple(s *Schema, b []byte) (Tuple, error) {
	t := make(Tuple, s.Len())
	for i := range t {
		if len(b) < 1 {
			return nil, errCorruptTuple
		}
		tag := Type(b[0])
		b = b[1:]
		switch {
		case tag == 0:
			continue
		case tag != s.Columns[i].Type:
			return nil, fmt.Errorf("%w: column %d tagged %d", errCorruptTuple, i, tag)
		case tag == TypeInt:
			if len(b) < 8 {
				return nil, errCorruptTuple
			}
			t[i] = IntValue(int64(binary.LittleEndian.Uint64(b)))
			b = b[8:]
		case tag == TypeVarchar:
			if len(b) < 2 {
				return nil, errCorruptTuple
			}
			n := int(binary.LittleEndian.Uint16(b))
			if len(b) < 2+n {
				return nil, errCorruptTuple
			}
			t[i] = StrValue(string(b[2 : 2+n]))
			b = b[2+n:]
		}
	}
	if len(b) != 0 {
		return nil, fmt.Errorf("%w: %d trailing bytes", errCorruptTuple, len(b))
	}
	return t, nil
}
