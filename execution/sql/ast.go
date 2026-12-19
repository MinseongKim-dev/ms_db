// Package sql parses the MS_DB SQL subset into an AST. It knows nothing about
// tables or types beyond syntax; name resolution and type checking happen in
// the planner (package execution).
package sql

import (
	"fmt"
	"strings"
)

// Statement is one parsed SQL statement.
type Statement interface{ stmt() }

// ColumnDef is a column in CREATE TABLE. Type is normalised to INT or VARCHAR.
type ColumnDef struct {
	Name string
	Type string
}

// CreateTable is CREATE TABLE name (col type, ...).
type CreateTable struct {
	Name    string
	Columns []ColumnDef
}

// CreateIndex is CREATE INDEX name ON table (column).
type CreateIndex struct {
	Name   string
	Table  string
	Column string
}

// Insert is INSERT INTO table [(cols)] VALUES (...), (...).
type Insert struct {
	Table   string
	Columns []string // nil means all columns in table order
	Rows    [][]Expr
}

// TableRef names a table in FROM or JOIN; Alias defaults to Name.
type TableRef struct {
	Name  string
	Alias string
}

// Join is [INNER] JOIN table ON condition.
type Join struct {
	Table TableRef
	On    Expr
}

// SelectItem is one entry of the select list: * or an expression with an
// optional alias.
type SelectItem struct {
	Star  bool
	Expr  Expr
	Alias string
}

// OrderItem is one ORDER BY key.
type OrderItem struct {
	Expr Expr
	Desc bool
}

// Select is SELECT items FROM t [JOIN u ON ...] [WHERE] [GROUP BY]
// [ORDER BY] [AS OF csn].
type Select struct {
	Items   []SelectItem
	From    TableRef
	Join    *Join
	Where   Expr
	GroupBy []Expr
	OrderBy []OrderItem
	AsOf    *uint64 // AS OF <csn>: read the database as of that commit
}

// Assignment is one SET col = expr in UPDATE.
type Assignment struct {
	Column string
	Value  Expr
}

// Update is UPDATE table SET col = expr, ... [WHERE cond].
type Update struct {
	Table string
	Set   []Assignment
	Where Expr
}

// Delete is DELETE FROM table [WHERE cond].
type Delete struct {
	Table string
	Where Expr
}

// TxnControl is BEGIN, COMMIT or ROLLBACK.
type TxnControl uint8

const (
	TxnBegin TxnControl = iota + 1
	TxnCommit
	TxnRollback
)

// TxnStmt is a transaction control statement.
type TxnStmt struct{ Op TxnControl }

func (*Update) stmt()      {}
func (*Delete) stmt()      {}
func (*TxnStmt) stmt()     {}
func (*CreateTable) stmt() {}
func (*CreateIndex) stmt() {}
func (*Insert) stmt()      {}
func (*Select) stmt()      {}

// Expr is an expression node. String renders a canonical form, which the
// planner also uses to match GROUP BY expressions against the select list.
type Expr interface {
	fmt.Stringer
	expr()
}

// ColumnRef is [table.]name.
type ColumnRef struct {
	Table string
	Name  string
}

// IntLit is an integer literal (including a leading minus sign).
type IntLit struct{ V int64 }

// StrLit is a 'string' literal.
type StrLit struct{ V string }

// Binary is arithmetic (+ -), a comparison (= <> < <= > >=) or a logical
// AND/OR.
type Binary struct {
	Op   string
	L, R Expr
}

// FuncCall is an aggregate call: COUNT(*), COUNT(x), SUM(x), MIN(x), MAX(x).
type FuncCall struct {
	Name string // upper case
	Star bool
	Arg  Expr
}

func (*ColumnRef) expr() {}
func (*IntLit) expr()    {}
func (*StrLit) expr()    {}
func (*Binary) expr()    {}
func (*FuncCall) expr()  {}

func (c *ColumnRef) String() string {
	if c.Table == "" {
		return c.Name
	}
	return c.Table + "." + c.Name
}
func (l *IntLit) String() string { return fmt.Sprint(l.V) }
func (l *StrLit) String() string { return "'" + strings.ReplaceAll(l.V, "'", "''") + "'" }
func (b *Binary) String() string { return "(" + b.L.String() + " " + b.Op + " " + b.R.String() + ")" }
func (f *FuncCall) String() string {
	if f.Star {
		return f.Name + "(*)"
	}
	return f.Name + "(" + f.Arg.String() + ")"
}
