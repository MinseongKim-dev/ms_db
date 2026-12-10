package sql

import (
	"testing"
)

func mustParse(t *testing.T, src string) Statement {
	t.Helper()
	st, err := Parse(src)
	if err != nil {
		t.Fatalf("Parse(%q): %v", src, err)
	}
	return st
}

func TestParseCreateTable(t *testing.T) {
	st := mustParse(t, "CREATE TABLE Users (id INT, name VARCHAR(32), bio text);")
	ct, ok := st.(*CreateTable)
	if !ok {
		t.Fatalf("got %T, want *CreateTable", st)
	}
	if ct.Name != "users" || len(ct.Columns) != 3 {
		t.Fatalf("got %+v", ct)
	}
	want := []ColumnDef{{"id", "INT"}, {"name", "VARCHAR"}, {"bio", "VARCHAR"}}
	for i, c := range ct.Columns {
		if c != want[i] {
			t.Fatalf("column %d = %+v, want %+v", i, c, want[i])
		}
	}
}

func TestParseInsert(t *testing.T) {
	st := mustParse(t, "insert into t (b, a) values ('it''s', -5), ('x', 7)")
	ins := st.(*Insert)
	if ins.Table != "t" || len(ins.Columns) != 2 || ins.Columns[0] != "b" || len(ins.Rows) != 2 {
		t.Fatalf("got %+v", ins)
	}
	if s := ins.Rows[0][0].(*StrLit).V; s != "it's" {
		t.Fatalf("escaped string = %q", s)
	}
	if v := ins.Rows[0][1].(*IntLit).V; v != -5 {
		t.Fatalf("negative literal = %d", v)
	}
}

func TestParseSelect(t *testing.T) {
	st := mustParse(t, `SELECT u.name, COUNT(*), SUM(o.amount) AS total
		FROM users u JOIN orders AS o ON u.id = o.uid
		WHERE o.amount > 10 AND (u.name <> 'bob' OR u.id <= 3)
		GROUP BY u.name
		ORDER BY total DESC, u.name`)
	sel := st.(*Select)
	if len(sel.Items) != 3 || sel.Items[2].Alias != "total" {
		t.Fatalf("items = %+v", sel.Items)
	}
	if f := sel.Items[1].Expr.(*FuncCall); f.Name != "COUNT" || !f.Star {
		t.Fatalf("COUNT(*) parsed as %+v", f)
	}
	if sel.From.Name != "users" || sel.From.Alias != "u" {
		t.Fatalf("from = %+v", sel.From)
	}
	if sel.Join == nil || sel.Join.Table.Name != "orders" || sel.Join.Table.Alias != "o" {
		t.Fatalf("join = %+v", sel.Join)
	}
	if got := sel.Join.On.String(); got != "(u.id = o.uid)" {
		t.Fatalf("ON = %s", got)
	}
	// AND binds tighter than OR; parentheses override.
	if got := sel.Where.String(); got != "((o.amount > 10) AND ((u.name <> 'bob') OR (u.id <= 3)))" {
		t.Fatalf("WHERE = %s", got)
	}
	if len(sel.GroupBy) != 1 || len(sel.OrderBy) != 2 || !sel.OrderBy[0].Desc || sel.OrderBy[1].Desc {
		t.Fatalf("group/order = %+v / %+v", sel.GroupBy, sel.OrderBy)
	}

	star := mustParse(t, "select * from t where a = 1 or b = 2 and c = 3").(*Select)
	if !star.Items[0].Star {
		t.Fatal("SELECT * not parsed as star")
	}
	if got := star.Where.String(); got != "((a = 1) OR ((b = 2) AND (c = 3)))" {
		t.Fatalf("precedence: %s", got)
	}
}

func TestParseErrors(t *testing.T) {
	for _, src := range []string{
		"",
		"SELECT",
		"SELECT a FROM",
		"SELECT a FROM t WHERE",
		"CREATE TABLE t ()",
		"CREATE TABLE t (a FLOAT)",
		"INSERT INTO t VALUES (1",
		"SELECT 'unterminated FROM t",
		"SELECT a FROM t; SELECT b FROM t",
		"SELECT a FROM t JOIN u",
		"SELECT a FROM t # junk",
		"SELECT 99999999999999999999 FROM t",
	} {
		if _, err := Parse(src); err == nil {
			t.Errorf("Parse(%q) succeeded, want error", src)
		}
	}
}
