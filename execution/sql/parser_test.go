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

func TestParseUpdateDelete(t *testing.T) {
	up := mustParse(t, "UPDATE acct SET bal = bal + 10, note = 'x' WHERE id = 3").(*Update)
	if up.Table != "acct" || len(up.Set) != 2 || up.Set[0].Column != "bal" {
		t.Fatalf("got %+v", up)
	}
	if got := up.Set[0].Value.String(); got != "(bal + 10)" {
		t.Fatalf("SET expr = %s", got)
	}
	if up.Where == nil {
		t.Fatal("WHERE lost")
	}
	// Arithmetic binds tighter than comparison, left-associative.
	sel := mustParse(t, "SELECT a FROM t WHERE a - 1 - 2 > b + 3").(*Select)
	if got := sel.Where.String(); got != "(((a - 1) - 2) > (b + 3))" {
		t.Fatalf("arith precedence: %s", got)
	}
	del := mustParse(t, "delete from acct").(*Delete)
	if del.Table != "acct" || del.Where != nil {
		t.Fatalf("got %+v", del)
	}
	for src, want := range map[string]TxnControl{
		"BEGIN": TxnBegin, "begin;": TxnBegin, "COMMIT": TxnCommit, "ROLLBACK": TxnRollback,
	} {
		if tc, ok := mustParse(t, src).(*TxnStmt); !ok || tc.Op != want {
			t.Fatalf("%s parsed as %+v", src, tc)
		}
	}
	for _, src := range []string{"UPDATE t", "UPDATE t SET", "UPDATE t SET a", "DELETE t", "BEGIN WORK x"} {
		if _, err := Parse(src); err == nil {
			t.Errorf("Parse(%q) succeeded", src)
		}
	}
}

// Only core keywords are reserved; the rest are keywords only where the
// grammar expects one and plain names everywhere else.
func TestUnreservedKeywordsAsNames(t *testing.T) {
	ct := mustParse(t, "CREATE TABLE commit (set INT, begin VARCHAR)").(*CreateTable)
	if ct.Name != "commit" || ct.Columns[0].Name != "set" || ct.Columns[1].Name != "begin" {
		t.Fatalf("got %+v", ct)
	}
	sel := mustParse(t, "SELECT set, c.begin AS rollback FROM commit c WHERE set = 1").(*Select)
	if sel.Items[0].Expr.String() != "set" || sel.Items[1].Alias != "rollback" || sel.From.Name != "commit" {
		t.Fatalf("got %+v", sel)
	}
	up := mustParse(t, "UPDATE update SET set = set + 1 WHERE delete = 0").(*Update)
	if up.Table != "update" || up.Set[0].Column != "set" {
		t.Fatalf("got %+v", up)
	}
	if !IsReserved("select") || !IsReserved("FROM") || IsReserved("set") || IsReserved("commit") {
		t.Fatal("IsReserved misclassifies")
	}
	for _, src := range []string{"CREATE TABLE select (a INT)", "SELECT from FROM t"} {
		if _, err := Parse(src); err == nil {
			t.Errorf("Parse(%q) succeeded; reserved words are not names", src)
		}
	}
}

func TestParseAsOf(t *testing.T) {
	sel := mustParse(t, "SELECT a FROM t x WHERE a > 1 ORDER BY a AS OF 42").(*Select)
	if sel.AsOf == nil || *sel.AsOf != 42 || sel.From.Alias != "x" {
		t.Fatalf("got %+v", sel)
	}
	// AS OF right after the table is not mistaken for an alias named "of".
	sel = mustParse(t, "SELECT a FROM t AS OF 7").(*Select)
	if sel.AsOf == nil || *sel.AsOf != 7 || sel.From.Alias != "t" {
		t.Fatalf("got %+v", sel)
	}
	if mustParse(t, "SELECT a FROM t").(*Select).AsOf != nil {
		t.Fatal("AsOf set without AS OF")
	}
	// "of" is an unreserved keyword, so it still works as an alias; only
	// AS OF followed by a number is the snapshot clause.
	al := mustParse(t, "SELECT of.a FROM t AS of WHERE of.a > 1").(*Select)
	if al.From.Alias != "of" || al.AsOf != nil || al.Where == nil {
		t.Fatalf("alias of: %+v", al)
	}
	for _, src := range []string{"SELECT a FROM t ORDER BY a AS OF", "SELECT a FROM t AS OF -1", "SELECT a FROM t AS OF 'x'"} {
		if _, err := Parse(src); err == nil {
			t.Errorf("Parse(%q) succeeded", src)
		}
	}
}

func TestParseCreateIndex(t *testing.T) {
	st, err := Parse("CREATE INDEX kv_k ON kv (k)")
	if err != nil {
		t.Fatal(err)
	}
	ci, ok := st.(*CreateIndex)
	if !ok || ci.Name != "kv_k" || ci.Table != "kv" || ci.Column != "k" {
		t.Fatalf("got %#v", st)
	}
	// INDEX stays usable as a name.
	if _, err := Parse("CREATE TABLE index (index INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := Parse("CREATE INDEX i ON t"); err == nil {
		t.Fatal("missing column list accepted")
	}
}
