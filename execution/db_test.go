package execution

import (
	"fmt"
	"github.com/MinseongKim-dev/ms_db/execution/sql"
	"strings"
	"testing"
)

func openDB(t *testing.T, dir string, join JoinAlgorithm) *DB {
	t.Helper()
	db, err := Open(dir, &Options{PoolSize: 4, Join: join, BlockSize: 7})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

// exec runs one statement and checks that it left no page pinned.
func exec(t *testing.T, db *DB, q string) *Result {
	t.Helper()
	res, err := db.Exec(q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	if n := db.PinnedPages(); n != 0 {
		t.Fatalf("%s: %d pages pinned afterwards", q, n)
	}
	return res
}

// rowsString renders rows in result order, one per line.
func rowsString(res *Result) string {
	var b strings.Builder
	for _, r := range res.Rows {
		for i, v := range r {
			if i > 0 {
				b.WriteByte('|')
			}
			b.WriteString(v.String())
		}
		b.WriteByte('\n')
	}
	return b.String()
}

func seed(t *testing.T, db *DB) {
	exec(t, db, "CREATE TABLE users (id INT, name VARCHAR(20))")
	exec(t, db, "CREATE TABLE orders (oid INT, uid INT, amount INT)")
	var vals []string
	for i := 1; i <= 50; i++ {
		vals = append(vals, fmt.Sprintf("(%d, 'user%02d')", i, i))
	}
	if res := exec(t, db, "INSERT INTO users VALUES "+strings.Join(vals, ", ")); res.RowsAffected != 50 {
		t.Fatalf("RowsAffected = %d, want 50", res.RowsAffected)
	}
	vals = vals[:0]
	for i := 1; i <= 400; i++ {
		// uid 1..10 get many orders each (duplicates on the join key);
		// uid 99 matches no user.
		uid := i%10 + 1
		if i%100 == 0 {
			uid = 99
		}
		vals = append(vals, fmt.Sprintf("(%d, %d, %d)", i, uid, i%7))
	}
	exec(t, db, "INSERT INTO orders VALUES "+strings.Join(vals, ", "))
}

func TestSQLSelectWhereProject(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	seed(t, db)

	res := exec(t, db, "SELECT name, id FROM users WHERE id > 47 OR id = 2 ORDER BY id DESC")
	if got := strings.Join(res.Columns, ","); got != "name,id" {
		t.Fatalf("columns = %s", got)
	}
	if got, want := rowsString(res), "user50|50\nuser49|49\nuser48|48\nuser02|2\n"; got != want {
		t.Fatalf("got\n%swant\n%s", got, want)
	}

	res = exec(t, db, "SELECT * FROM users WHERE name = 'user07'")
	if got := rowsString(res); got != "7|user07\n" || len(res.Columns) != 2 {
		t.Fatalf("SELECT * got %q, columns %v", got, res.Columns)
	}
}

func TestSQLJoinAlgorithmsAgree(t *testing.T) {
	q := `SELECT u.name, o.oid, o.amount FROM users u JOIN orders o ON u.id = o.uid
	      WHERE o.amount >= 3 ORDER BY o.oid`
	var outs []string
	for _, algo := range []JoinAlgorithm{JoinNestedLoop, JoinHash, JoinAuto} {
		db := openDB(t, t.TempDir(), algo)
		seed(t, db)
		res := exec(t, db, q)
		db.Close()
		outs = append(outs, rowsString(res))
	}
	if outs[0] != outs[1] || outs[1] != outs[2] {
		t.Fatal("join algorithms disagree")
	}
	// Each of 396 matching orders appears once; ~4/7 of them have amount >= 3.
	if n := strings.Count(outs[0], "\n"); n < 200 || n > 396 {
		t.Fatalf("join returned %d rows", n)
	}
}

func TestSQLAggregates(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	seed(t, db)

	// orders 100, 200, 300, 400 have uid 99; their amounts (i%7) are 2, 4, 6, 1.
	res := exec(t, db, "SELECT COUNT(*), SUM(amount), MIN(amount), MAX(amount) FROM orders WHERE uid = 99")
	if got := rowsString(res); got != "4|13|1|6\n" {
		t.Fatalf("got %q, want 4|13|1|6", got)
	}
	res = exec(t, db, "SELECT COUNT(*), MAX(amount) FROM orders WHERE uid = 12345")
	if got := rowsString(res); got != "0|NULL\n" {
		t.Fatalf("empty aggregate got %q", got)
	}

	// ORDER BY may name a select-list alias. Ten users have orders; user01
	// has 36 and the other nine 40, so it sorts last.
	res = exec(t, db, `SELECT u.name, COUNT(*) AS n FROM users u JOIN orders o ON u.id = o.uid
		GROUP BY u.name ORDER BY n DESC, u.name`)
	if len(res.Rows) != 10 || res.Rows[0][0].String() != "user02" || res.Rows[9][0].String() != "user01" || res.Rows[9][1].String() != "36" {
		t.Fatalf("rows:\n%s", rowsString(res))
	}
}

func TestSQLGroupByOrder(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	seed(t, db)

	res := exec(t, db, `SELECT u.name, COUNT(*) AS n, SUM(o.amount)
		FROM users u JOIN orders o ON u.id = o.uid
		WHERE u.id <= 3
		GROUP BY u.name ORDER BY u.name DESC`)
	if got := strings.Join(res.Columns, ","); got != "name,n,SUM(o.amount)" {
		t.Fatalf("columns = %s", got)
	}
	// uid = i%10+1 for i in 1..400 minus multiples of 100: uid 1 ← i ≡ 0 (mod 10)
	// loses the 4 multiples of 100, so it has 36 orders; uid 2 and 3 have 40.
	want := map[string]string{"user03": "40", "user02": "40", "user01": "36"}
	if len(res.Rows) != 3 || res.Rows[0][0].String() != "user03" || res.Rows[2][0].String() != "user01" {
		t.Fatalf("rows = %q", rowsString(res))
	}
	for _, r := range res.Rows {
		if r[1].String() != want[r[0].String()] {
			t.Fatalf("%s count = %s, want %s", r[0], r[1], want[r[0].String()])
		}
	}
}

func TestSQLPersistsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir, JoinAuto)
	seed(t, db)
	exec(t, db, "INSERT INTO users (name, id) VALUES ('late', 51)")
	before := rowsString(exec(t, db, "SELECT * FROM users ORDER BY id"))
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = openDB(t, dir, JoinAuto)
	defer db.Close()
	after := rowsString(exec(t, db, "SELECT * FROM users ORDER BY id"))
	if before != after || !strings.HasSuffix(after, "51|late\n") {
		t.Fatalf("users changed across reopen:\nbefore\n%safter\n%s", before, after)
	}
	if got := rowsString(exec(t, db, "SELECT COUNT(*) FROM orders")); got != "400\n" {
		t.Fatalf("orders after reopen: %q", got)
	}
}

func TestSQLErrors(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	seed(t, db)
	for _, q := range []string{
		"SELECT * FROM nope",
		"SELECT missing FROM users",
		"SELECT name FROM users WHERE id = 'x'",
		"SELECT name, COUNT(*) FROM users",
		"SELECT * FROM users GROUP BY name",
		"INSERT INTO users VALUES (1)",
		"INSERT INTO users VALUES ('x', 'y')",
		"INSERT INTO users (id, bogus) VALUES (1, 'a')",
		"CREATE TABLE users (id INT)",
	} {
		if _, err := db.Exec(q); err == nil {
			t.Errorf("%s: succeeded, want error", q)
		}
		if n := db.PinnedPages(); n != 0 {
			t.Fatalf("%s: %d pages pinned after error", q, n)
		}
	}
	// A failed multi-row INSERT applies none of its rows.
	if _, err := db.Exec("INSERT INTO users VALUES (60, 'ok'), (61, 7)"); err == nil {
		t.Fatal("mixed-type INSERT succeeded")
	}
	if got := rowsString(exec(t, db, "SELECT COUNT(*) FROM users WHERE id = 60")); got != "0\n" {
		t.Fatalf("partial INSERT applied: %q", got)
	}
	// An ambiguous column needs a qualifier.
	exec(t, db, "CREATE TABLE a (x INT)")
	exec(t, db, "CREATE TABLE b (x INT)")
	if _, err := db.Exec("SELECT x FROM a JOIN b ON a.x = b.x"); err == nil {
		t.Fatal("ambiguous column x resolved without error")
	}
}

// JoinAuto must really choose a hash join for an equi-join, building on the
// smaller table, or TestSQLJoinAlgorithmsAgree compares NLJ with itself.
func TestPlannerJoinChoice(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	seed(t, db)
	plan := func(q string) Executor {
		st, err := sql.Parse(q)
		if err != nil {
			t.Fatal(err)
		}
		p, _, err := db.planSelect(st.(*sql.Select))
		if err != nil {
			t.Fatal(err)
		}
		// Projection → (Filter →) join
		e := p.(*projection).child
		if f, ok := e.(*filter); ok {
			e = f.child
		}
		return e
	}
	hj, ok := plan("SELECT * FROM users u JOIN orders o ON o.uid = u.id").(*hashJoin)
	if !ok {
		t.Fatal("equi-join not planned as hash join")
	}
	if !hj.buildLeft { // users (50 rows) is smaller than orders (400)
		t.Fatal("hash join builds on the larger table")
	}
	if _, ok := plan("SELECT * FROM users u JOIN orders o ON u.id < o.uid").(*nestedLoopJoin); !ok {
		t.Fatal("non-equi join not planned as nested loop")
	}
}
