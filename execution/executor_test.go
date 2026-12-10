package execution

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

// newTable creates a table in a fresh catalog and fills it with rows.
func newTable(t *testing.T, cat *Catalog, name string, cols []Column, rows []Tuple) *TableInfo {
	t.Helper()
	ti, err := cat.CreateTable(name, cols)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if _, err := ti.Insert(r); err != nil {
			t.Fatal(err)
		}
	}
	return ti
}

func openCat(t *testing.T) *Catalog {
	t.Helper()
	cat, err := OpenCatalog(t.TempDir(), 4) // tiny pools force eviction
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cat.Close() })
	return cat
}

// canon renders rows as sorted strings so multisets can be compared.
func canon(rows []Tuple) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		parts := make([]string, len(r))
		for j, v := range r {
			parts[j] = v.String()
		}
		out[i] = strings.Join(parts, "|")
	}
	sort.Strings(out)
	return out
}

func sameMultiset(t *testing.T, what string, got, want []Tuple) {
	t.Helper()
	g, w := canon(got), canon(want)
	if len(g) != len(w) {
		t.Fatalf("%s: got %d rows, want %d", what, len(g), len(w))
	}
	for i := range g {
		if g[i] != w[i] {
			t.Fatalf("%s: row %d = %q, want %q", what, i, g[i], w[i])
		}
	}
}

func TestScanFilterProject(t *testing.T) {
	cat := openCat(t)
	var rows []Tuple
	for i := 0; i < 1000; i++ {
		rows = append(rows, Tuple{IntValue(int64(i)), StrValue(fmt.Sprintf("n%d", i))})
	}
	users := newTable(t, cat, "users", usersCols(), rows)

	// SELECT name, id FROM users WHERE id >= 10 AND id < 20
	plan := NewProjection(
		NewFilter(NewSeqScan(users, "users"),
			And(Cmp(OpGe, Col(0), Const(IntValue(10))), Cmp(OpLt, Col(0), Const(IntValue(20))))),
		[]Expr{Col(1), Col(0)}, []string{"name", "id"})
	got, err := Collect(plan)
	if err != nil {
		t.Fatal(err)
	}
	var want []Tuple
	for i := 10; i < 20; i++ {
		want = append(want, Tuple{StrValue(fmt.Sprintf("n%d", i)), IntValue(int64(i))})
	}
	sameMultiset(t, "filter+project", got, want)
	if s := plan.Schema(); s.Len() != 2 || s.Columns[0].Name != "name" {
		t.Fatalf("projection schema = %+v", s.Columns)
	}
	if n := cat.PinnedPages(); n != 0 {
		t.Fatalf("%d pages pinned after query", n)
	}
}

// joinFixture builds two tables whose join key has duplicates on both
// sides, keys present on only one side, and NULL keys (which never match).
func joinFixture(t *testing.T) (*Catalog, *TableInfo, *TableInfo, []Tuple) {
	cat := openCat(t)
	r := rand.New(rand.NewSource(7))
	var left, right []Tuple
	for i := 0; i < 300; i++ {
		k := Value(IntValue(int64(r.Intn(40))))
		if i%37 == 0 {
			k = Null()
		}
		left = append(left, Tuple{IntValue(int64(i)), k})
	}
	for i := 0; i < 200; i++ {
		k := Value(IntValue(int64(20 + r.Intn(40))))
		if i%41 == 0 {
			k = Null()
		}
		right = append(right, Tuple{k, StrValue(fmt.Sprintf("r%d", i))})
	}
	lt := newTable(t, cat, "l", []Column{{Name: "id", Type: TypeInt}, {Name: "k", Type: TypeInt}}, left)
	rt := newTable(t, cat, "r", []Column{{Name: "k", Type: TypeInt}, {Name: "tag", Type: TypeVarchar}}, right)

	// Expected result by brute force: every matching pair, NULLs excluded.
	var want []Tuple
	for _, a := range left {
		for _, b := range right {
			if !a[1].IsNull() && !b[0].IsNull() && a[1].Equal(b[0]) {
				want = append(want, Tuple{a[0], a[1], b[0], b[1]})
			}
		}
	}
	if len(want) < len(left) {
		t.Fatalf("fixture too sparse: %d matches", len(want))
	}
	return cat, lt, rt, want
}

func TestNestedLoopAndHashJoinAgree(t *testing.T) {
	cat, lt, rt, want := joinFixture(t)

	for _, block := range []int{1, 3, 64, 10000} {
		nlj := NewNestedLoopJoin(NewSeqScan(lt, "l"), NewSeqScan(rt, "r"), Cmp(OpEq, Col(1), Col(2)), block)
		got, err := Collect(nlj)
		if err != nil {
			t.Fatal(err)
		}
		sameMultiset(t, fmt.Sprintf("NLJ block=%d", block), got, want)
	}
	for _, buildLeft := range []bool{false, true} {
		hj := NewHashJoin(NewSeqScan(lt, "l"), NewSeqScan(rt, "r"), Col(1), Col(0), buildLeft)
		got, err := Collect(hj)
		if err != nil {
			t.Fatal(err)
		}
		sameMultiset(t, fmt.Sprintf("hash buildLeft=%v", buildLeft), got, want)
		if s := hj.Schema(); s.Len() != 4 || s.Columns[3].Name != "tag" || s.Columns[0].Table != "l" {
			t.Fatalf("join schema = %+v, want left columns then right", s.Columns)
		}
	}
	if n := cat.PinnedPages(); n != 0 {
		t.Fatalf("%d pages pinned after joins", n)
	}
}

// Re-Init must restart from scratch: a join used as the inner side of
// another join is re-initialised once per outer block.
func TestJoinReInitRestarts(t *testing.T) {
	_, lt, rt, want := joinFixture(t)
	for name, e := range map[string]Executor{
		"nlj":  NewNestedLoopJoin(NewSeqScan(lt, "l"), NewSeqScan(rt, "r"), Cmp(OpEq, Col(1), Col(2)), 5),
		"hash": NewHashJoin(NewSeqScan(lt, "l"), NewSeqScan(rt, "r"), Col(1), Col(0), false),
	} {
		// Consume part of the output, then restart and consume all of it.
		if err := e.Init(); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 10; i++ {
			if _, _, err := e.Next(); err != nil {
				t.Fatal(err)
			}
		}
		for round := 0; round < 2; round++ {
			got, err := Collect(e)
			if err != nil {
				t.Fatal(err)
			}
			sameMultiset(t, fmt.Sprintf("%s round %d", name, round), got, want)
		}
	}
}

func TestAggregation(t *testing.T) {
	cat := openCat(t)
	cols := []Column{{Name: "dept", Type: TypeVarchar}, {Name: "pay", Type: TypeInt}}
	emp := newTable(t, cat, "emp", cols, []Tuple{
		{StrValue("eng"), IntValue(10)},
		{StrValue("ops"), IntValue(5)},
		{StrValue("eng"), IntValue(30)},
		{StrValue("eng"), Null()},
		{StrValue("ops"), IntValue(7)},
		{StrValue("hr"), Null()},
	})
	aggs := []AggCall{
		{Func: AggCount},              // COUNT(*)
		{Func: AggCount, Arg: Col(1)}, // COUNT(pay) skips NULL
		{Func: AggSum, Arg: Col(1)},
		{Func: AggMin, Arg: Col(1)},
		{Func: AggMax, Arg: Col(1)},
	}
	got, err := Collect(NewAggregation(NewSeqScan(emp, "emp"), []Expr{Col(0)}, aggs))
	if err != nil {
		t.Fatal(err)
	}
	sameMultiset(t, "group by dept", got, []Tuple{
		{StrValue("eng"), IntValue(3), IntValue(2), IntValue(40), IntValue(10), IntValue(30)},
		{StrValue("ops"), IntValue(2), IntValue(2), IntValue(12), IntValue(5), IntValue(7)},
		{StrValue("hr"), IntValue(1), IntValue(0), Null(), Null(), Null()},
	})

	// No GROUP BY over an empty input still yields exactly one row.
	empty := newTable(t, cat, "empty", cols, nil)
	got, err = Collect(NewAggregation(NewSeqScan(empty, "empty"), nil, aggs))
	if err != nil {
		t.Fatal(err)
	}
	sameMultiset(t, "empty input", got, []Tuple{{IntValue(0), IntValue(0), Null(), Null(), Null()}})
}

func TestSort(t *testing.T) {
	cat := openCat(t)
	cols := []Column{{Name: "a", Type: TypeInt}, {Name: "b", Type: TypeVarchar}}
	tb := newTable(t, cat, "t", cols, []Tuple{
		{IntValue(2), StrValue("x")},
		{IntValue(1), StrValue("y")},
		{Null(), StrValue("n")},
		{IntValue(2), StrValue("a")},
		{IntValue(3), StrValue("z")},
	})
	// ORDER BY a DESC, b ASC. NULLs sort first ascending, so last descending.
	got, err := Collect(NewSort(NewSeqScan(tb, "t"), []SortKey{{Expr: Col(0), Desc: true}, {Expr: Col(1)}}))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"3|z", "2|a", "2|x", "1|y", "NULL|n"}
	for i, r := range got {
		if s := r[0].String() + "|" + r[1].String(); s != want[i] {
			t.Fatalf("row %d = %q, want %q (all: %v)", i, s, want[i], canon(got))
		}
	}
}
