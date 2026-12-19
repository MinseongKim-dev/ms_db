package execution

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/MinseongKim-dev/ms_db/execution/sql"
)

func openIndexed(t *testing.T, dir string) *DB {
	t.Helper()
	db, err := Open(dir, &Options{PoolSize: 4, IndexFanout: 4})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

// sorted renders a result's rows as a sorted multiset, so index order and
// heap order compare equal.
func sorted(res *Result) string {
	lines := strings.Split(strings.TrimSpace(rowsString(res)), "\n")
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

// accessPath plans q and reports how its FROM table is read.
func accessPath(t *testing.T, db *DB, q string) string {
	t.Helper()
	st, err := sql.Parse(q)
	if err != nil {
		t.Fatal(err)
	}
	s := st.(*sql.Select)
	ti, err := db.cat.Table(s.From.Name)
	if err != nil {
		t.Fatal(err)
	}
	return newTxnScan(nil, ti, s.From.Alias, s.Where).(*seqScan).AccessPath()
}

func TestIndexPlannerChoosesRange(t *testing.T) {
	db := openIndexed(t, t.TempDir())
	defer db.Close()
	exec(t, db, "CREATE TABLE kv (k INT, v INT, s VARCHAR)")
	exec(t, db, "CREATE INDEX kv_k ON kv (k)")
	for q, want := range map[string]string{
		"SELECT * FROM kv WHERE k = 5":                    "index kv_k [5, 5]",
		"SELECT * FROM kv WHERE 5 < k AND k <= 9":         "index kv_k [6, 9]",
		"SELECT * FROM kv x WHERE x.k >= 3 AND v = 1":     "index kv_k [3, 9223372036854775807]",
		"SELECT * FROM kv WHERE k = 1 AND k = 2":          "index kv_k [2, 1]", // empty
		"SELECT * FROM kv WHERE v = 5":                    "seq",
		"SELECT * FROM kv WHERE k = 5 OR k = 6":           "seq",
		"SELECT * FROM kv WHERE k + 0 = 5":                "seq",
		"SELECT * FROM kv x WHERE y.k = 5":                "seq", // another table's k
		"SELECT * FROM kv WHERE k < -9223372036854775807": "index kv_k [-9223372036854775808, -9223372036854775808]",
		"SELECT * FROM kv":                                "seq",
	} {
		if got := accessPath(t, db, q); got != want {
			t.Errorf("%s: access path %q, want %q", q, got, want)
		}
	}
	if _, err := db.Exec("CREATE INDEX kv_s ON kv (s)"); err == nil {
		t.Error("index on VARCHAR accepted")
	}
	if _, err := db.Exec("CREATE INDEX kv_k ON kv (v)"); err == nil {
		t.Error("duplicate index name accepted")
	}
	if _, err := db.Exec("CREATE INDEX kv ON kv (v)"); err == nil {
		t.Error("index named like a table accepted")
	}
	if _, err := db.Exec("CREATE INDEX i ON kv (nope)"); err == nil {
		t.Error("index on unknown column accepted")
	}
}

// TestIndexMatchesSeqScan runs a random workload of inserts, updates,
// deletes and rolled-back transactions on an indexed table, and after
// every step compares index-eligible queries with the same predicate
// written so that no index applies (k + 0). It also checks AS OF snapshots
// (old versions must still be reachable through the index) and the
// rebuilt index after reopening.
func TestIndexMatchesSeqScan(t *testing.T) {
	dir := t.TempDir()
	db := openIndexed(t, dir)
	exec(t, db, "CREATE TABLE kv (k INT, v INT)")
	exec(t, db, "INSERT INTO kv VALUES (1, 1)")
	exec(t, db, "INSERT INTO kv (v) VALUES (2)") // k is NULL: not indexed
	exec(t, db, "CREATE INDEX kv_k ON kv (k)")   // built over existing rows
	rng := rand.New(rand.NewSource(3))
	var csns []uint64
	check := func(db *DB, asOf string) {
		t.Helper()
		for i := 0; i < 4; i++ {
			a, b := rng.Intn(14)-2, rng.Intn(14)-2
			preds := [][2]string{
				{fmt.Sprintf("k = %d", a), fmt.Sprintf("k + 0 = %d", a)},
				{fmt.Sprintf("k >= %d AND k < %d", a, b), fmt.Sprintf("k + 0 >= %d AND k + 0 < %d", a, b)},
				{fmt.Sprintf("%d > k", a), fmt.Sprintf("%d > k + 0", a)},
			}
			for _, p := range preds {
				q1 := "SELECT k, v FROM kv WHERE " + p[0] + asOf
				q2 := "SELECT k, v FROM kv WHERE " + p[1] + asOf
				if got, want := sorted(exec(t, db, q1)), sorted(exec(t, db, q2)); got != want {
					t.Fatalf("%s:\n%s\nseq scan:\n%s", q1, got, want)
				}
			}
		}
	}
	for step := 0; step < 300; step++ {
		k := rng.Intn(10)
		var q string
		switch rng.Intn(4) {
		case 0, 1:
			q = fmt.Sprintf("INSERT INTO kv VALUES (%d, %d)", k, step)
		case 2:
			q = fmt.Sprintf("UPDATE kv SET k = %d, v = %d WHERE k = %d", rng.Intn(10), step, k)
		case 3:
			q = fmt.Sprintf("DELETE FROM kv WHERE k = %d", k)
		}
		if rng.Intn(5) == 0 {
			tx := db.Begin()
			if _, err := tx.Exec(q); err != nil {
				t.Fatal(err)
			}
			tx.Rollback() // its versions stay in heap and index, invisible
		} else {
			csns = append(csns, uint64(exec(t, db, q).CommitCSN))
		}
		check(db, "")
	}
	for i := 0; i < 10; i++ {
		check(db, fmt.Sprintf(" AS OF %d", csns[rng.Intn(len(csns))]))
	}
	want := sorted(exec(t, db, "SELECT k, v FROM kv WHERE k + 0 >= 0"))
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openIndexed(t, dir)
	defer db.Close()
	if _, ok := db.cat.Index("kv_k"); !ok {
		t.Fatal("index definition lost across reopen")
	}
	if got := sorted(exec(t, db, "SELECT k, v FROM kv WHERE k >= 0")); got != want {
		t.Fatalf("after reopen via index:\n%s\nwant:\n%s", got, want)
	}
	check(db, "")
	check(db, fmt.Sprintf(" AS OF %d", csns[len(csns)/2]))
}

// TestIndexConcurrentWriters moves money between accounts found through
// the index while readers sum through it: the total must never change,
// and -race checks the latch discipline around the B+Tree.
func TestIndexConcurrentWriters(t *testing.T) {
	db := openIndexed(t, t.TempDir())
	defer db.Close()
	exec(t, db, "CREATE TABLE acct (id INT, bal INT)")
	exec(t, db, "CREATE INDEX acct_id ON acct (id)")
	for i := 0; i < 8; i++ {
		exec(t, db, fmt.Sprintf("INSERT INTO acct VALUES (%d, 100)", i))
	}
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			for i := 0; i < 30; i++ {
				a, b := rng.Intn(8), rng.Intn(8)
				if a == b {
					continue
				}
				retry(t, db, func(tx *Tx) error {
					if _, err := tx.Exec(fmt.Sprintf("UPDATE acct SET bal = bal - 1 WHERE id = %d", a)); err != nil {
						return err
					}
					_, err := tx.Exec(fmt.Sprintf("UPDATE acct SET bal = bal + 1 WHERE id = %d", b))
					return err
				})
			}
		}(w)
	}
	stop := make(chan struct{})
	var rwg sync.WaitGroup
	rwg.Add(1)
	go func() {
		defer rwg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			res, err := db.Query("SELECT SUM(bal) FROM acct WHERE id >= 0 AND id < 8")
			if err != nil {
				t.Error(err)
				return
			}
			if got := rowsString(res); strings.TrimSpace(got) != "800" {
				t.Errorf("index-read total %s, want 800", got)
				return
			}
		}
	}()
	wg.Wait()
	close(stop)
	rwg.Wait()
	if got := scalar(t, db, "SELECT COUNT(*) FROM acct WHERE id = 3"); got != "1" {
		t.Fatalf("account 3 has %s visible versions", got)
	}
}
