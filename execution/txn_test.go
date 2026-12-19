package execution

import (
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MinseongKim-dev/ms_db/transaction"
)

// retry runs fn in a fresh transaction until it commits, retrying only on
// deadlock aborts (the documented way to handle ErrDeadlock).
func retry(t *testing.T, db *DB, fn func(tx *Tx) error) (aborts int) {
	t.Helper()
	for {
		tx := db.Begin()
		err := fn(tx)
		if err == nil {
			err = tx.Commit()
		}
		if err == nil {
			return aborts
		}
		tx.Rollback() // no-op if already aborted
		if !errors.Is(err, transaction.ErrDeadlock) {
			t.Errorf("txn failed: %v", err)
			return aborts
		}
		aborts++
	}
}

func scalar(t *testing.T, db *DB, q string) string {
	t.Helper()
	res := exec(t, db, q)
	if len(res.Rows) != 1 || len(res.Rows[0]) != 1 {
		t.Fatalf("%s: want one value, got %q", q, rowsString(res))
	}
	return res.Rows[0][0].String()
}

func TestSQLUpdateDelete(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	exec(t, db, "CREATE TABLE acct (id INT, bal INT, note VARCHAR)")
	exec(t, db, "INSERT INTO acct VALUES (1, 100, 'a'), (2, 50, 'b'), (3, 0, 'c')")

	if r := exec(t, db, "UPDATE acct SET bal = bal - 30, note = 'paid' WHERE bal >= 50"); r.RowsAffected != 2 {
		t.Fatalf("UPDATE affected %d, want 2", r.RowsAffected)
	}
	if got := rowsString(exec(t, db, "SELECT id, bal, note FROM acct ORDER BY id")); got != "1|70|paid\n2|20|paid\n3|0|c\n" {
		t.Fatalf("after UPDATE:\n%s", got)
	}
	// An UPDATE must not re-update the rows it inserted (Halloween problem).
	if r := exec(t, db, "UPDATE acct SET bal = bal + 1"); r.RowsAffected != 3 {
		t.Fatalf("UPDATE all affected %d, want 3", r.RowsAffected)
	}
	if r := exec(t, db, "DELETE FROM acct WHERE id = 2"); r.RowsAffected != 1 {
		t.Fatalf("DELETE affected %d", r.RowsAffected)
	}
	if got := scalar(t, db, "SELECT SUM(bal) FROM acct"); got != "72" {
		t.Fatalf("sum = %s, want 72", got)
	}
	for _, q := range []string{
		"UPDATE acct SET bal = 'x'",
		"UPDATE acct SET nope = 1",
		"UPDATE acct SET note = note + 1",
		"DELETE FROM missing",
	} {
		if _, err := db.Exec(q); err == nil {
			t.Errorf("%s: succeeded", q)
		}
	}
	if got := scalar(t, db, "SELECT COUNT(*) FROM acct"); got != "2" {
		t.Fatalf("failed statements changed the table: count %s", got)
	}
}

func TestRollbackUndoesEverything(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	exec(t, db, "CREATE TABLE t (k INT, v VARCHAR)")
	exec(t, db, "INSERT INTO t VALUES (1, 'one'), (2, 'two'), (3, 'three')")
	before := rowsString(exec(t, db, "SELECT * FROM t ORDER BY k"))

	tx := db.Begin()
	for _, q := range []string{
		"INSERT INTO t VALUES (4, 'four')",
		"UPDATE t SET v = 'TWO' WHERE k = 2",
		"DELETE FROM t WHERE k = 1",
		"UPDATE t SET k = k + 10",
	} {
		if _, err := tx.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	// The transaction sees its own writes.
	res, err := tx.Exec("SELECT * FROM t ORDER BY k")
	if err != nil {
		t.Fatal(err)
	}
	if got := rowsString(res); got != "12|TWO\n13|three\n14|four\n" {
		t.Fatalf("own writes:\n%s", got)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if after := rowsString(exec(t, db, "SELECT * FROM t ORDER BY k")); after != before {
		t.Fatalf("rollback left\n%swant\n%s", after, before)
	}
	if _, err := tx.Exec("SELECT * FROM t"); err == nil {
		t.Fatal("Exec on a finished transaction succeeded")
	}
}

func TestSessionTransactionStatements(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir, JoinAuto)
	exec(t, db, "CREATE TABLE t (k INT)")
	s := db.Session()
	for _, q := range []string{"BEGIN", "INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)", "COMMIT",
		"BEGIN", "INSERT INTO t VALUES (3)", "ROLLBACK"} {
		if _, err := s.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	// An error aborts the open transaction; later statements fail until ROLLBACK.
	s.Exec("BEGIN")
	s.Exec("INSERT INTO t VALUES (4)")
	if _, err := s.Exec("SELECT nope FROM t"); err == nil {
		t.Fatal("bad statement succeeded")
	}
	if _, err := s.Exec("INSERT INTO t VALUES (5)"); err == nil {
		t.Fatal("statement in aborted transaction succeeded")
	}
	if _, err := s.Exec("ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec("COMMIT"); err == nil {
		t.Fatal("COMMIT without BEGIN succeeded")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = openDB(t, dir, JoinAuto)
	defer db.Close()
	if got := rowsString(exec(t, db, "SELECT k FROM t ORDER BY k")); got != "1\n2\n" {
		t.Fatalf("after reopen:\n%s", got)
	}
}

// Concurrent increments of one counter must not lose updates: the final
// value equals the number of committed increments.
func TestNoLostUpdates(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	exec(t, db, "CREATE TABLE c (id INT, v INT)")
	exec(t, db, "INSERT INTO c VALUES (1, 0)")

	const workers, per = 8, 25
	var aborts atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				n := retry(t, db, func(tx *Tx) error {
					// Read, then write: under 2PL the S→SIX upgrade of two
					// readers deadlocks, which is exactly what the detector
					// must break.
					if _, err := tx.Exec("SELECT v FROM c WHERE id = 1"); err != nil {
						return err
					}
					_, err := tx.Exec("UPDATE c SET v = v + 1 WHERE id = 1")
					return err
				})
				aborts.Add(int64(n))
			}
		}()
	}
	wg.Wait()
	if got := scalar(t, db, "SELECT v FROM c"); got != fmt.Sprint(workers*per) {
		t.Fatalf("counter = %s, want %d (lost updates)", got, workers*per)
	}
	t.Logf("%d deadlock aborts retried", aborts.Load())
	if n := db.PinnedPages(); n != 0 {
		t.Fatalf("%d pages pinned", n)
	}
}

// Random transfers between accounts keep the total constant, and no reader
// ever sees a total other than the invariant (no dirty or partial reads).
func TestBankTransfersSerializable(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	const accounts, total = 10, 1000
	exec(t, db, "CREATE TABLE acct (id INT, bal INT)")
	var vals []string
	for i := 0; i < accounts; i++ {
		vals = append(vals, fmt.Sprintf("(%d, %d)", i, total/accounts))
	}
	exec(t, db, "INSERT INTO acct VALUES "+strings.Join(vals, ","))

	stop := make(chan struct{})
	var readers sync.WaitGroup
	readers.Add(1)
	go func() {
		defer readers.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			var sum string
			retry(t, db, func(tx *Tx) error {
				res, err := tx.Exec("SELECT SUM(bal) FROM acct")
				if err == nil {
					sum = res.Rows[0][0].String()
				}
				return err
			})
			if sum != fmt.Sprint(total) {
				t.Errorf("reader saw total %s, want %d", sum, total)
				return
			}
		}
	}()

	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < 20; i++ {
				from, to, amt := r.Intn(accounts), r.Intn(accounts), 1+r.Intn(20)
				retry(t, db, func(tx *Tx) error {
					if _, err := tx.Exec(fmt.Sprintf("UPDATE acct SET bal = bal - %d WHERE id = %d", amt, from)); err != nil {
						return err
					}
					_, err := tx.Exec(fmt.Sprintf("UPDATE acct SET bal = bal + %d WHERE id = %d", amt, to))
					return err
				})
			}
		}(int64(w))
	}
	wg.Wait()
	close(stop)
	readers.Wait()
	if got := scalar(t, db, "SELECT SUM(bal) FROM acct"); got != fmt.Sprint(total) {
		t.Fatalf("final total %s, want %d", got, total)
	}
}

// A reader must not see an uncommitted write: it waits, and after the
// writer rolls back it sees the original value.
func TestNoDirtyRead(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	exec(t, db, "CREATE TABLE t (k INT, v INT)")
	exec(t, db, "INSERT INTO t VALUES (1, 10)")

	w := db.Begin()
	if _, err := w.Exec("UPDATE t SET v = 99 WHERE k = 1"); err != nil {
		t.Fatal(err)
	}
	got := make(chan string, 1)
	go func() {
		res, err := db.Exec("SELECT v FROM t")
		if err != nil {
			got <- err.Error()
			return
		}
		got <- rowsString(res)
	}()
	select {
	case v := <-got:
		t.Fatalf("reader did not wait for the writer; saw %q", v)
	case <-time.After(150 * time.Millisecond):
	}
	if err := w.Rollback(); err != nil {
		t.Fatal(err)
	}
	select {
	case v := <-got:
		if v != "10\n" {
			t.Fatalf("reader saw %q after rollback, want 10", v)
		}
	case <-time.After(time.Second):
		t.Fatal("reader still blocked after the writer rolled back")
	}
}
