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
// serialization failures (the documented way to handle ErrSerialization).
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
		if !errors.Is(err, transaction.ErrSerialization) {
			t.Errorf("txn failed: %v", err)
			return aborts
		}
		tx.WaitBeforeRetry()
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
					// Read, then write: two concurrent increments read the
					// same snapshot, so one must fail (write-write conflict
					// or SSI) and retry, or an increment would be lost.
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
	t.Logf("%d serialization failures retried", aborts.Load())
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

// Readers neither wait for writers nor see their uncommitted versions.
func TestReadersDontBlockOrSeeUncommitted(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	exec(t, db, "CREATE TABLE t (k INT, v INT)")
	exec(t, db, "INSERT INTO t VALUES (1, 10)")

	w := db.Begin()
	if _, err := w.Exec("UPDATE t SET v = 99 WHERE k = 1"); err != nil {
		t.Fatal(err)
	}
	done := make(chan string, 1)
	go func() {
		res, err := db.Exec("SELECT v FROM t")
		if err != nil {
			done <- err.Error()
			return
		}
		done <- rowsString(res)
	}()
	select {
	case v := <-done:
		if v != "10\n" {
			t.Fatalf("reader saw %q while the writer was open, want 10", v)
		}
	case <-time.After(time.Second):
		t.Fatal("reader blocked on an uncommitted writer")
	}
	if err := w.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := scalar(t, db, "SELECT v FROM t"); got != "10" {
		t.Fatalf("after rollback v = %s", got)
	}
}

// A transaction keeps reading the snapshot it started with, even after
// another transaction commits a change (repeatable reads, no phantoms).
func TestSnapshotIsStable(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	exec(t, db, "CREATE TABLE t (k INT, v INT)")
	exec(t, db, "INSERT INTO t VALUES (1, 10)")

	r := db.Begin()
	first, err := r.Exec("SELECT k, v FROM t ORDER BY k")
	if err != nil {
		t.Fatal(err)
	}
	exec(t, db, "UPDATE t SET v = 20 WHERE k = 1")
	exec(t, db, "INSERT INTO t VALUES (2, 30)")
	again, err := r.Exec("SELECT k, v FROM t ORDER BY k")
	if err != nil {
		t.Fatal(err)
	}
	if rowsString(first) != rowsString(again) || rowsString(again) != "1|10\n" {
		t.Fatalf("snapshot moved: first %q, again %q", rowsString(first), rowsString(again))
	}
	if err := r.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := rowsString(exec(t, db, "SELECT k, v FROM t ORDER BY k")); got != "1|20\n2|30\n" {
		t.Fatalf("latest state %q", got)
	}
}

// Write skew: two doctors are on call; each transaction checks that at
// least two are on call, then takes a different doctor off. Snapshot
// isolation would commit both and leave nobody on call; SSI must abort one.
func TestWriteSkewPrevented(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	exec(t, db, "CREATE TABLE oncall (doctor INT, on_call INT)")
	exec(t, db, "INSERT INTO oncall VALUES (1, 1), (2, 1)")

	t1, t2 := db.Begin(), db.Begin()
	for _, step := range []struct {
		tx *Tx
		q  string
	}{
		{t1, "SELECT COUNT(*) FROM oncall WHERE on_call = 1"},
		{t2, "SELECT COUNT(*) FROM oncall WHERE on_call = 1"},
		{t1, "UPDATE oncall SET on_call = 0 WHERE doctor = 1"},
		{t2, "UPDATE oncall SET on_call = 0 WHERE doctor = 2"},
	} {
		step.tx.Exec(step.q) // an error aborts that transaction; checked below
	}
	committed := 0
	for _, tx := range []*Tx{t1, t2} {
		if err := tx.Commit(); err == nil {
			committed++
		} else if !errors.Is(err, transaction.ErrSerialization) && !errors.Is(err, ErrTxnAborted) {
			t.Fatalf("unexpected commit error: %v", err)
		}
	}
	if committed != 1 {
		t.Fatalf("%d of 2 transactions committed, want exactly 1", committed)
	}
	if got := scalar(t, db, "SELECT COUNT(*) FROM oncall WHERE on_call = 1"); got != "1" {
		t.Fatalf("%s doctors on call, want 1", got)
	}
}

// AS OF reads the database as it was at an earlier commit.
func TestAsOf(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	exec(t, db, "CREATE TABLE t (k INT, v INT)")
	before := exec(t, db, "INSERT INTO t VALUES (1, 10), (2, 20)").CommitCSN
	if before == 0 {
		t.Fatal("autocommit result has no CommitCSN")
	}
	exec(t, db, "UPDATE t SET v = v + 100")
	exec(t, db, "DELETE FROM t WHERE k = 2")

	q := fmt.Sprintf("SELECT k, v FROM t ORDER BY k AS OF %d", before)
	if got := rowsString(exec(t, db, q)); got != "1|10\n2|20\n" {
		t.Fatalf("AS OF %d:\n%s", before, got)
	}
	if got := rowsString(exec(t, db, "SELECT k, v FROM t ORDER BY k")); got != "1|110\n" {
		t.Fatalf("latest:\n%s", got)
	}
	if _, err := db.Exec(fmt.Sprintf("SELECT k FROM t AS OF %d", db.LastCSN()+1)); err == nil {
		t.Fatal("AS OF the future succeeded")
	}
	tx := db.Begin()
	defer tx.Rollback()
	if _, err := tx.Exec(q); err == nil {
		t.Fatal("AS OF inside a transaction succeeded")
	}
}

// Versions written by a rolled-back (or never finished) transaction stay
// invisible after the database is reopened.
func TestAbortedVersionsInvisibleAfterReopen(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir, JoinAuto)
	exec(t, db, "CREATE TABLE t (k INT)")
	exec(t, db, "INSERT INTO t VALUES (1)")
	rb := db.Begin()
	rb.Exec("INSERT INTO t VALUES (2)")
	rb.Exec("DELETE FROM t WHERE k = 1")
	rb.Rollback()
	open := db.Begin()
	open.Exec("INSERT INTO t VALUES (3)") // never finished
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = openDB(t, dir, JoinAuto)
	defer db.Close()
	if got := rowsString(exec(t, db, "SELECT k FROM t ORDER BY k")); got != "1\n" {
		t.Fatalf("after reopen:\n%s", got)
	}
	exec(t, db, "INSERT INTO t VALUES (4)")
	if got := rowsString(exec(t, db, "SELECT k FROM t ORDER BY k")); got != "1\n4\n" {
		t.Fatalf("new txn after reopen:\n%s", got)
	}
}

// The retry signal survives the error chain: committing a transaction that
// a serialization failure already aborted still reports ErrSerialization,
// so a client knows the work can be retried.
func TestAbortedCommitKeepsRetrySignal(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	exec(t, db, "CREATE TABLE t (k INT, v INT)")
	exec(t, db, "INSERT INTO t VALUES (1, 0)")
	t1, t2 := db.Begin(), db.Begin()
	if _, err := t1.Exec("UPDATE t SET v = 1 WHERE k = 1"); err != nil {
		t.Fatal(err)
	}
	if _, err := t2.Exec("UPDATE t SET v = 2 WHERE k = 1"); !errors.Is(err, transaction.ErrSerialization) {
		t.Fatalf("second updater: %v, want ErrSerialization", err)
	}
	if err := t2.Commit(); !errors.Is(err, transaction.ErrSerialization) || !errors.Is(err, ErrTxnAborted) {
		t.Fatalf("commit after failure: %v, want both ErrTxnAborted and ErrSerialization", err)
	}
	t1.Commit()
}

// An UPDATE that matches no row writes nothing, so it must not conflict
// with a concurrent writer of the same table.
func TestNoMatchUpdateDoesNotConflict(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	exec(t, db, "CREATE TABLE t (k INT, v INT)")
	exec(t, db, "INSERT INTO t VALUES (1, 0)")
	t1, t2 := db.Begin(), db.Begin()
	if _, err := t1.Exec("UPDATE t SET v = 1 WHERE k = 1"); err != nil {
		t.Fatal(err)
	}
	if _, err := t2.Exec("UPDATE t SET v = 2 WHERE k = 999"); err != nil {
		t.Fatalf("zero-row update conflicted: %v", err)
	}
	if err := t1.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := t2.Commit(); err != nil {
		t.Fatalf("zero-row update failed to commit: %v", err)
	}
}

// TestHotRowAutocommitRetriesSucceed: many autocommit updates of one row.
// The criterion is correctness: every update either commits exactly once
// (the counter equals the number of successes) or fails with a
// serialization error and changes nothing. Retries wait for the conflicting
// transaction and back off with jitter, so almost all succeed; before
// that, under group commit, 88 of 200 updates failed (table-level SSI
// conflicts between concurrent writers, retried in lockstep).
func TestHotRowAutocommitRetriesSucceed(t *testing.T) {
	db := openDB(t, t.TempDir(), JoinAuto)
	defer db.Close()
	exec(t, db, "CREATE TABLE c (id INT, n INT)")
	exec(t, db, "INSERT INTO c VALUES (1, 0)")
	const workers, each = 8, 25
	var ok, failed atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				_, err := db.Exec("UPDATE c SET n = n + 1 WHERE id = 1")
				switch {
				case err == nil:
					ok.Add(1)
				case errors.Is(err, transaction.ErrSerialization):
					failed.Add(1)
				default:
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	t.Logf("%d committed, %d failed after retries", ok.Load(), failed.Load())
	if got := scalar(t, db, "SELECT n FROM c"); got != fmt.Sprint(ok.Load()) {
		t.Fatalf("counter %s, but %d updates committed", got, ok.Load())
	}
	if got := scalar(t, db, "SELECT COUNT(*) FROM c"); got != "1" {
		t.Fatalf("%s visible versions of the row", got)
	}
	if ok.Load()+failed.Load() != workers*each || ok.Load() == 0 {
		t.Fatalf("%d committed + %d failed of %d", ok.Load(), failed.Load(), workers*each)
	}
}
