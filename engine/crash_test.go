package engine

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/MinseongKim-dev/ms_db/execution"
	"github.com/MinseongKim-dev/ms_db/storage"
	"github.com/MinseongKim-dev/ms_db/transaction"
)

// tiny pools force dirty pages out to disk mid-transaction, so recovery
// has both redo (committed work still in memory) and undo (uncommitted
// work already on disk) to do.
var tinyPool = &execution.Options{PoolSize: 3}

func mustOpen(t *testing.T, dir string) *DB {
	t.Helper()
	db, err := Open(dir, tinyPool)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func dump(t *testing.T, db *DB) string {
	t.Helper()
	res, err := db.Exec("SELECT k, v FROM kv ORDER BY k")
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, r := range res.Rows {
		fmt.Fprintf(&b, "%s=%s ", r[0], r[1])
	}
	return b.String()
}

func modelString(m map[int]int) string {
	keys := make([]int, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "%d=%d ", k, m[k])
	}
	return b.String()
}

type op struct {
	kind string // "ins", "upd", "del"
	k, v int
}

type openTx struct {
	tx   *execution.Tx
	own  map[int]int // keys this tx inserted and still has, with values
	ops  []op
	dead bool
}

func apply(m map[int]int, ops []op) {
	for _, o := range ops {
		switch o.kind {
		case "ins", "upd":
			m[o.k] = o.v
		case "del":
			delete(m, o.k)
		}
	}
}

// TestCrashRecoveryMatchesModel is the Phase 4 fault-injection test. Each
// seed runs a random interleaving of explicit transactions (each working on
// keys it inserted itself) and autocommit statements, then crashes at a
// random step: the process state is dropped without flushing buffer pools
// or the log buffer. After recovery the table must hold exactly the effect
// of the transactions whose commit was acknowledged, nothing from the rest.
// It then crashes again straight after recovery and checks again, and
// finally closes cleanly and reopens.
func TestCrashRecoveryMatchesModel(t *testing.T) {
	for seed := int64(0); seed < 40; seed++ {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			r := rand.New(rand.NewSource(seed))
			dir := t.TempDir()
			db := mustOpen(t, dir)
			if _, err := db.Exec("CREATE TABLE kv (k INT, v INT)"); err != nil {
				t.Fatal(err)
			}
			committed := map[int]int{}
			nextKey := 0
			var txs []*openTx
			steps := 20 + r.Intn(120)

			for step := 0; step < steps; step++ {
				switch c := r.Intn(10); {
				case c < 2: // begin
					txs = append(txs, &openTx{tx: db.Begin(), own: map[int]int{}})
				case c < 6 && len(txs) > 0: // statement in an open tx
					o := txs[r.Intn(len(txs))]
					if o.dead {
						continue
					}
					var q string
					var rec op
					if len(o.own) == 0 || r.Intn(3) == 0 {
						nextKey++
						rec = op{"ins", nextKey, r.Intn(1000)}
						q = fmt.Sprintf("INSERT INTO kv VALUES (%d, %d)", rec.k, rec.v)
					} else {
						var k int
						for k = range o.own {
							break
						}
						if r.Intn(3) == 0 {
							rec = op{"del", k, 0}
							q = fmt.Sprintf("DELETE FROM kv WHERE k = %d", k)
						} else {
							rec = op{"upd", k, r.Intn(1000)}
							q = fmt.Sprintf("UPDATE kv SET v = %d WHERE k = %d", rec.v, k)
						}
					}
					if _, err := o.tx.Exec(q); err != nil {
						if !errors.Is(err, transaction.ErrSerialization) {
							t.Fatalf("%s: %v", q, err)
						}
						o.dead = true
						continue
					}
					o.ops = append(o.ops, rec)
					if rec.kind == "del" {
						delete(o.own, rec.k)
					} else {
						o.own[rec.k] = rec.v
					}
				case c < 8 && len(txs) > 0: // finish an open tx
					i := r.Intn(len(txs))
					o := txs[i]
					txs = append(txs[:i], txs[i+1:]...)
					if o.dead || r.Intn(4) == 0 {
						o.tx.Rollback()
						continue
					}
					if err := o.tx.Commit(); err == nil {
						apply(committed, o.ops)
					} else if !errors.Is(err, transaction.ErrSerialization) {
						t.Fatalf("commit: %v", err)
					}
				default: // autocommit insert
					nextKey++
					v := r.Intn(1000)
					if _, err := db.Exec(fmt.Sprintf("INSERT INTO kv VALUES (%d, %d)", nextKey, v)); err == nil {
						committed[nextKey] = v
					} else if !errors.Is(err, transaction.ErrSerialization) {
						t.Fatal(err)
					}
				}
			}
			want := modelString(committed)

			// Crash: drop db and every open tx on the floor, and tear one
			// page of the table file as if the crash hit mid-write.
			tearPage(t, filepath.Join(dir, "kv.tbl"), r)
			crash(db)
			db = mustOpen(t, dir)
			if got := dump(t, db); got != want {
				t.Fatalf("after crash recovery:\n got  %s\n want %s\n report %+v", got, want, db.Recovery)
			}
			// Crash again immediately after recovery.
			crash(db)
			db = mustOpen(t, dir)
			if got := dump(t, db); got != want {
				t.Fatalf("after second crash:\n got  %s\n want %s", got, want)
			}
			// The database keeps working, and a clean close keeps it all.
			if _, err := db.Exec("INSERT INTO kv VALUES (-1, -1)"); err != nil {
				t.Fatal(err)
			}
			committed[-1] = -1
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = mustOpen(t, dir)
			defer db.Close()
			if got := dump(t, db); got != modelString(committed) {
				t.Fatalf("after clean reopen:\n got  %s\n want %s", got, modelString(committed))
			}
			if db.Recovery.Records != 0 {
				t.Fatalf("clean shutdown left %d log records", db.Recovery.Records)
			}
		})
	}
}

// A committed transaction whose pages never left the buffer pool survives
// a crash only through redo. Without the WAL flush at commit this fails.
func TestCommittedWorkSurvivesWithoutPageFlush(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, &execution.Options{PoolSize: 64}) // nothing gets evicted
	if err != nil {
		t.Fatal(err)
	}
	db.Exec("CREATE TABLE kv (k INT, v INT)")
	for i := 0; i < 50; i++ {
		if _, err := db.Exec(fmt.Sprintf("INSERT INTO kv VALUES (%d, %d)", i, i*i)); err != nil {
			t.Fatal(err)
		}
	}
	crash(db)
	db, err = Open(dir, nil) // crash: buffer pool never flushed
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	res, err := db.Exec("SELECT COUNT(*), SUM(v) FROM kv")
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(res.Rows[0][0], " ", res.Rows[0][1]); got != "50 40425" {
		t.Fatalf("after crash: %s, want 50 40425", got)
	}
	if db.Recovery.Redone == 0 {
		t.Fatal("recovery redid nothing; the test did not exercise redo")
	}
}

// tearPage overwrites the second half of a random page of file with
// garbage, bypassing the checksum: what a crash in the middle of a 4KB
// write leaves behind.
func tearPage(t *testing.T, file string, r *rand.Rand) {
	t.Helper()
	fi, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	pages := fi.Size() / storage.PageSize
	if pages == 0 {
		return
	}
	f, err := os.OpenFile(file, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	junk := make([]byte, storage.PageSize/2)
	r.Read(junk)
	off := r.Int63n(pages)*storage.PageSize + storage.PageSize/2
	if _, err := f.WriteAt(junk, off); err != nil {
		t.Fatal(err)
	}
}

// A crash right after a database and a table were created, before any
// commit, must leave something that opens, with the table still there.
func TestCrashRightAfterCreate(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	if _, err := db.Exec("CREATE TABLE kv (k INT, v INT)"); err != nil {
		t.Fatal(err)
	}
	crash(db)
	db = mustOpen(t, dir) // crash
	defer db.Close()
	if got := dump(t, db); got != "" {
		t.Fatalf("new table not empty: %q", got)
	}
}

// A crash between allocating a new table file's pages and logging its
// initialization leaves zero pages behind with no catalog entry. Creating
// the table again must reinitialize the file, not report it as corrupt.
func TestUninitializedHeapFileIsReinitialized(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	dm, err := storage.OpenDiskManager(filepath.Join(dir, "kv.tbl"))
	if err != nil {
		t.Fatal(err)
	}
	dm.AllocatePage()
	dm.AllocatePage()
	dm.Close()

	db = mustOpen(t, dir)
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE kv (k INT, v INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO kv VALUES (1, 1)"); err != nil {
		t.Fatal(err)
	}
	if got := dump(t, db); got != "1=1 " {
		t.Fatalf("got %q", got)
	}
}

func TestPoolTooSmallIsRejected(t *testing.T) {
	if _, err := Open(t.TempDir(), &execution.Options{PoolSize: 2}); err == nil {
		t.Fatal("pool of 2 frames accepted; appending a heap page pins 3")
	}
}

// crash simulates the process dying: nothing is flushed or closed, but the
// OS releases the directory lock, as it would for a dead process.
func crash(db *DB) {
	if db != nil && db.lock != nil {
		db.lock.Close()
	}
}

// Two live opens of one directory must not both run recovery and append
// to the same log.
func TestDirectoryLock(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	defer db.Close()
	if _, err := Open(dir, nil); err == nil {
		t.Fatal("second Open of a directory in use succeeded")
	}
}

// A directory whose log still needs recovery must not be opened without
// it: pages written outside the log would make later redo replay over
// diverged pages.
func TestPlainOpenRefusesUnrecoveredDir(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	db.Exec("CREATE TABLE kv (k INT, v INT)")
	db.Exec("INSERT INTO kv VALUES (1, 1)")
	crash(db)
	if _, err := execution.Open(dir, nil); err == nil {
		t.Fatal("execution.Open accepted a directory with an unrecovered log")
	}
}

// TestIndexRebuiltAfterCrash: an index is derived data rebuilt at every
// open, so after a crash (with a loser transaction undone by ARIES) a
// lookup through it returns exactly what a full scan returns.
func TestIndexRebuiltAfterCrash(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	for _, q := range []string{
		"CREATE TABLE kv (k INT, v INT)",
		"CREATE INDEX kv_k ON kv (k)",
		"INSERT INTO kv VALUES (1, 10), (2, 20), (3, 30)",
		"UPDATE kv SET k = 7 WHERE k = 2",
		"DELETE FROM kv WHERE k = 3",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	loser := db.Begin() // in flight at the crash: undone by recovery
	if _, err := loser.Exec("INSERT INTO kv VALUES (9, 90), (1, 11)"); err != nil {
		t.Fatal(err)
	}
	crash(db)
	db = mustOpen(t, dir)
	defer db.Close()
	for q, want := range map[string]string{
		"SELECT k, v FROM kv WHERE k = 1 ORDER BY v":     "1=10 ",
		"SELECT k, v FROM kv WHERE k = 7":                "7=20 ",
		"SELECT k, v FROM kv WHERE k >= 2 ORDER BY k":    "7=20 ",
		"SELECT k, v FROM kv WHERE k = 9":                "",
		"SELECT k, v FROM kv WHERE k + 0 > 0 ORDER BY k": "1=10 7=20 ",
	} {
		res, err := db.Exec(q)
		if err != nil {
			t.Fatal(err)
		}
		var b strings.Builder
		for _, r := range res.Rows {
			fmt.Fprintf(&b, "%s=%s ", r[0], r[1])
		}
		if b.String() != want {
			t.Errorf("%s: %q, want %q", q, b.String(), want)
		}
	}
	if len(db.Catalog().Indexes()) != 1 {
		t.Fatal("index definition did not survive the crash")
	}
}
