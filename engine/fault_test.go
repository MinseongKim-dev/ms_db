package engine

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/MinseongKim-dev/ms_db/execution"
	"github.com/MinseongKim-dev/ms_db/transaction"
	"github.com/MinseongKim-dev/ms_db/vfs"
)

// faultCases are the ways the disk fails in TestDiskFaultsMatchCriterion:
// a write (whole or torn short) or an fsync of each durable file, and the
// two directory steps of a checkpoint.
//
// maxAfter bounds how many matching operations succeed before the fault:
// table fsyncs and the directory steps happen only at checkpoints, which
// are rare, so they fail early or not at all.
var faultCases = []struct {
	name     string
	rule     vfs.Rule
	maxAfter int
}{
	{"WAL write", vfs.Rule{Op: vfs.OpWrite, File: "WAL"}, 25},
	{"WAL short write", vfs.Rule{Op: vfs.OpWrite, File: "WAL", Short: true}, 25},
	{"WAL fsync", vfs.Rule{Op: vfs.OpSync, File: "WAL"}, 25},
	{"TXNLOG write", vfs.Rule{Op: vfs.OpWrite, File: "TXNLOG"}, 25},
	{"TXNLOG short write", vfs.Rule{Op: vfs.OpWrite, File: "TXNLOG", Short: true}, 25},
	{"TXNLOG fsync", vfs.Rule{Op: vfs.OpSync, File: "TXNLOG"}, 25},
	{"table write", vfs.Rule{Op: vfs.OpWrite, File: "kv.tbl"}, 8},
	{"table fsync", vfs.Rule{Op: vfs.OpSync, File: "kv.tbl"}, 2},
	{"checkpoint rename", vfs.Rule{Op: vfs.OpRename, File: "WAL"}, 2},
	{"checkpoint dir fsync", vfs.Rule{Op: vfs.OpSyncDir}, 2},
}

func openFS(t *testing.T, dir string, fs vfs.FS) *DB {
	t.Helper()
	db, err := Open(dir, &execution.Options{PoolSize: 3, FS: fs})
	if err != nil {
		t.Fatal(err)
	}
	db.SetCheckpointBytes(0) // checkpoints only where the workload asks: one goroutine does all I/O
	return db
}

// effect is what a transaction's ops leave on its own keys: the final
// value, or absent (-1 marks a key it inserted and deleted again).
func effect(ops []op) map[int]int {
	m := map[int]int{}
	for _, o := range ops {
		switch o.kind {
		case "ins", "upd":
			m[o.k] = o.v
		case "del":
			m[o.k] = -1
		}
	}
	return m
}

func dumpMap(t *testing.T, db *DB) map[int]int {
	t.Helper()
	res, err := db.Exec("SELECT k, v FROM kv")
	if err != nil {
		t.Fatal(err)
	}
	m := map[int]int{}
	for _, r := range res.Rows {
		k, _ := strconv.Atoi(fmt.Sprint(r[0]))
		v, _ := strconv.Atoi(fmt.Sprint(r[1]))
		if _, dup := m[k]; dup {
			t.Fatalf("key %d appears twice", k)
		}
		m[k] = v
	}
	return m
}

// TestDiskFaultsMatchCriterion is the F4 fault-injection test. Completion
// criterion (chosen by the user): "if a write or an fsync fails, no commit
// is acknowledged after it, and after reopening exactly the acknowledged
// content is there."
//
// Each seed picks one fault case, when it fires (after a random number of
// matching operations) and whether the disk then recovers (one failure)
// or keeps failing. It runs the crash test's workload of explicit
// transactions, autocommit inserts and checkpoints, on one goroutine so
// the seed reproduces the run exactly, and keeps going for 30 steps after
// the fault. Then the machine crashes: FaultFS keeps what was fsynced and
// a random part (some of it torn) of what was not, and the database is
// reopened on a healthy disk.
//
// Checked:
//  1. Once a fault has fired, no Commit or autocommit Exec returns success.
//  2. After reopening, every acknowledged commit is there with its values;
//     nothing from transactions that rolled back or never committed is.
//  3. A commit that failed after the fault has an unknown outcome (its
//     record may have reached the disk): it must be there entirely or not
//     at all, and a second crash must not change which.
func TestDiskFaultsMatchCriterion(t *testing.T) {
	fired, unknownKept := 0, 0
	defer func() {
		t.Logf("faults fired in %d seeds; %d failed commits survived as committed", fired, unknownKept)
		if !t.Failed() && fired < 55 {
			t.Errorf("model too weak: faults fired in only %d of 60 seeds", fired)
		}
	}()
	for seed := int64(0); seed < 60; seed++ {
		fc := faultCases[int(seed)%len(faultCases)]
		t.Run(fmt.Sprintf("seed%d/%s", seed, strings.ReplaceAll(fc.name, " ", "_")), func(t *testing.T) {
			r := rand.New(rand.NewSource(seed))
			fs := vfs.NewFaultFS()
			dir := t.TempDir()
			db := openFS(t, dir, fs)
			if _, err := db.Exec("CREATE TABLE kv (k INT, v INT)"); err != nil {
				t.Fatal(err)
			}
			rule := fc.rule
			rule.After = r.Intn(fc.maxAfter)
			if r.Intn(2) == 0 {
				rule.Times = 1 // the disk recovers: the next try succeeds
			}
			fs.Inject(&rule)

			committed := map[int]int{} // acknowledged
			var unknown [][]op         // commits that failed after the fault
			nextKey := 0
			var txs []*openTx
			firedAt := -1
			// ack checks criterion 1 for an operation that just reported
			// success. It reports only the first violation and lets the
			// run go on, so the reopen still shows whether data was lost.
			acksAfter := 0
			ack := func(what string) {
				if fs.Fired() > 0 {
					if acksAfter == 0 {
						t.Errorf("criterion 1: %s acknowledged after %v", what, fs.Faults()[0])
					}
					acksAfter++
				}
			}
			// failed handles an error: before the fault only a
			// serialization failure is expected.
			failed := func(what string, err error) {
				if fs.Fired() == 0 && !errors.Is(err, transaction.ErrSerialization) {
					t.Fatalf("%s failed with no fault injected: %v", what, err)
				}
			}
			for step := 0; step < 200 && (firedAt < 0 || step < firedAt+30); step++ {
				if firedAt < 0 && fs.Fired() > 0 {
					firedAt = step
				}
				switch c := r.Intn(10); {
				case c < 2:
					txs = append(txs, &openTx{tx: db.Begin(), own: map[int]int{}})
				case c < 6 && len(txs) > 0:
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
						k := pickKey(r, o.own)
						if r.Intn(3) == 0 {
							rec = op{"del", k, 0}
							q = fmt.Sprintf("DELETE FROM kv WHERE k = %d", k)
						} else {
							rec = op{"upd", k, r.Intn(1000)}
							q = fmt.Sprintf("UPDATE kv SET v = %d WHERE k = %d", rec.v, k)
						}
					}
					// Record the op first: a statement that fails after
					// a fault may still have changed pages.
					o.ops = append(o.ops, rec)
					if _, err := o.tx.Exec(q); err != nil {
						failed(q, err)
						o.dead = true
						continue
					}
					if rec.kind == "del" {
						delete(o.own, rec.k)
					} else {
						o.own[rec.k] = rec.v
					}
				case c < 8 && len(txs) > 0:
					i := r.Intn(len(txs))
					o := txs[i]
					txs = append(txs[:i], txs[i+1:]...)
					if o.dead || r.Intn(4) == 0 {
						o.tx.Rollback()
						continue
					}
					if err := o.tx.Commit(); err == nil {
						ack("commit")
						apply(committed, o.ops)
					} else {
						failed("commit", err)
						if fs.Fired() > 0 {
							unknown = append(unknown, o.ops)
						}
					}
				case c == 8 && r.Intn(2) == 0:
					if err := db.Checkpoint(); err != nil {
						failed("checkpoint", err)
					}
				default:
					nextKey++
					rec := op{"ins", nextKey, r.Intn(1000)}
					_, err := db.Exec(fmt.Sprintf("INSERT INTO kv VALUES (%d, %d)", rec.k, rec.v))
					if err == nil {
						ack("autocommit insert")
						committed[rec.k] = rec.v
					} else {
						failed("autocommit insert", err)
						if fs.Fired() > 0 {
							unknown = append(unknown, []op{rec})
						}
					}
				}
			}
			if fs.Fired() == 0 {
				t.Skipf("fault %s (after %d) never fired", fc.name, rule.After)
			}
			fired++
			if acksAfter > 0 {
				t.Logf("%d acknowledgements after the fault in all", acksAfter)
			}

			// Power loss, then a healthy disk.
			crash(db)
			if _, err := fs.Crash(r, 0.5, 0.3); err != nil {
				t.Fatal(err)
			}
			fs.ClearRules()
			db, err := Open(dir, &execution.Options{PoolSize: 3, FS: fs})
			if err != nil {
				t.Fatalf("reopen after %v: %v", fs.Faults()[0], err)
			}
			got := dumpMap(t, db)
			kept := check(t, got, committed, unknown)
			unknownKept += kept

			// A second crash right after recovery keeps the same answer.
			crash(db)
			if _, err := fs.Crash(r, 0.5, 0.3); err != nil {
				t.Fatal(err)
			}
			db, err = Open(dir, &execution.Options{PoolSize: 3, FS: fs})
			if err != nil {
				t.Fatalf("reopen after second crash: %v", err)
			}
			defer db.Close()
			if again := dumpMap(t, db); modelString(again) != modelString(got) {
				t.Fatalf("second crash changed the outcome:\n first  %s\n second %s", modelString(got), modelString(again))
			}
		})
	}
}

// check compares the reopened table with the acknowledged commits and the
// commits of unknown outcome, and returns how many of the latter survived.
func check(t *testing.T, got, committed map[int]int, unknown [][]op) int {
	t.Helper()
	rest := map[int]int{}
	for k, v := range got {
		rest[k] = v
	}
	for _, k := range sortedKeys(committed) {
		v := committed[k]
		g, ok := rest[k]
		if !ok || g != v {
			t.Fatalf("acknowledged key %d=%d is %v after reopen (present %v)\n got  %s\n want %s",
				k, v, g, ok, modelString(got), modelString(committed))
		}
		delete(rest, k)
	}
	kept := 0
	for _, ops := range unknown {
		eff := effect(ops)
		present, absent := 0, 0
		for _, k := range sortedKeys(eff) {
			v := eff[k]
			g, ok := rest[k]
			switch {
			case !ok:
				absent++
			case v != -1 && g == v:
				present++
			default:
				t.Fatalf("failed commit %v: key %d is %d, neither its value nor absent", ops, k, g)
			}
		}
		// A deleted-again key is absent either way; count it with
		// whichever side the rest of the transaction is on.
		if present > 0 && absent > countDeleted(eff) {
			t.Fatalf("failed commit %v survived only in part (%d keys present, %d absent)", ops, present, absent)
		}
		if present > 0 {
			kept++
		}
		for k := range eff {
			delete(rest, k)
		}
	}
	if len(rest) > 0 {
		t.Fatalf("keys %v present after reopen but never committed", sortedKeys(rest))
	}
	return kept
}

func countDeleted(eff map[int]int) int {
	n := 0
	for _, v := range eff {
		if v == -1 {
			n++
		}
	}
	return n
}

func sortedKeys(m map[int]int) []int {
	keys := make([]int, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	return keys
}

// pickKey picks a key of m through r alone (map order is random in Go,
// which would make a seed's run differ between runs).
func pickKey(r *rand.Rand, m map[int]int) int {
	keys := sortedKeys(m)
	return keys[r.Intn(len(keys))]
}

// countRows reopens nothing: it counts kv's rows in db.
func countRows(t *testing.T, db *DB) int {
	t.Helper()
	return len(dumpMap(t, db))
}

// insertN inserts keys from..to-1 with autocommit and returns how many
// were acknowledged.
func insertN(t *testing.T, db *DB, from, to int) int {
	t.Helper()
	n := 0
	for k := from; k < to; k++ {
		if _, err := db.Exec(fmt.Sprintf("INSERT INTO kv VALUES (%d, %d)", k, k)); err == nil {
			n++
		}
	}
	return n
}

// TestTableFsyncFailureThenCheckpoint pins down the "fsyncgate" case: a
// checkpoint whose fsync of a table file fails, then a later checkpoint
// whose fsync succeeds (Linux reports a writeback error once; the pages it
// lost are clean in the cache and the next fsync does not write them).
func TestTableFsyncFailureThenCheckpoint(t *testing.T) {
	fs := vfs.NewFaultFS()
	dir := t.TempDir()
	db := openFS(t, dir, fs)
	if _, err := db.Exec("CREATE TABLE kv (k INT, v INT)"); err != nil {
		t.Fatal(err)
	}
	acked := insertN(t, db, 0, 200)
	fs.Inject(&vfs.Rule{Op: vfs.OpSync, File: "kv.tbl", Times: 1})
	if err := db.Checkpoint(); err == nil {
		t.Fatal("checkpoint succeeded although its table fsync failed")
	}
	if n := insertN(t, db, 200, 201); n != 0 {
		t.Errorf("criterion 1: an insert was acknowledged after the table fsync failed")
		acked += n
	}
	db.Checkpoint() // the disk works again
	crash(db)
	fs.Crash(rand.New(rand.NewSource(1)), 0, 0) // keep only what is durable
	db, err := Open(dir, &execution.Options{PoolSize: 3, FS: fs})
	if err != nil {
		t.Fatalf("criterion 2: reopen failed (%d rows acknowledged): %v", acked, err)
	}
	defer db.Close()
	if got := countRows(t, db); got != acked {
		t.Fatalf("criterion 2: %d rows after reopen, %d acknowledged", got, acked)
	}
}

// TestCheckpointDirSyncFailure: a checkpoint renames the new empty log over
// the old one and then fails to fsync the directory.
func TestCheckpointDirSyncFailure(t *testing.T) {
	fs := vfs.NewFaultFS()
	dir := t.TempDir()
	db := openFS(t, dir, fs)
	if _, err := db.Exec("CREATE TABLE kv (k INT, v INT)"); err != nil {
		t.Fatal(err)
	}
	acked := insertN(t, db, 0, 10)
	fs.Inject(&vfs.Rule{Op: vfs.OpSyncDir, Times: 1})
	if err := db.Checkpoint(); err == nil {
		t.Fatal("checkpoint succeeded although its directory fsync failed")
	}
	if n := insertN(t, db, 10, 20); n != 0 {
		t.Errorf("criterion 1: %d inserts acknowledged after the directory fsync failed", n)
		acked += n
	}
	crash(db)
	fs.Crash(rand.New(rand.NewSource(1)), 0, 0)
	db = openFS(t, dir, fs)
	defer db.Close()
	if got := countRows(t, db); got != acked {
		t.Fatalf("criterion 2: %d rows after reopen, %d acknowledged", got, acked)
	}
}
