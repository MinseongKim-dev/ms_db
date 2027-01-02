package studio

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/MinseongKim-dev/ms_db/vfs"
)

// Studio v0 completion criterion, applied to a stopped engine: what the
// Studio shows still matches the engine's real state. After a failed write
// or fsync the engine refuses every commit (fail-stop); the Studio must
// say so instead of showing healthy counters, must keep sending frames,
// and must offer the way back (reopen, which runs recovery).

// stopEngine makes the next fsync of demo.tbl fail and runs a checkpoint,
// which stops the engine.
func stopEngine(t *testing.T, e *Engine, fs *vfs.FaultFS) {
	t.Helper()
	fs.Inject(&vfs.Rule{Op: vfs.OpSync, File: "demo.tbl", Times: 1})
	if err := e.Checkpoint(); err == nil {
		t.Fatal("checkpoint succeeded although its table fsync failed")
	}
}

func nextFrame(t *testing.T, frames <-chan []byte) Frame {
	t.Helper()
	select {
	case raw := <-frames:
		var f Frame
		if err := json.Unmarshal(raw, &f); err != nil {
			t.Fatal(err)
		}
		return f
	case <-time.After(3 * time.Second):
		t.Fatal("no frame within 3s")
		return Frame{}
	}
}

// TestStoppedEngineIsShownAndReopenRecovers runs on a user's database
// (--data), where reset is refused, so reopen is the only way back.
func TestStoppedEngineIsShownAndReopenRecovers(t *testing.T) {
	fs := vfs.NewFaultFS()
	e, err := NewEngine(Config{Dir: t.TempDir(), PoolSize: 8, LeafMax: 4, FS: fs})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close() // must not panic on a DB that failed to close
	h := NewHub(e, 10*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.Run(ctx)
	frames, unsubscribe := h.Subscribe()
	defer unsubscribe()

	mustApply(t, e, Command{Op: "insert_range", From: 1, To: 100})
	if s, _ := e.State(); s.Engine.State != "running" {
		t.Fatalf("engine %+v before the fault", s.Engine)
	}
	stopEngine(t, e, fs)

	s, err := e.State()
	if err != nil || s.Engine.State != "stopped" || !strings.Contains(s.Engine.Error, "fsync") {
		t.Fatalf("after a failed fsync: engine %+v, err %v; want stopped with the fsync error", s.Engine, err)
	}
	// Frames keep coming and carry the stop.
	for f := nextFrame(t, frames); f.State == nil || f.State.Engine.State != "stopped"; f = nextFrame(t, frames) {
	}
	if r := e.SQL("INSERT INTO demo VALUES (5000, 1)"); r.Error == "" {
		t.Fatal("an insert succeeded on a stopped engine")
	}
	if _, err := e.Apply(Command{Op: "reset"}); err == nil {
		t.Fatal("reset wiped a non-scratch database")
	}
	if s, _ := e.State(); s.Engine.State != "stopped" {
		t.Fatalf("refused reset changed the engine to %+v", s.Engine)
	}

	r, err := e.Apply(Command{Op: "reopen"})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if r.Recovery == nil {
		t.Fatal("reopen did not report what recovery did")
	}
	if !strings.Contains(r.CloseError, "fsync") {
		t.Errorf("reopen hid the close error of the stopped engine: %q", r.CloseError)
	}
	s, _ = e.State()
	if s.Engine.State != "running" || s.Stats.Keys != 100 {
		t.Fatalf("after reopen: engine %+v, %d keys; want running with the 100 acknowledged rows", s.Engine, s.Stats.Keys)
	}
	mustApply(t, e, Command{Op: "insert_range", From: 101, To: 110})
	if s, _ := e.State(); s.Stats.Keys != 110 {
		t.Fatalf("%d keys after inserting on the reopened engine", s.Stats.Keys)
	}
}

// TestResetAfterStop: on the scratch database reset also brings a stopped
// engine back (it used to leave a closed DB behind: every later call
// failed, frames stopped, and Close panicked closing it twice).
func TestResetAfterStop(t *testing.T) {
	fs := vfs.NewFaultFS()
	e, err := NewEngine(Config{Dir: t.TempDir(), Scratch: true, PoolSize: 8, LeafMax: 4, FS: fs})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	mustApply(t, e, Command{Op: "insert_range", From: 1, To: 50})
	stopEngine(t, e, fs)
	mustApply(t, e, Command{Op: "reset"})
	s, err := e.State()
	if err != nil || s.Engine.State != "running" || s.Stats.Keys != 0 {
		t.Fatalf("after reset: engine %+v, %d keys, err %v", s.Engine, s.Stats.Keys, err)
	}
	mustApply(t, e, Command{Op: "insert_range", From: 1, To: 5})
}

// TestFailedReopenKeepsStudioUsable: when the database cannot be opened
// again, the Studio shows it as closed, with the reason, in every frame;
// nothing panics; and a later reopen, once the cause is fixed, works.
func TestFailedReopenKeepsStudioUsable(t *testing.T) {
	dir := t.TempDir()
	e, err := NewEngine(Config{Dir: dir, PoolSize: 8, LeafMax: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	h := NewHub(e, 10*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.Run(ctx)
	frames, unsubscribe := h.Subscribe()
	defer unsubscribe()
	mustApply(t, e, Command{Op: "insert_range", From: 1, To: 20})

	format := filepath.Join(dir, "FORMAT")
	good, err := os.ReadFile(format)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(format, []byte("999\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Apply(Command{Op: "reopen"}); err == nil {
		t.Fatal("reopen succeeded with an incompatible FORMAT file")
	}
	s, err := e.State()
	if err != nil || s.Engine.State != "closed" || !strings.Contains(s.Engine.Error, "FORMAT") {
		t.Fatalf("after a failed reopen: engine %+v, err %v", s.Engine, err)
	}
	for f := nextFrame(t, frames); f.State == nil || f.State.Engine.State != "closed"; f = nextFrame(t, frames) {
	}
	if r := e.SQL("SELECT COUNT(*) FROM demo"); !strings.Contains(r.Error, "FORMAT") {
		t.Fatalf("console on a closed engine: %+v", r)
	}
	if err := e.Checkpoint(); err == nil {
		t.Fatal("checkpoint succeeded with no database")
	}

	if err := os.WriteFile(format, good, 0o644); err != nil {
		t.Fatal(err)
	}
	if r := mustApply(t, e, Command{Op: "reopen"}); r.CloseError != "" {
		t.Errorf("reopen from a closed engine reported a close error: %q", r.CloseError)
	}
	if s, _ := e.State(); s.Engine.State != "running" || s.Stats.Keys != 20 {
		t.Fatalf("after fixing FORMAT and reopening: engine %+v, %d keys", s.Engine, s.Stats.Keys)
	}
}

// TestQueryRunsOutsideConsoleSession: the time-travel panel reads in the
// background; it used to go through the console's session, so with a
// BEGIN open in the console its AS OF query failed and aborted the user's
// transaction.
func TestQueryRunsOutsideConsoleSession(t *testing.T) {
	e := newTestEngine(t)
	mustApply(t, e, Command{Op: "insert_range", From: 1, To: 10})
	past := e.SQL("SELECT COUNT(*) FROM demo").CommitCSN
	for _, q := range []string{"BEGIN", "UPDATE demo SET v = 0 WHERE k = 1"} {
		if r := e.SQL(q); r.Error != "" {
			t.Fatalf("%s: %s", q, r.Error)
		}
	}
	r := e.Query("SELECT COUNT(*) FROM demo AS OF " + itoa(past))
	if r.Error != "" || len(r.Rows) != 1 || r.Rows[0][0] != "10" {
		t.Fatalf("time-travel query during a console transaction: %+v", r)
	}
	if !r.InTxn {
		t.Error("Query should still report that the console has a transaction open")
	}
	if c := e.SQL("COMMIT"); c.Error != "" || c.CommitCSN == 0 {
		t.Fatalf("console transaction was disturbed by the time-travel query: %+v", c)
	}
	if w := e.Query("INSERT INTO demo VALUES (99, 1)"); w.Error == "" {
		t.Fatal("Query ran a write")
	}
}

func itoa(n uint64) string { return strconv.FormatUint(n, 10) }
