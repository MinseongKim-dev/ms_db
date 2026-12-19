package studio

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Studio v0 completion criterion (backend side): what the Studio shows
// matches the engine's real state within a second, and a slow or vanished
// browser never slows the engine down.

func newTestEngine(t *testing.T) *Engine {
	t.Helper()
	e, err := NewEngine(Config{Dir: t.TempDir(), Scratch: true, PoolSize: 8, LeafMax: 4, InternalMax: 4, BusBuffer: 1 << 14})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	return e
}

func mustApply(t *testing.T, e *Engine, c Command) Result {
	t.Helper()
	r, err := e.Apply(c)
	if err != nil {
		t.Fatalf("Apply(%+v): %v", c, err)
	}
	return r
}

func leafKeys(s State) []int64 {
	var keys []int64
	for _, n := range s.Tree.Nodes {
		if n.Leaf {
			keys = append(keys, n.Keys...)
		}
	}
	return keys
}

func TestEngineWorkload(t *testing.T) {
	e := newTestEngine(t)
	r := mustApply(t, e, Command{Op: "insert_range", From: 1, To: 200})
	if r.Applied != 200 {
		t.Fatalf("insert_range applied %d, want 200", r.Applied)
	}
	// Re-inserting existing keys is skipped, not an error.
	if r := mustApply(t, e, Command{Op: "insert_range", From: 150, To: 210}); r.Applied != 10 {
		t.Fatalf("overlapping insert applied %d, want 10", r.Applied)
	}
	s, err := e.State()
	if err != nil {
		t.Fatal(err)
	}
	if got := leafKeys(s); len(got) != 210 || got[0] != 1 || got[209] != 210 {
		t.Fatalf("tree holds %d keys (first %v)", len(got), got[:1])
	}
	if s.Stats.Keys != 210 || s.Tree.Height < 3 || len(s.Pool) != 8 {
		t.Fatalf("stats %+v height %d pool %d", s.Stats, s.Tree.Height, len(s.Pool))
	}

	if r := mustApply(t, e, Command{Op: "delete_random", Count: 60}); r.Applied != 60 {
		t.Fatalf("delete_random applied %d", r.Applied)
	}
	mustApply(t, e, Command{Op: "insert_random", Count: 30})
	s, _ = e.State()
	// MVCC: a DELETE stamps the version, it does not remove it, so the
	// index keeps all 240 versions while 180 rows are visible.
	if len(leafKeys(s)) != 240 || s.Stats.Keys != 180 {
		t.Fatalf("after deletes/inserts: %d entries in tree, stats %d", len(leafKeys(s)), s.Stats.Keys)
	}
	if s.Txn.Committed == 0 || s.WAL.Flushes == 0 || len(s.Heap) != 8 {
		t.Fatalf("txn %+v wal %+v heap frames %d", s.Txn, s.WAL, len(s.Heap))
	}

	mustApply(t, e, Command{Op: "reset"})
	s, _ = e.State()
	if len(leafKeys(s)) != 0 || s.Tree.Height != 1 || s.Stats.Keys != 0 {
		t.Fatalf("reset left %d keys, height %d", len(leafKeys(s)), s.Tree.Height)
	}
	if _, err := e.Apply(Command{Op: "explode"}); err == nil {
		t.Fatal("unknown op accepted")
	}
}

// TestFramesAccountForEveryEvent reads every frame and checks that the
// per-kind counts, plus what the bus dropped, add up to every event emitted.
func TestFramesAccountForEveryEvent(t *testing.T) {
	e := newTestEngine(t)
	h := NewHub(e, 20*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.Run(ctx)
	frames, unsubscribe := h.Subscribe()
	defer unsubscribe()

	mustApply(t, e, Command{Op: "insert_range", From: 1, To: 300})
	mustApply(t, e, Command{Op: "delete_random", Count: 150})
	want := e.Bus().LastSeq()

	total := 0
	var last Frame
	deadline := time.After(3 * time.Second)
	for uint64(total)+last.Dropped < want {
		select {
		case raw := <-frames:
			var f Frame
			if err := json.Unmarshal(raw, &f); err != nil {
				t.Fatal(err)
			}
			for _, n := range f.Counts {
				total += n
			}
			last = f
		case <-deadline:
			t.Fatalf("frames counted %d + dropped %d events, bus emitted %d", total, last.Dropped, want)
		}
	}
	if uint64(total)+last.Dropped != want {
		t.Fatalf("frames counted %d + dropped %d, want %d", total, last.Dropped, want)
	}
	if last.State == nil || last.State.Stats.Keys != 150 {
		t.Fatal("last frame does not carry the current state")
	}
}

// TestSlowClientNeverBlocksEngine attaches a subscriber that never reads and
// checks that a large workload still finishes promptly.
func TestSlowClientNeverBlocksEngine(t *testing.T) {
	e := newTestEngine(t)
	h := NewHub(e, time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.Run(ctx)
	_, unsubscribe := h.Subscribe() // never read
	defer unsubscribe()

	done := make(chan struct{})
	go func() {
		mustApply(t, e, Command{Op: "insert_range", From: 1, To: 10000})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("workload stalled behind a slow subscriber")
	}
	time.Sleep(20 * time.Millisecond)
	if h.ClientDrops() == 0 {
		t.Fatal("expected frames to be dropped for the slow subscriber")
	}
}

func TestHTTPAPI(t *testing.T) {
	e := newTestEngine(t)
	h := NewHub(e, 20*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.Run(ctx)
	srv := httptest.NewServer(NewServer(e, h))
	defer srv.Close()

	// Workload.
	body := bytes.NewBufferString(`{"op":"insert_range","from":1,"to":50}`)
	resp, err := http.Post(srv.URL+"/api/workload", "application/json", body)
	if err != nil {
		t.Fatal(err)
	}
	var r Result
	json.NewDecoder(resp.Body).Decode(&r)
	resp.Body.Close()
	if resp.StatusCode != 200 || r.Applied != 50 {
		t.Fatalf("workload: status %d result %+v", resp.StatusCode, r)
	}
	bad, _ := http.Post(srv.URL+"/api/workload", "application/json", bytes.NewBufferString(`{"op":"nope"}`))
	if bad.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad op: status %d", bad.StatusCode)
	}
	bad.Body.Close()

	// SQL console.
	resp, err = http.Post(srv.URL+"/api/sql", "application/json", bytes.NewBufferString(`{"sql":"SELECT COUNT(*) FROM demo WHERE k >= 10"}`))
	if err != nil {
		t.Fatal(err)
	}
	var sr SQLResult
	json.NewDecoder(resp.Body).Decode(&sr)
	resp.Body.Close()
	if sr.Error != "" || len(sr.Rows) != 1 || sr.Rows[0][0] != "41" || !strings.HasPrefix(sr.Plan, "index demo_k") {
		t.Fatalf("sql: %+v", sr)
	}

	// Snapshot.
	resp, err = http.Get(srv.URL + "/api/snapshot")
	if err != nil {
		t.Fatal(err)
	}
	var s State
	json.NewDecoder(resp.Body).Decode(&s)
	resp.Body.Close()
	if s.Stats.Keys != 50 || len(leafKeys(s)) != 50 {
		t.Fatalf("snapshot: %+v", s.Stats)
	}

	// Event stream: the first frame arrives at once and carries state.
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/api/events", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("content type %q", ct)
	}
	line := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 1<<20), 1<<22)
		for sc.Scan() {
			if strings.HasPrefix(sc.Text(), "data: ") {
				line <- strings.TrimPrefix(sc.Text(), "data: ")
				return
			}
		}
	}()
	select {
	case l := <-line:
		var f Frame
		if err := json.Unmarshal([]byte(l), &f); err != nil {
			t.Fatal(err)
		}
		if f.State == nil || f.State.Stats.Keys != 50 {
			t.Fatal("first SSE frame lacks current state")
		}
	case <-time.After(time.Second):
		t.Fatal("no SSE frame within a second")
	}

	// Static UI (stub page without the studioui build tag).
	resp, err = http.Get(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("index: status %d", resp.StatusCode)
	}
}

// BenchmarkState measures how long one hub snapshot holds the engine lock,
// i.e. the most a single frame can delay a workload operation.
func BenchmarkState(b *testing.B) {
	e, err := NewEngine(Config{Dir: b.TempDir(), Scratch: true, PoolSize: 16, LeafMax: 4, InternalMax: 4})
	if err != nil {
		b.Fatal(err)
	}
	defer e.Close()
	if _, err := e.Apply(Command{Op: "insert_range", From: 1, To: 2000}); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := e.State(); err != nil {
			b.Fatal(err)
		}
	}
}

// TestSQLConsole: the console runs real SQL in one session, so BEGIN ...
// COMMIT spans requests; it reports the access path the planner picked;
// and changes made through it are reflected in the workload's view.
func TestSQLConsole(t *testing.T) {
	e := newTestEngine(t)
	mustApply(t, e, Command{Op: "insert_range", From: 1, To: 20})
	if r := e.SQL("SELECT v FROM demo WHERE k = 5"); r.Error != "" || r.Plan != "index demo_k [5, 5]" || len(r.Rows) != 1 || r.Rows[0][0] != "5" {
		t.Fatalf("indexed select: %+v", r)
	}
	if r := e.SQL("SELECT COUNT(*) FROM demo WHERE v + 0 > 10"); r.Plan != "seq" || r.Rows[0][0] != "10" {
		t.Fatalf("seq select: %+v", r)
	}
	if r := e.SQL("BEGIN"); r.Error != "" || !r.InTxn {
		t.Fatalf("BEGIN: %+v", r)
	}
	e.SQL("DELETE FROM demo WHERE k <= 5")
	if s, _ := e.State(); !s.InTxn || s.Txn.Active != 1 {
		t.Fatalf("open transaction not shown: inTxn %v txn %+v", s.InTxn, s.Txn)
	}
	if r := e.SQL("COMMIT"); r.Error != "" || r.InTxn || r.CommitCSN == 0 {
		t.Fatalf("COMMIT: %+v", r)
	}
	if s, _ := e.State(); s.Stats.Keys != 15 || s.Txn.Active != 0 {
		t.Fatalf("after console delete: %d keys, txn %+v", s.Stats.Keys, s.Txn)
	}
	if r := e.SQL("SELEC nonsense"); r.Error == "" {
		t.Fatal("syntax error not reported")
	}
	if r := e.SQL("CREATE TABLE t2 (a INT)"); r.Error != "" {
		t.Fatal(r.Error)
	}
	s, _ := e.State()
	names := []string{}
	for _, tb := range s.Tables {
		names = append(names, tb.Name+fmt.Sprint(tb.Indexes))
	}
	if got := strings.Join(names, ","); got != "demo[demo_k],t2[]" {
		t.Fatalf("tables %s", got)
	}
	before := e.DB().WAL().Checkpoints
	if err := e.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if s, _ := e.State(); s.WAL.Checkpoints != before+1 || s.WAL.Bytes != 0 {
		t.Fatalf("checkpoint: %+v", s.WAL)
	}
}

// TestResetOnlyWipesScratch: a Studio opened on a user's database must not
// delete it.
func TestResetOnlyWipesScratch(t *testing.T) {
	e, err := NewEngine(Config{Dir: t.TempDir(), PoolSize: 8, LeafMax: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	mustApply(t, e, Command{Op: "insert_range", From: 1, To: 5})
	if _, err := e.Apply(Command{Op: "reset"}); err == nil {
		t.Fatal("reset wiped a non-scratch database")
	}
	if s, _ := e.State(); s.Stats.Keys != 5 {
		t.Fatalf("keys %d after refused reset", s.Stats.Keys)
	}
}

// TestClusterWatch: nodes are polled through their /status; one that does
// not answer is shown as down instead of breaking the Studio.
func TestClusterWatch(t *testing.T) {
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"id": 0, "term": 3, "role": "leader", "commitIndex": 7, "logLen": 7, "lastCSN": 4})
	}))
	defer node.Close()
	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close()
	e, err := NewEngine(Config{Dir: t.TempDir(), Scratch: true, PoolSize: 8, LeafMax: 4, Watch: []string{node.URL, dead.URL}})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	deadline := time.Now().Add(3 * time.Second)
	for {
		s, err := e.State()
		if err != nil {
			t.Fatal(err)
		}
		if len(s.Cluster) == 2 && s.Cluster[0].Up && s.Cluster[0].Term == 3 && s.Cluster[0].Role == "leader" && !s.Cluster[1].Up {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("cluster view %+v", s.Cluster)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
