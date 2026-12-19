package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// TestClusterOfProcesses runs three real msdb processes talking Raft over
// TCP, writes through the leader's SQL endpoint, kills the leader process,
// keeps writing through the new leader, restarts the dead node and checks
// that every node's answer agrees.
func TestClusterOfProcesses(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs processes")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "msdb")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	const n = 3
	raft, httpA := make([]string, n), make([]string, n)
	for i := 0; i < n; i++ {
		raft[i], httpA[i] = freeAddr(t), freeAddr(t)
	}
	peers := fmt.Sprint(raft[0], ",", raft[1], ",", raft[2])
	procs := make([]*exec.Cmd, n)
	start := func(i int) {
		cmd := exec.Command(bin, "--cluster", peers, "--cluster-id", fmt.Sprint(i),
			"--http", httpA[i], "--data", filepath.Join(dir, fmt.Sprint("node", i)))
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		procs[i] = cmd
	}
	for i := 0; i < n; i++ {
		start(i)
	}
	defer func() {
		for _, p := range procs {
			if p != nil && p.Process != nil {
				p.Process.Kill()
				p.Wait()
			}
		}
	}()

	client := &http.Client{Timeout: 7 * time.Second}
	post := func(i int, q string) (int, sqlResponse) {
		var r sqlResponse
		resp, err := client.Post("http://"+httpA[i]+"/sql", "text/plain", bytes.NewBufferString(q))
		if err != nil {
			return 0, r
		}
		defer resp.Body.Close()
		json.NewDecoder(resp.Body).Decode(&r)
		return resp.StatusCode, r
	}
	// exec retries q on every live node until one leader runs it.
	exec := func(q string, alive []bool) sqlResponse {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			for i := 0; i < n; i++ {
				if !alive[i] {
					continue
				}
				if code, r := post(i, q); code == http.StatusOK {
					return r
				} else if code == http.StatusUnprocessableEntity {
					t.Fatalf("%s: %s", q, r.Error)
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("%s: no leader ran it", q)
		return sqlResponse{}
	}
	alive := []bool{true, true, true}
	exec("CREATE TABLE kv (k INT, v INT)", alive)
	for i := 1; i <= 5; i++ {
		exec(fmt.Sprintf("INSERT INTO kv VALUES (%d, %d)", i, i*10), alive)
	}

	// Find and kill the leader process.
	leader := -1
	for i := 0; i < n && leader < 0; i++ {
		resp, err := client.Get("http://" + httpA[i] + "/status")
		if err != nil {
			continue
		}
		var st map[string]any
		json.NewDecoder(resp.Body).Decode(&st)
		resp.Body.Close()
		if st["leader"] == true {
			leader = i
		}
	}
	if leader < 0 {
		t.Fatal("no node reports being leader")
	}
	procs[leader].Process.Kill()
	procs[leader].Wait()
	alive[leader] = false
	exec("INSERT INTO kv VALUES (6, 60)", alive)

	// Restart it from its data directory; its own copy must catch up
	// (checked with a local read on that node, not via the leader).
	start(leader)
	alive[leader] = true
	exec("SELECT COUNT(*) FROM kv", alive) // linearizable read through Raft
	want := "6 210"
	deadline := time.Now().Add(20 * time.Second)
	for {
		got := ""
		resp, err := client.Post("http://"+httpA[leader]+"/local", "text/plain", bytes.NewBufferString("SELECT COUNT(*), SUM(v) FROM kv"))
		if err == nil {
			var r sqlResponse
			json.NewDecoder(resp.Body).Decode(&r)
			resp.Body.Close()
			if len(r.Rows) == 1 {
				got = r.Rows[0][0] + " " + r.Rows[0][1]
			}
		}
		if got == want {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted node %d holds %q, want %q", leader, got, want)
		}
		time.Sleep(200 * time.Millisecond)
	}
	// A client batch with an ID, sent twice as a client would after a lost
	// reply: applied once, the second answer comes from the record.
	txn := func(body string) txnResponse {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			for i := 0; i < n; i++ {
				resp, err := client.Post("http://"+httpA[i]+"/txn", "application/json", bytes.NewBufferString(body))
				if err != nil {
					continue
				}
				var r txnResponse
				json.NewDecoder(resp.Body).Decode(&r)
				resp.Body.Close()
				switch resp.StatusCode {
				case http.StatusOK:
					return r
				case http.StatusUnprocessableEntity, http.StatusConflict:
					t.Fatalf("%s: %d %s", body, resp.StatusCode, r.Error)
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("%s: no leader ran it", body)
		return txnResponse{}
	}
	body := `{"client":"proc-test","seq":1,"stmts":["INSERT INTO kv VALUES (7, 70)","UPDATE kv SET v = v + 1 WHERE k = 1"]}`
	if r := txn(body); r.Duplicate || len(r.Results) != 2 || r.Results[1].RowsAffected != 1 {
		t.Fatalf("first /txn: %+v", r)
	}
	if r := txn(body); !r.Duplicate {
		t.Fatalf("resent /txn ran again: %+v", r)
	}
	if r := exec("SELECT COUNT(*), SUM(v) FROM kv", alive); len(r.Rows) != 1 || r.Rows[0][0]+" "+r.Rows[0][1] != "7 281" {
		t.Fatalf("after /txn: %+v", r.Rows)
	}
}
