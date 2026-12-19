package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestSingleNodeSurvivesKill runs msdb --data as a real process, commits
// rows over HTTP, SIGKILLs it (no Close, no checkpoint) and restarts it:
// ARIES recovery at Open must bring back every acknowledged commit. The
// REPL is checked on the same directory afterwards.
func TestSingleNodeSurvivesKill(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs processes")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "msdb")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	data := filepath.Join(dir, "db")
	addr := freeAddr(t)
	start := func() *exec.Cmd {
		cmd := exec.Command(bin, "--data", data, "--http", addr)
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd
	}
	client := &http.Client{Timeout: 5 * time.Second}
	post := func(q string) (int, sqlResponse) {
		t.Helper()
		var r sqlResponse
		deadline := time.Now().Add(10 * time.Second)
		for {
			resp, err := client.Post("http://"+addr+"/sql", "text/plain", bytes.NewBufferString(q))
			if err == nil {
				defer resp.Body.Close()
				json.NewDecoder(resp.Body).Decode(&r)
				return resp.StatusCode, r
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %v", q, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	p := start()
	for _, q := range []string{
		"CREATE TABLE kv (k INT, v INT)",
		"INSERT INTO kv VALUES (1, 10), (2, 20), (3, 30)",
		"UPDATE kv SET v = 99 WHERE k = 2",
		"DELETE FROM kv WHERE k = 3",
	} {
		if code, r := post(q); code != http.StatusOK {
			t.Fatalf("%s: %d %s", q, code, r.Error)
		}
	}
	if code, _ := post("INSERT INTO nope VALUES (1)"); code != http.StatusUnprocessableEntity {
		t.Fatalf("bad statement answered %d, want 422", code)
	}
	p.Process.Kill() // SIGKILL: nothing flushed beyond what commit forced
	p.Wait()

	p = start()
	code, r := post("SELECT k, v FROM kv ORDER BY k")
	p.Process.Kill()
	p.Wait()
	if code != http.StatusOK {
		t.Fatalf("after restart: %d %s", code, r.Error)
	}
	if got := strings.TrimSpace(strings.Join(flat(r.Rows), " ")); got != "1,10 2,99" {
		t.Fatalf("after kill+restart rows = %q, want 1,10 2,99", got)
	}

	// /txn is all or nothing.
	p = start()
	post("SELECT COUNT(*) FROM kv") // waits until the server is up
	resp, err := client.Post("http://"+addr+"/txn", "application/json",
		bytes.NewBufferString(`{"stmts":["INSERT INTO kv VALUES (5, 50)","INSERT INTO nope VALUES (1)"]}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("failing batch answered %d", resp.StatusCode)
	}
	if code, r := post("SELECT COUNT(*) FROM kv"); code != http.StatusOK || r.Rows[0][0] != "2" {
		t.Fatalf("failed batch left rows behind: %+v", r.Rows)
	}
	p.Process.Kill()
	p.Wait()

	cmd := exec.Command(bin, "--data", data, "--http", freeAddr(t), "--repl")
	cmd.Stdin = strings.NewReader("BEGIN\nINSERT INTO kv VALUES (4, 40)\nROLLBACK\nSELECT COUNT(*) FROM kv;\n")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("repl: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "\n2\n(1 rows)") {
		t.Fatalf("repl output:\n%s", out)
	}
}

func flat(rows [][]string) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = strings.Join(r, ",")
	}
	return out
}
