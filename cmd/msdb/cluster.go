package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/MinseongKim-dev/ms_db/consensus"
)

// sqlResponse is the JSON body of POST /sql.
type sqlResponse struct {
	Columns      []string   `json:"columns,omitempty"`
	Rows         [][]string `json:"rows,omitempty"`
	RowsAffected int        `json:"rowsAffected,omitempty"`
	Error        string     `json:"error,omitempty"`
	Leader       int        `json:"leader"` // hint on 421 (-1: unknown)
}

// runCluster runs one node of a Raft-replicated SQL cluster:
//
//	msdb --cluster-id 0 --cluster 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 \
//	     --http 127.0.0.1:8001 --data ./node0
//
// Raft talks net/rpc on the --cluster addresses; clients POST SQL to
// /sql on --http. A follower answers 421 with a leader hint.
func runCluster(id int, peers, httpAddr, dataDir string) error {
	addrs := strings.Split(peers, ",")
	if id < 0 || id >= len(addrs) {
		return fmt.Errorf("--cluster-id %d out of range for %d peers", id, len(addrs))
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", addrs[id])
	if err != nil {
		return err
	}
	tr := consensus.NewRPCTransport(addrs)
	p := consensus.NewFilePersister(filepath.Join(dataDir, "raft.state"))
	node, err := consensus.NewReplicated(id, len(addrs), tr, p, filepath.Join(dataDir, "db"))
	if err != nil {
		return err
	}
	go consensus.Serve(node.Raft(), ln)

	mux := http.NewServeMux()
	mux.HandleFunc("/sql", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST SQL", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		resp := sqlResponse{Leader: node.Leader()}
		res, err := node.Exec(string(body))
		status := http.StatusOK
		switch {
		case errors.Is(err, consensus.ErrNotLeader):
			status, resp.Error = http.StatusMisdirectedRequest, err.Error()
		case errors.Is(err, consensus.ErrLostLeadership), errors.Is(err, consensus.ErrTimeout):
			status, resp.Error = http.StatusServiceUnavailable, err.Error()
		case err != nil:
			status, resp.Error = http.StatusUnprocessableEntity, err.Error()
		default:
			resp.Columns, resp.RowsAffected = res.Columns, res.RowsAffected
			for _, row := range res.Rows {
				out := make([]string, len(row))
				for i, v := range row {
					out[i] = v.String()
				}
				resp.Rows = append(resp.Rows, out)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(resp)
	})
	// /local runs a read on this node's own copy without going through
	// Raft: fast but possibly stale (a lagging follower answers from its
	// past). Used to observe replication.
	mux.HandleFunc("/local", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		resp := sqlResponse{Leader: node.Leader()}
		// Query refuses anything but SELECT and commits nothing, so a
		// local read can neither bypass Raft with a write nor advance this
		// copy's CSN counter.
		res, err := node.Local().Query(string(body))
		if err != nil {
			resp.Error = err.Error()
			w.WriteHeader(http.StatusUnprocessableEntity)
		} else {
			for _, row := range res.Rows {
				out := make([]string, len(row))
				for i, v := range row {
					out[i] = v.String()
				}
				resp.Rows = append(resp.Rows, out)
			}
		}
		json.NewEncoder(w).Encode(resp)
	})
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		term, leader := node.Raft().State()
		json.NewEncoder(w).Encode(map[string]any{"id": id, "term": term, "leader": leader, "leaderHint": node.Leader()})
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	srv := &http.Server{Addr: httpAddr, Handler: mux}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		srv.Shutdown(shutdown)
	}()
	log.Printf("MS_DB node %d: raft %s, sql http://%s/sql", id, addrs[id], httpAddr)
	err = srv.ListenAndServe()
	node.Close()
	ln.Close()
	tr.Close()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
