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

// txnRequest is the JSON body of POST /txn.
type txnRequest struct {
	Client string   `json:"client,omitempty"`
	Seq    uint64   `json:"seq,omitempty"`
	Stmts  []string `json:"stmts"`
}

// txnResponse is the JSON reply of POST /txn.
type txnResponse struct {
	Results   []sqlResponse `json:"results,omitempty"`
	Duplicate bool          `json:"duplicate,omitempty"` // answered from the recorded outcome
	Error     string        `json:"error,omitempty"`
	Leader    int           `json:"leader"`
}

// clusterStatus maps a replicated request's error to an HTTP status:
// 421 not the leader (retry elsewhere), 503 fate unknown or lost (retry,
// safely with a client ID), 409 stale sequence number, 422 the statement
// itself failed.
func clusterStatus(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(err, consensus.ErrNotLeader):
		return http.StatusMisdirectedRequest
	case errors.Is(err, consensus.ErrLostLeadership), errors.Is(err, consensus.ErrTimeout):
		return http.StatusServiceUnavailable
	case errors.Is(err, consensus.ErrStaleRequest):
		return http.StatusConflict
	}
	return http.StatusUnprocessableEntity
}

// runCluster runs one node of a Raft-replicated SQL cluster:
//
//	msdb --cluster-id 0 --cluster 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 \
//	     --http 127.0.0.1:8001 --data ./node0
//
// Raft talks net/rpc on the --cluster addresses; clients POST SQL to
// /sql on --http. A follower answers 421 with a leader hint.
//
// With --join the node starts outside the cluster (its ID is not among the
// founding nodes 0..n-1 of the existing --cluster list, which it extends
// with its own address) and waits to be added: POST /membership
// {"op":"add","id":3,"addr":"127.0.0.1:7004"} to the leader adds it as a
// learner, lets it catch up, then makes it a voter. {"op":"remove","id":1}
// takes a node out.
func runCluster(id int, peers, httpAddr, dataDir string, join bool) error {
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
	boot := consensus.Bootstrap(len(addrs))
	if join {
		boot = consensus.Config{}
	}
	node, err := consensus.NewReplicatedNode(id, boot, tr, p, filepath.Join(dataDir, "db"), nil)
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
		status := clusterStatus(err)
		if err != nil {
			resp.Error = err.Error()
		} else {
			fillResult(&resp, res)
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
			fillResult(&resp, res)
		}
		json.NewEncoder(w).Encode(resp)
	})
	// POST /txn {"client": "c1", "seq": 7, "stmts": [...]}: the statements
	// run as one transaction. With a client ID, resending the same seq after
	// a timeout or a 421/503 never applies the request twice.
	mux.HandleFunc("/txn", func(w http.ResponseWriter, r *http.Request) {
		var req txnRequest
		if r.Method != http.MethodPost {
			http.Error(w, "POST a JSON request", http.StatusMethodNotAllowed)
			return
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		resp := txnResponse{Leader: node.Leader()}
		rep, err := node.ExecBatch(req.Client, req.Seq, req.Stmts)
		status := clusterStatus(err)
		if err != nil {
			resp.Error = err.Error()
		} else {
			resp.Duplicate = rep.Duplicate
			for _, res := range rep.Results {
				var one sqlResponse
				fillResult(&one, res)
				resp.Results = append(resp.Results, one)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(resp)
	})
	mux.HandleFunc("/membership", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Op   string `json:"op"`
			ID   int    `json:"id"`
			Addr string `json:"addr"`
		}
		if r.Method != http.MethodPost {
			http.Error(w, "POST a JSON request", http.StatusMethodNotAllowed)
			return
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var err error
		switch req.Op {
		case "add":
			err = node.AddNode(req.ID, req.Addr, 20*time.Second)
		case "remove":
			err = node.RemoveNode(req.ID, 20*time.Second)
		default:
			http.Error(w, `op must be "add" or "remove"`, http.StatusBadRequest)
			return
		}
		resp := sqlResponse{Leader: node.Leader()}
		status := clusterStatus(err)
		if err != nil {
			resp.Error = err.Error()
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(resp)
	})
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		st := node.Raft().Stats()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*") // Studio may poll from another origin
		json.NewEncoder(w).Encode(map[string]any{
			"id": id, "term": st.Term, "leader": st.Role == "leader", "leaderHint": node.Leader(),
			"role": st.Role, "commitIndex": st.CommitIndex, "lastApplied": st.LastApplied, "logLen": st.LogLen,
			"lastCSN": node.Local().LastCSN(), "appliedIndex": node.Local().AppliedIndex(),
			"snapIndex": st.SnapIndex, "voters": st.Voters, "learners": st.Learners,
		})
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
