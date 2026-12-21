package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/MinseongKim-dev/ms_db/engine"
	"github.com/MinseongKim-dev/ms_db/execution"
	"github.com/MinseongKim-dev/ms_db/transaction"
)

// runSingle serves one crash-safe database (WAL + ARIES via engine.Open)
// without replication:
//
//	msdb --data ./db [--http 127.0.0.1:8001] [--repl]
//
// POST /sql runs one autocommit statement. With --repl, stdin is a SQL
// session where BEGIN/COMMIT/ROLLBACK span several lines.
func runSingle(httpAddr, dataDir string, repl bool) error {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return err
	}
	db, err := engine.Open(dataDir, nil)
	if err != nil {
		return err
	}
	if r := db.Recovery; r != nil {
		log.Printf("recovery: %+v", *r)
	}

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
		res, err := db.Exec(string(body))
		status := http.StatusOK
		resp := sqlResponse{Leader: -1}
		switch {
		case errors.Is(err, transaction.ErrSerialization):
			// Exec already retried; the client may try again later.
			status, resp.Error = http.StatusConflict, err.Error()
		case errors.Is(err, execution.ErrDurability):
			status, resp.Error = http.StatusInternalServerError, err.Error()
		case err != nil:
			status, resp.Error = http.StatusUnprocessableEntity, err.Error()
		default:
			fillResult(&resp, res)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(resp)
	})
	// POST /txn {"stmts": [...]}: one transaction, all or nothing.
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
		resp := txnResponse{Leader: -1}
		results, err := runBatch(db.DB, req.Stmts)
		status := http.StatusOK
		switch {
		case errors.Is(err, transaction.ErrSerialization):
			status, resp.Error = http.StatusConflict, err.Error()
		case err != nil:
			status, resp.Error = http.StatusUnprocessableEntity, err.Error()
		default:
			for _, res := range results {
				var one sqlResponse
				fillResult(&one, res)
				resp.Results = append(resp.Results, one)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(resp)
	})
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{
			"lastCSN": db.LastCSN(), "activeTxns": db.ActiveTxns(), "pinnedPages": db.PinnedPages(),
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
	if repl {
		go func() {
			runREPL(db.Session(), os.Stdin, os.Stdout)
			stop() // EOF on stdin ends the process
		}()
	}
	log.Printf("MS_DB single node: data %s, sql http://%s/sql", dataDir, httpAddr)
	err = srv.ListenAndServe()
	if cerr := db.Close(); err == nil || errors.Is(err, http.ErrServerClosed) {
		err = cerr
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// runBatch runs stmts in one transaction, retrying the whole batch on a
// serialization failure (it was rolled back entirely, so this is safe).
func runBatch(db *execution.DB, stmts []string) ([]*execution.Result, error) {
	if len(stmts) == 0 {
		return nil, errors.New("empty transaction")
	}
	var err error
	for attempt := 0; attempt < execution.RetryAttempts; attempt++ {
		tx := db.Begin()
		var out []*execution.Result
		for _, q := range stmts {
			var res *execution.Result
			if res, err = tx.Exec(q); err != nil {
				break
			}
			out = append(out, res)
		}
		if err == nil {
			if err = tx.Commit(); err == nil {
				for _, res := range out {
					res.CommitCSN = tx.CSN()
				}
				return out, nil
			}
		}
		tx.Rollback()
		if !errors.Is(err, transaction.ErrSerialization) {
			return nil, err
		}
		tx.WaitBeforeRetry()
		execution.RetryBackoff(attempt)
	}
	return nil, err
}

// runREPL reads one statement per line (a trailing ';' is optional).
func runREPL(s *execution.Session, in io.Reader, out io.Writer) {
	sc := bufio.NewScanner(in)
	fmt.Fprint(out, "msdb> ")
	for sc.Scan() {
		q := strings.TrimSuffix(strings.TrimSpace(sc.Text()), ";")
		if q != "" {
			res, err := s.Exec(q)
			switch {
			case err != nil:
				fmt.Fprintln(out, "error:", err)
			case len(res.Columns) > 0:
				fmt.Fprintln(out, strings.Join(res.Columns, " | "))
				for _, row := range res.Rows {
					cells := make([]string, len(row))
					for i, v := range row {
						cells[i] = v.String()
					}
					fmt.Fprintln(out, strings.Join(cells, " | "))
				}
				fmt.Fprintf(out, "(%d rows)\n", len(res.Rows))
			default:
				fmt.Fprintf(out, "ok (%d rows affected)\n", res.RowsAffected)
			}
		}
		fmt.Fprint(out, "msdb> ")
	}
}

func fillResult(resp *sqlResponse, res *execution.Result) {
	resp.Columns, resp.RowsAffected = res.Columns, res.RowsAffected
	for _, row := range res.Rows {
		out := make([]string, len(row))
		for i, v := range row {
			out[i] = v.String()
		}
		resp.Rows = append(resp.Rows, out)
	}
}
