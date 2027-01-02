// Command msdb runs MS_DB tools. With --studio it serves the Glass-Box
// Studio on a demo index; with --cluster it runs one node of a
// Raft-replicated SQL cluster; with only --data it serves one crash-safe
// database over HTTP (and stdin with --repl).
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/MinseongKim-dev/ms_db/studio"
)

func main() {
	studioMode := flag.Bool("studio", false, "serve the Glass-Box Studio")
	addr := flag.String("addr", "127.0.0.1:7461", "Studio listen address")
	pool := flag.Int("pool", 16, "buffer pool frames")
	leaf := flag.Int("leaf", 4, "B+Tree max keys per leaf")
	internal := flag.Int("internal", 4, "B+Tree max keys per internal node")
	clusterID := flag.Int("cluster-id", -1, "this node's index in --cluster")
	clusterPeers := flag.String("cluster", "", "comma-separated Raft addresses of every node")
	httpAddr := flag.String("http", "127.0.0.1:8001", "SQL HTTP listen address (single-node or cluster mode)")
	dataDir := flag.String("data", "", "data directory (single-node or cluster mode)")
	repl := flag.Bool("repl", false, "also read SQL from stdin (single-node mode)")
	watch := flag.String("watch", "", "Studio: comma-separated HTTP addresses of cluster nodes to show")
	join := flag.Bool("join", false, "cluster mode: start outside the cluster and wait to be added via /membership")
	flag.Parse()

	if *clusterPeers != "" {
		if *dataDir == "" {
			log.Fatal("--data is required in cluster mode")
		}
		if err := runCluster(*clusterID, *clusterPeers, *httpAddr, *dataDir, *join); err != nil {
			log.Fatal(err)
		}
		return
	}
	if *dataDir != "" && !*studioMode {
		if err := runSingle(*httpAddr, *dataDir, *repl); err != nil {
			log.Fatal(err)
		}
		return
	}
	if !*studioMode {
		fmt.Fprintln(os.Stderr, "usage: msdb --studio [--addr host:port] [--data DIR] [--watch host:port,...] [--pool N] [--leaf N]")
		fmt.Fprintln(os.Stderr, "       msdb --data DIR [--http host:port] [--repl]")
		fmt.Fprintln(os.Stderr, "       msdb --cluster a,b,c --cluster-id N --http host:port --data DIR")
		fmt.Fprintln(os.Stderr, "       msdb --cluster a,b,c,d --cluster-id 3 --join --http host:port --data DIR")
		os.Exit(2)
	}

	// Without --data the Studio works on a scratch database it may wipe
	// (reset); with --data it opens that database and never wipes it.
	dir, scratch := *dataDir, *dataDir == ""
	if scratch {
		d, err := os.MkdirTemp("", "msdb-studio-")
		if err != nil {
			log.Fatal(err)
		}
		defer os.RemoveAll(d)
		dir = d
	}
	var peers []string
	if *watch != "" {
		peers = strings.Split(*watch, ",")
	}
	eng, err := studio.NewEngine(studio.Config{Dir: dir, Scratch: scratch, PoolSize: *pool, LeafMax: *leaf,
		InternalMax: *internal, Watch: peers})
	if err != nil {
		log.Fatal(err)
	}
	defer eng.Close()

	// SIGTERM too (kill, systemd): otherwise the deferred Close and the
	// scratch directory's removal never run.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	hub := studio.NewHub(eng, 100*time.Millisecond)
	go hub.Run(ctx)

	srv := &http.Server{Addr: *addr, Handler: studio.NewServer(eng, hub)}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		srv.Shutdown(shutdown)
	}()
	log.Printf("MS_DB Studio on http://%s", *addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
