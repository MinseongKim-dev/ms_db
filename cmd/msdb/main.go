// Command msdb runs MS_DB tools. With --studio it serves the Glass-Box
// Studio on a demo index.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/MinseongKim-dev/ms_db/studio"
)

func main() {
	studioMode := flag.Bool("studio", false, "serve the Glass-Box Studio")
	addr := flag.String("addr", "127.0.0.1:7461", "Studio listen address")
	pool := flag.Int("pool", 16, "buffer pool frames")
	leaf := flag.Int("leaf", 4, "B+Tree max keys per leaf")
	internal := flag.Int("internal", 4, "B+Tree max keys per internal node")
	flag.Parse()

	if !*studioMode {
		fmt.Fprintln(os.Stderr, "usage: msdb --studio [--addr host:port] [--pool N] [--leaf N] [--internal N]")
		os.Exit(2)
	}

	dir, err := os.MkdirTemp("", "msdb-studio-")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	eng, err := studio.NewEngine(studio.Config{Dir: dir, PoolSize: *pool, LeafMax: *leaf, InternalMax: *internal})
	if err != nil {
		log.Fatal(err)
	}
	defer eng.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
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
