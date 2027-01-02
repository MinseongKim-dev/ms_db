package studio

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"
)

// NodeStatus is one cluster node as last polled from its /status.
type NodeStatus struct {
	URL          string `json:"url"`
	Up           bool   `json:"up"`
	ID           int    `json:"id"`
	Term         int    `json:"term"`
	Role         string `json:"role"`
	LeaderHint   int    `json:"leaderHint"`
	CommitIndex  int    `json:"commitIndex"`
	LastApplied  int    `json:"lastApplied"`
	LogLen       int    `json:"logLen"`
	LastCSN      uint64 `json:"lastCSN"`
	AppliedIndex uint64 `json:"appliedIndex"`
	Error        string `json:"error,omitempty"`
}

// watcher polls each cluster node's /status twice a second. A node that
// does not answer within the timeout shows as down; the Studio keeps
// working either way.
type watcher struct {
	client *http.Client
	urls   []string
	quit   chan struct{}
	once   sync.Once

	mu    sync.Mutex
	nodes []NodeStatus
}

func newWatcher(urls []string) *watcher {
	w := &watcher{client: &http.Client{Timeout: 400 * time.Millisecond}, quit: make(chan struct{})}
	for _, u := range urls {
		if u = strings.TrimRight(strings.TrimSpace(u), "/"); u != "" {
			if !strings.Contains(u, "://") {
				u = "http://" + u
			}
			w.urls = append(w.urls, u)
			w.nodes = append(w.nodes, NodeStatus{URL: u})
		}
	}
	if len(w.urls) > 0 {
		go w.run()
	}
	return w
}

func (w *watcher) run() {
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for {
		w.poll()
		select {
		case <-w.quit:
			return
		case <-tick.C:
		}
	}
}

func (w *watcher) poll() {
	out := make([]NodeStatus, len(w.urls))
	var wg sync.WaitGroup
	for i, u := range w.urls {
		wg.Add(1)
		go func(i int, u string) {
			defer wg.Done()
			st := NodeStatus{URL: u}
			resp, err := w.client.Get(u + "/status")
			if err == nil {
				err = json.NewDecoder(resp.Body).Decode(&st)
				resp.Body.Close()
			}
			st.URL = u
			if err != nil {
				st = NodeStatus{URL: u, Error: err.Error()}
			} else {
				st.Up = true
			}
			out[i] = st
		}(i, u)
	}
	wg.Wait()
	w.mu.Lock()
	w.nodes = out
	w.mu.Unlock()
}

func (w *watcher) snapshot() []NodeStatus {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]NodeStatus{}, w.nodes...) // [] rather than null in JSON
}

func (w *watcher) stop() { w.once.Do(func() { close(w.quit) }) }
