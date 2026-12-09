// Package studio serves the Glass-Box Studio: a browser view of the engine's
// internals (buffer pool frames, B+Tree structure, telemetry events) driven by
// a small built-in workload. It sits at the top of the dependency graph and
// only observes the engine through telemetry and read-only snapshots.
package studio

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"

	"github.com/MinseongKim-dev/ms_db/storage"
	"github.com/MinseongKim-dev/ms_db/telemetry"
)

// Config sizes the demo engine. Small pools and fanouts make eviction and
// splits frequent enough to watch.
type Config struct {
	Dir         string // directory for the index file
	PoolSize    int
	LeafMax     int
	InternalMax int
	BusBuffer   int
	MaxNodes    int // cap on nodes per tree snapshot (0 = 512)
}

// Command is one workload request from the UI.
type Command struct {
	Op    string `json:"op"` // insert_range | insert_random | delete_random | reset
	From  int64  `json:"from,omitempty"`
	To    int64  `json:"to,omitempty"`
	Count int    `json:"count,omitempty"`
}

// Result reports how many operations a command actually applied.
type Result struct {
	Applied int `json:"applied"`
}

// Stats are counters the UI shows in its ribbon.
type Stats struct {
	Keys     int    `json:"keys"`
	Ops      uint64 `json:"ops"`
	PoolSize int    `json:"poolSize"`
	Dropped  uint64 `json:"dropped"` // events the bus could not deliver
}

// State is everything a client needs to draw the Studio from scratch.
type State struct {
	Pool  []storage.FrameInfo  `json:"pool"`
	Tree  storage.TreeSnapshot `json:"tree"`
	Stats Stats                `json:"stats"`
}

// Engine owns the demo index. The B+Tree is single-threaded, so every
// workload command and every snapshot runs under mu.
type Engine struct {
	cfg Config
	bus *telemetry.Bus

	mu   sync.Mutex
	dm   *storage.DiskManager
	bp   *storage.BufferPool
	bt   *storage.BTree
	path string
	rng  *rand.Rand
	keys []int64       // live keys, for random deletes
	pos  map[int64]int // key -> index in keys
	ops  uint64
}

// NewEngine creates a fresh index in cfg.Dir with telemetry enabled.
func NewEngine(cfg Config) (*Engine, error) {
	if cfg.PoolSize <= 0 {
		cfg.PoolSize = 16
	}
	if cfg.LeafMax <= 0 {
		cfg.LeafMax = 4
	}
	if cfg.InternalMax <= 0 {
		cfg.InternalMax = 4
	}
	if cfg.BusBuffer <= 0 {
		cfg.BusBuffer = 4096
	}
	if cfg.MaxNodes <= 0 {
		cfg.MaxNodes = 512
	}
	e := &Engine{
		cfg:  cfg,
		bus:  telemetry.New(cfg.BusBuffer),
		path: filepath.Join(cfg.Dir, "studio.idx"),
		rng:  rand.New(rand.NewSource(1)),
	}
	e.bus.Enable()
	if err := e.open(); err != nil {
		return nil, err
	}
	return e, nil
}

// open creates a fresh index file. Callers hold mu (or own e exclusively).
func (e *Engine) open() error {
	os.Remove(e.path)
	dm, err := storage.OpenDiskManager(e.path)
	if err != nil {
		return err
	}
	bp := storage.NewBufferPool(dm, e.cfg.PoolSize)
	bt, err := storage.OpenBTree(bp, &storage.BTreeOptions{LeafMax: e.cfg.LeafMax, InternalMax: e.cfg.InternalMax})
	if err != nil {
		dm.Close()
		return err
	}
	bp.SetTelemetry(e.bus)
	bt.SetTelemetry(e.bus)
	e.dm, e.bp, e.bt = dm, bp, bt
	e.keys, e.pos = nil, map[int64]int{}
	return nil
}

// Bus returns the engine's telemetry bus.
func (e *Engine) Bus() *telemetry.Bus { return e.bus }

// Close releases the index file.
func (e *Engine) Close() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.dm != nil {
		e.dm.Close()
		e.dm = nil
	}
}

// Apply runs one workload command. The engine lock is taken per operation,
// not per command, so the hub can snapshot between operations: a long
// command shows up in the Studio as it runs instead of all at once, and a
// snapshot never holds the engine up for more than one operation.
func (e *Engine) Apply(c Command) (Result, error) {
	var r Result
	switch c.Op {
	case "insert_range":
		if c.To < c.From || c.To-c.From >= 1_000_000 {
			return r, fmt.Errorf("bad range %d..%d", c.From, c.To)
		}
		for k := c.From; k <= c.To; k++ {
			ok, err := e.locked(func() (bool, error) { return e.insert(k) })
			if err != nil {
				return r, err
			}
			if ok {
				r.Applied++
			}
		}
	case "insert_random":
		for i := 0; i < c.Count; i++ {
			for {
				ok, err := e.locked(func() (bool, error) { return e.insert(e.rng.Int63n(1_000_000)) })
				if err != nil {
					return r, err
				}
				if ok {
					r.Applied++
					break
				}
			}
		}
	case "delete_random":
		for i := 0; i < c.Count; i++ {
			ok, err := e.locked(func() (bool, error) {
				if len(e.keys) == 0 {
					return false, nil
				}
				return true, e.remove(e.keys[e.rng.Intn(len(e.keys))])
			})
			if err != nil {
				return r, err
			}
			if !ok {
				break
			}
			r.Applied++
		}
	case "reset":
		_, err := e.locked(func() (bool, error) {
			e.dm.Close()
			return true, e.open()
		})
		if err != nil {
			return r, err
		}
	default:
		return r, fmt.Errorf("unknown op %q", c.Op)
	}
	return r, nil
}

// locked runs one operation under the engine lock.
func (e *Engine) locked(op func() (bool, error)) (bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return op()
}

// insert adds k unless it already exists. Callers hold mu.
func (e *Engine) insert(k int64) (bool, error) {
	if _, ok := e.pos[k]; ok {
		return false, nil
	}
	rid := storage.RID{Page: storage.PageID(uint64(k) % 4096), Slot: storage.SlotID(uint64(k) % 64)}
	if err := e.bt.Insert(k, rid); err != nil {
		return false, err
	}
	e.pos[k] = len(e.keys)
	e.keys = append(e.keys, k)
	e.ops++
	return true, nil
}

// remove deletes k (which must exist). Callers hold mu.
func (e *Engine) remove(k int64) error {
	if err := e.bt.Delete(k); err != nil {
		return err
	}
	i := e.pos[k]
	last := e.keys[len(e.keys)-1]
	e.keys[i], e.pos[last] = last, i
	e.keys = e.keys[:len(e.keys)-1]
	delete(e.pos, k)
	e.ops++
	return nil
}

// State returns a consistent snapshot of the pool, tree and counters.
func (e *Engine) State() (State, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	tree, err := e.bt.Snapshot(e.cfg.MaxNodes)
	if err != nil {
		return State{}, err
	}
	return State{
		Pool: e.bp.Snapshot(),
		Tree: tree,
		Stats: Stats{
			Keys:     len(e.keys),
			Ops:      e.ops,
			PoolSize: e.bp.Size(),
			Dropped:  e.bus.Dropped(),
		},
	}, nil
}
