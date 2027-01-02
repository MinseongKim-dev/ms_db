package studio

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MinseongKim-dev/ms_db/telemetry"
)

// maxFrameEvents caps how many raw events one frame carries; counts still
// cover every event.
const maxFrameEvents = 200

// Event is the JSON form of a telemetry event.
type Event struct {
	Seq  uint64 `json:"seq"`
	Kind string `json:"kind"`
	Page uint32 `json:"page"`
	Arg  int64  `json:"arg"`
}

// Frame is one update pushed to browsers.
type Frame struct {
	Frame   uint64         `json:"frame"`
	Counts  map[string]int `json:"counts"`  // events per kind since the last frame
	Events  []Event        `json:"events"`  // the most recent of them, oldest first
	Dropped uint64         `json:"dropped"` // cumulative events the bus dropped
	State   *State         `json:"state,omitempty"`
	Error   string         `json:"error,omitempty"` // the state could not be read; State is nil
}

// Hub is the single consumer of the engine's telemetry bus. It batches events
// into frames every interval and fans them out to subscribers without ever
// blocking: a subscriber that falls behind just misses frames, and because
// every frame that carries events also carries the full state, the next one
// it receives brings it back in sync.
type Hub struct {
	eng      *Engine
	interval time.Duration

	mu      sync.Mutex
	clients map[chan []byte]struct{}

	frames      atomic.Uint64
	clientDrops atomic.Uint64
}

// NewHub creates a hub that emits a frame every interval while there is
// activity, and at least once a second otherwise.
func NewHub(e *Engine, interval time.Duration) *Hub {
	return &Hub{eng: e, interval: interval, clients: map[chan []byte]struct{}{}}
}

// Subscribe registers a client. The first frame (full state) is queued at
// once. Call the returned func to unsubscribe.
func (h *Hub) Subscribe() (<-chan []byte, func()) {
	ch := make(chan []byte, 16)
	if b, err := h.build(nil, map[string]int{}); err == nil {
		ch <- b
	}
	h.mu.Lock()
	h.clients[ch] = struct{}{}
	h.mu.Unlock()
	return ch, func() {
		h.mu.Lock()
		delete(h.clients, ch)
		h.mu.Unlock()
	}
}

// ClientDrops counts frames discarded because a subscriber was full.
func (h *Hub) ClientDrops() uint64 { return h.clientDrops.Load() }

// Run consumes the bus until ctx is done.
func (h *Hub) Run(ctx context.Context) {
	events := h.eng.Bus().Events()
	tick := time.NewTicker(h.interval)
	defer tick.Stop()
	counts := map[string]int{}
	var recent []Event
	idle := time.Duration(0)
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-events:
			h.add(&counts, &recent, ev)
		case <-tick.C:
			// Drain whatever is already queued so a frame reflects it.
			for drained := false; !drained; {
				select {
				case ev := <-events:
					h.add(&counts, &recent, ev)
				default:
					drained = true
				}
			}
			idle += h.interval
			if len(counts) == 0 && idle < time.Second {
				continue // nothing happened; heartbeat once a second
			}
			idle = 0
			if b, err := h.build(recent, counts); err == nil {
				h.broadcast(b)
			}
			counts, recent = map[string]int{}, nil
		}
	}
}

func (h *Hub) add(counts *map[string]int, recent *[]Event, ev telemetry.Event) {
	(*counts)[ev.Kind.String()]++
	*recent = append(*recent, Event{Seq: ev.Seq, Kind: ev.Kind.String(), Page: ev.Page, Arg: ev.Arg})
	if len(*recent) > 2*maxFrameEvents {
		*recent = append((*recent)[:0], (*recent)[len(*recent)-maxFrameEvents:]...)
	}
}

func (h *Hub) build(recent []Event, counts map[string]int) ([]byte, error) {
	if len(recent) > maxFrameEvents {
		recent = recent[len(recent)-maxFrameEvents:]
	}
	if recent == nil {
		recent = []Event{}
	}
	f := Frame{Counts: counts, Events: recent, Dropped: h.eng.Bus().Dropped()}
	// A state that cannot be read still makes a frame: a browser that got
	// nothing would keep showing the last good state as if it were live.
	if st, err := h.eng.State(); err != nil {
		f.Error = err.Error()
	} else {
		f.State = &st
	}
	f.Frame = h.frames.Add(1)
	return json.Marshal(f)
}

func (h *Hub) broadcast(b []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.clients {
		select {
		case ch <- b:
		default:
			h.clientDrops.Add(1)
		}
	}
}
