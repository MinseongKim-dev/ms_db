// Package telemetry carries engine-internal events (buffer pool hits, B+Tree
// splits, ...) to an optional observer such as a dashboard.
//
// It imports nothing from the engine, so any module may depend on it. The
// engine must never slow down or stop because of an observer: Emit is
// non-blocking and drops events (counting them) when the consumer falls
// behind, and a nil or disabled bus costs one atomic load.
package telemetry

import "sync/atomic"

// Kind identifies what happened.
type Kind uint8

const (
	BufferHit       Kind = iota + 1 // Page was already resident
	BufferMiss                      // Page had to be read from disk
	BufferEvict                     // Page left the pool to free a frame
	BufferWriteBack                 // dirty Page was written to disk
	BTreeSplit                      // Page split; Arg says leaf or internal
	BTreeMerge                      // Page absorbed sibling Arg, which left the tree
	BTreeBorrow                     // Page took one entry from sibling Arg
	BTreeRootChange                 // root became Page; Arg is the old root
	TxnBegin                        // transaction Arg began
	TxnCommit                       // a transaction committed; Arg is its CSN
	TxnAbort                        // transaction Arg aborted
	WALFlush                        // a group flush made Arg bytes durable
	Checkpoint                      // dirty pages flushed and the log emptied
)

var kindNames = [...]string{
	BufferHit:       "BufferHit",
	BufferMiss:      "BufferMiss",
	BufferEvict:     "BufferEvict",
	BufferWriteBack: "BufferWriteBack",
	BTreeSplit:      "BTreeSplit",
	BTreeMerge:      "BTreeMerge",
	BTreeBorrow:     "BTreeBorrow",
	BTreeRootChange: "BTreeRootChange",
	TxnBegin:        "TxnBegin",
	TxnCommit:       "TxnCommit",
	TxnAbort:        "TxnAbort",
	WALFlush:        "WALFlush",
	Checkpoint:      "Checkpoint",
}

func (k Kind) String() string {
	if int(k) < len(kindNames) && kindNames[k] != "" {
		return kindNames[k]
	}
	return "unknown"
}

// Event is one occurrence. Seq numbers every event emitted while the bus was
// enabled, including dropped ones, so a gap in Seq tells the consumer how
// many it missed.
type Event struct {
	Seq  uint64
	Kind Kind
	Page uint32
	Arg  int64
}

// Bus is a bounded, lossy event queue. All methods are safe on a nil *Bus,
// which behaves like a bus that is always disabled.
type Bus struct {
	enabled atomic.Bool
	seq     atomic.Uint64
	dropped atomic.Uint64
	ch      chan Event
}

// New creates a disabled bus that buffers up to buffer undelivered events.
func New(buffer int) *Bus {
	if buffer < 1 {
		buffer = 1
	}
	return &Bus{ch: make(chan Event, buffer)}
}

// Enable starts recording events.
func (b *Bus) Enable() {
	if b != nil {
		b.enabled.Store(true)
	}
}

// Disable stops recording events. Already buffered events stay readable.
func (b *Bus) Disable() {
	if b != nil {
		b.enabled.Store(false)
	}
}

// Enabled reports whether Emit currently records events.
func (b *Bus) Enabled() bool { return b != nil && b.enabled.Load() }

// Emit records an event if the bus is enabled. It never blocks: when the
// buffer is full the event is dropped and counted.
func (b *Bus) Emit(kind Kind, page uint32, arg int64) {
	if b == nil || !b.enabled.Load() {
		return
	}
	e := Event{Seq: b.seq.Add(1), Kind: kind, Page: page, Arg: arg}
	select {
	case b.ch <- e:
	default:
		b.dropped.Add(1)
	}
}

// Events returns the channel the consumer reads from. It is nil for a nil
// bus.
func (b *Bus) Events() <-chan Event {
	if b == nil {
		return nil
	}
	return b.ch
}

// Dropped returns how many events were discarded because the buffer was full.
func (b *Bus) Dropped() uint64 {
	if b == nil {
		return 0
	}
	return b.dropped.Load()
}

// LastSeq returns the Seq of the most recent event emitted (delivered or
// dropped); 0 if none.
func (b *Bus) LastSeq() uint64 {
	if b == nil {
		return 0
	}
	return b.seq.Load()
}

// Close disables the bus and closes the event channel so a consumer ranging
// over Events() finishes. Call it only after every producer has stopped
// calling Emit; an Emit racing with Close may panic.
func (b *Bus) Close() {
	if b == nil {
		return
	}
	b.enabled.Store(false)
	close(b.ch)
}
