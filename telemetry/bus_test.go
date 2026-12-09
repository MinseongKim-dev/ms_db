package telemetry

import (
	"sync"
	"testing"
)

// Completion criterion (telemetry bus):
// With the bus off no events are produced; with it on, Emit never blocks the
// engine even when the consumer is slow or absent (dropped events are
// counted); and buffer pool / B+Tree operations with known behaviour emit
// exactly the expected kinds and counts of events (-race clean).

func drain(b *Bus) []Event {
	var out []Event
	for {
		select {
		case e := <-b.Events():
			out = append(out, e)
		default:
			return out
		}
	}
}

func TestNilBusIsSafe(t *testing.T) {
	var b *Bus
	b.Emit(BufferHit, 1, 0) // must not panic
	b.Enable()
	b.Disable()
	if b.Enabled() || b.Dropped() != 0 {
		t.Fatal("nil bus reported state")
	}
}

func TestDisabledBusEmitsNothing(t *testing.T) {
	b := New(8)
	for i := 0; i < 100; i++ {
		b.Emit(BufferMiss, uint32(i), 0)
	}
	if got := drain(b); len(got) != 0 {
		t.Fatalf("disabled bus delivered %d events", len(got))
	}
	if b.Dropped() != 0 {
		t.Fatalf("disabled bus counted %d drops", b.Dropped())
	}
}

func TestEnableDisable(t *testing.T) {
	b := New(8)
	b.Enable()
	b.Emit(BufferHit, 7, 3)
	b.Disable()
	b.Emit(BufferHit, 8, 0)
	got := drain(b)
	if len(got) != 1 {
		t.Fatalf("got %d events, want 1", len(got))
	}
	if e := got[0]; e.Kind != BufferHit || e.Page != 7 || e.Arg != 3 || e.Seq != 1 {
		t.Fatalf("unexpected event %+v", e)
	}
}

// TestEmitNeverBlocks emits far more than the buffer holds with no reader.
// Emit must return every time, keep the first events, and count the rest.
func TestEmitNeverBlocks(t *testing.T) {
	b := New(4)
	b.Enable()
	for i := 0; i < 100; i++ {
		b.Emit(BufferMiss, uint32(i), 0)
	}
	got := drain(b)
	if b.LastSeq() != 100 {
		t.Fatalf("LastSeq = %d, want 100", b.LastSeq())
	}
	if len(got) != 4 || b.Dropped() != 96 {
		t.Fatalf("delivered %d, dropped %d; want 4 and 96", len(got), b.Dropped())
	}
	for i, e := range got {
		if e.Seq != uint64(i+1) || e.Page != uint32(i) {
			t.Fatalf("event %d = %+v", i, e)
		}
	}
	// Sequence numbers keep counting through drops, so a consumer can see
	// the gap: the next delivered event is number 101.
	b.Emit(BufferHit, 0, 0)
	if got := drain(b); len(got) != 1 || got[0].Seq != 101 {
		t.Fatalf("after drops got %+v, want Seq 101", got)
	}
}

func TestConcurrentEmit(t *testing.T) {
	const producers, perProducer = 8, 2000
	b := New(16)
	b.Enable()

	seen := map[uint64]bool{}
	done := make(chan struct{})
	go func() { // a slow-ish consumer running alongside the producers
		for e := range b.Events() {
			if seen[e.Seq] {
				t.Errorf("duplicate Seq %d", e.Seq)
			}
			seen[e.Seq] = true
		}
		close(done)
	}()

	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < perProducer; i++ {
				b.Emit(BTreeSplit, uint32(p), int64(i))
			}
		}(p)
	}
	wg.Wait()
	b.Close()
	<-done

	if total := uint64(len(seen)) + b.Dropped(); total != producers*perProducer {
		t.Fatalf("delivered %d + dropped %d = %d, want %d", len(seen), b.Dropped(), total, producers*perProducer)
	}
}

func TestKindString(t *testing.T) {
	for k := BufferHit; k <= BTreeRootChange; k++ {
		if s := k.String(); s == "" || s == "unknown" {
			t.Fatalf("Kind %d has no name", k)
		}
	}
}

func BenchmarkEmitDisabled(b *testing.B) {
	bus := New(1)
	for i := 0; i < b.N; i++ {
		bus.Emit(BufferHit, uint32(i), 0)
	}
}

func BenchmarkEmitNilBus(b *testing.B) {
	var bus *Bus
	for i := 0; i < b.N; i++ {
		bus.Emit(BufferHit, uint32(i), 0)
	}
}

func BenchmarkEmitEnabledFull(b *testing.B) {
	bus := New(1)
	bus.Enable()
	for i := 0; i < b.N; i++ {
		bus.Emit(BufferHit, uint32(i), 0) // buffer full after the first: drop path
	}
}
