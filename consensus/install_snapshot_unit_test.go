package consensus

import "testing"

type deadTransport struct{}

func (deadTransport) Call(int, string, any, any) bool { return false }

// A snapshot that ends at or before this node's commitIndex must be
// ignored: the node already holds those entries, and installing it would
// move commitIndex back and cut committed entries out of the log. (A guard
// on snapIndex alone would install it: this test tells the two apart.)
func TestInstallSnapshotIgnoresCommittedPrefix(t *testing.T) {
	ch := make(chan ApplyMsg, 100)
	rf := Make(0, 3, deadTransport{}, &MemoryPersister{}, ch)
	defer rf.Kill()

	rf.mu.Lock()
	rf.term = 2
	for i := 1; i <= 10; i++ {
		rf.log = append(rf.log, Entry{Term: 1, Kind: KindNoop})
	}
	rf.commitIndex = 10
	rf.mu.Unlock()

	var reply InstallSnapshotReply
	rf.HandleInstallSnapshot(&InstallSnapshotArgs{
		Term: 2, LeaderID: 1, LastIncludedIndex: 8, LastIncludedTerm: 1,
		Config: Bootstrap(3), Data: []byte("stale"),
	}, &reply)

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.commitIndex != 10 {
		t.Errorf("commitIndex = %d after a snapshot at 8, want 10 (must not move back)", rf.commitIndex)
	}
	if rf.snapIndex != 0 || rf.lastIndex() != 10 {
		t.Errorf("log cut: snapIndex %d, lastIndex %d; want 0 and 10", rf.snapIndex, rf.lastIndex())
	}
	if string(rf.snapshot) == "stale" {
		t.Error("stale snapshot kept")
	}
}
