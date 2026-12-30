// Package recovery implements the write-ahead log and ARIES crash recovery
// (Analysis -> Redo -> Undo) for MS_DB's table heaps.
//
// Layering: storage defines the log record (storage.LogRecord) and how to
// redo one on a page (storage.ApplyLogRecord); this package owns the log
// file and the recovery algorithm; transaction supplies which transactions
// committed (its TXNLOG is the commit point). Only packages above recovery
// (engine) wire it into a running database.
package recovery

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/MinseongKim-dev/ms_db/storage"
	"github.com/MinseongKim-dev/ms_db/telemetry"
	"github.com/MinseongKim-dev/ms_db/vfs"
)

// Record types in the log.
const (
	recHeap = 1 // a storage.LogRecord
	recCLR  = 2 // compensation log record: an undo action plus UndoNext
	recEnd  = 3 // a loser transaction is completely undone
)

var walMagic = [8]byte{'M', 'S', 'W', 'A', 'L', 0, 0, 1}

const (
	walHeaderSize = 16 // magic[8] | baseLSN u64
	recHeaderSize = 8  // payload length u32 | crc32 of payload u32
)

// Entry is one decoded log record.
type Entry struct {
	LSN      storage.LSN
	Type     uint8
	Txn      uint64
	Prev     storage.LSN // previous record of the same transaction (0: none)
	UndoNext storage.LSN // CLR only: next record of Txn still to undo
	Rec      *storage.LogRecord
}

// WAL is the write-ahead log. Records are appended to an in-memory buffer
// and reach the file (and fsync) on FlushUpTo/Flush.
//
// Group commit: the write and fsync run without holding mu, so other
// transactions keep appending meanwhile. Only one flush is in flight at a
// time; a caller whose record is not covered by it waits, and the next
// flush takes everything appended so far, so N concurrent committers pay
// for about two fsyncs instead of N. A failed write or fsync poisons the
// log (failed): after a failed fsync the kernel may have dropped the dirty
// pages, so retrying could report data durable that is not.
//
// File layout: a 16-byte header (magic, base LSN) followed by records, each
// "length | crc32 | payload". A record's LSN is the base plus its offset
// after the header, plus one, so LSNs only grow, even across Checkpoint,
// which empties the file but moves the base forward: page LSNs already on
// disk stay older than every new record.
type WAL struct {
	mu       sync.Mutex
	cond     *sync.Cond // on mu: a flush finished
	path     string
	fs       vfs.FS // also opens the heap files during Recover
	f        vfs.File
	base     storage.LSN
	durable  int64  // bytes of records on disk after the header
	inflight int64  // bytes being written by the flush in flight
	flushing bool   // a flush is writing/fsyncing without mu
	failed   error  // sticky write/fsync failure
	syncs    uint64 // completed fsyncs (for tests and observers)
	tel      *telemetry.Bus
	buf      []byte // appended, not yet written
	flushed  storage.LSN
	lastLSN  map[uint64]storage.LSN // per transaction, for Prev chains
	lastSeen storage.LSN            // LSN of the latest appended record
	// imaged holds pages that already have a full image in the log since
	// the last checkpoint (key "file/page").
	imaged map[string]bool
}

// flushHook, if set (tests only), runs before each group flush's I/O.
var flushHook func()

// OpenWAL opens (or creates) the log at path. A torn record at the tail,
// left by a crash in the middle of a write, is cut off: it was never
// flushed, so nothing depends on it.
func OpenWAL(path string) (*WAL, error) {
	return OpenWALFS(vfs.OS, path)
}

// OpenWALFS is OpenWAL on fs (tests inject failures with vfs.FaultFS).
// Recover opens the heap files on the same fs.
func OpenWALFS(fs vfs.FS, path string) (*WAL, error) {
	fs = vfs.Or(fs)
	f, err := fs.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	w := &WAL{path: path, fs: fs, f: f, lastLSN: map[uint64]storage.LSN{}, imaged: map[string]bool{}}
	w.cond = sync.NewCond(&w.mu)
	fail := func(err error) (*WAL, error) { f.Close(); return nil, err }

	hdr := make([]byte, walHeaderSize)
	n, err := f.ReadAt(hdr, 0)
	switch {
	case n == 0 && errors.Is(err, io.EOF):
		w.base = 1
		if err := w.writeHeader(); err != nil {
			return fail(err)
		}
	case n < walHeaderSize:
		return fail(fmt.Errorf("recovery: WAL header truncated (%d bytes)", n))
	case !bytes.Equal(hdr[:8], walMagic[:]):
		return fail(errors.New("recovery: not a WAL file"))
	default:
		w.base = storage.LSN(binary.LittleEndian.Uint64(hdr[8:16]))
	}

	entries, end, err := w.scan()
	if err != nil {
		return fail(err)
	}
	if err := f.Truncate(walHeaderSize + end); err != nil {
		return fail(err)
	}
	w.durable = end
	w.flushed = w.lsnAt(end) - 1
	w.lastSeen = w.flushed
	for _, e := range entries {
		if e.Txn != 0 {
			w.lastLSN[e.Txn] = e.LSN
		}
		if e.Type == recEnd {
			delete(w.lastLSN, e.Txn)
		}
		if e.Rec != nil && e.Rec.Kind == storage.LogHeapImage {
			w.imaged[imageKey(e.Rec.File, e.Rec.Page)] = true
		}
	}
	return w, nil
}

func imageKey(file string, page storage.PageID) string { return fmt.Sprint(file, "/", page) }

// PageImage appends a full image of the page if it is the page's first
// change since the last checkpoint (storage.Logger). Every page written to
// disk since the checkpoint then has an image in the log, so redo can
// rebuild it even if a crash tore its last write.
func (w *WAL) PageImage(file string, page storage.PageID, data []byte) (storage.LSN, error) {
	w.mu.Lock()
	key := imageKey(file, page)
	done := w.imaged[key]
	w.mu.Unlock()
	if done {
		return 0, nil
	}
	lsn, err := w.append(Entry{Type: recHeap, Rec: &storage.LogRecord{
		Kind: storage.LogHeapImage, File: file, Page: page, New: append([]byte(nil), data...),
	}})
	if err != nil {
		return 0, err
	}
	w.mu.Lock()
	w.imaged[key] = true
	w.mu.Unlock()
	return lsn, nil
}

func (w *WAL) writeHeader() error {
	hdr := make([]byte, walHeaderSize)
	copy(hdr, walMagic[:])
	binary.LittleEndian.PutUint64(hdr[8:16], uint64(w.base))
	if _, err := w.f.WriteAt(hdr, 0); err != nil {
		return err
	}
	return w.f.Sync()
}

func (w *WAL) lsnAt(offset int64) storage.LSN { return w.base + storage.LSN(offset) + 1 }

// scan reads every intact record from the file. It stops at the first
// record that is short or fails its checksum and returns the offset where
// the intact prefix ends.
func (w *WAL) scan() ([]Entry, int64, error) {
	fi, err := w.f.Stat()
	if err != nil {
		return nil, 0, err
	}
	data := make([]byte, fi.Size()-walHeaderSize)
	if _, err := w.f.ReadAt(data, walHeaderSize); err != nil && !errors.Is(err, io.EOF) {
		return nil, 0, err
	}
	var out []Entry
	off := int64(0)
	for int64(len(data))-off >= recHeaderSize {
		n := int64(binary.LittleEndian.Uint32(data[off : off+4]))
		sum := binary.LittleEndian.Uint32(data[off+4 : off+8])
		if int64(len(data))-off-recHeaderSize < n {
			break // torn: payload cut short
		}
		payload := data[off+recHeaderSize : off+recHeaderSize+n]
		if crc32.ChecksumIEEE(payload) != sum {
			break // torn or garbage tail
		}
		e, err := decode(payload)
		if err != nil {
			break
		}
		e.LSN = w.lsnAt(off)
		out = append(out, e)
		off += recHeaderSize + n
	}
	return out, off, nil
}

// Append logs a heap change (storage.Logger).
func (w *WAL) Append(r *storage.LogRecord) (storage.LSN, error) {
	return w.append(Entry{Type: recHeap, Txn: r.Txn, Rec: r})
}

// appendCLR logs the compensation of one loser record.
func (w *WAL) appendCLR(txn uint64, undoNext storage.LSN, action *storage.LogRecord) (storage.LSN, error) {
	return w.append(Entry{Type: recCLR, Txn: txn, UndoNext: undoNext, Rec: action})
}

func (w *WAL) appendEnd(txn uint64) (storage.LSN, error) {
	return w.append(Entry{Type: recEnd, Txn: txn})
}

func (w *WAL) append(e Entry) (storage.LSN, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return 0, errors.New("recovery: WAL is closed")
	}
	if w.failed != nil {
		return 0, w.failed
	}
	if e.Txn != 0 {
		e.Prev = w.lastLSN[e.Txn]
	}
	payload := encode(e)
	lsn := w.lsnAt(w.durable + w.inflight + int64(len(w.buf)))
	var hdr [recHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.ChecksumIEEE(payload))
	w.buf = append(append(w.buf, hdr[:]...), payload...)
	if e.Txn != 0 {
		if e.Type == recEnd {
			delete(w.lastLSN, e.Txn)
		} else {
			w.lastLSN[e.Txn] = lsn
		}
	}
	w.lastSeen = lsn
	return lsn, nil
}

// FlushUpTo makes every record up to lsn durable (storage.Logger).
func (w *WAL) FlushUpTo(lsn storage.LSN) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for {
		if w.failed != nil {
			return w.failed
		}
		if lsn <= w.flushed {
			return nil
		}
		if w.flushing {
			w.cond.Wait() // the flush in flight may cover lsn
			continue
		}
		if len(w.buf) == 0 {
			return nil // lsn was never appended
		}
		if err := w.flushOnce(); err != nil {
			return err
		}
	}
}

// Flush makes every appended record durable.
func (w *WAL) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flushLocked()
}

// flushLocked waits for any flush in flight and then flushes until the
// buffer is empty. Caller holds mu (released while writing).
func (w *WAL) flushLocked() error {
	for {
		if w.failed != nil {
			return w.failed
		}
		if w.flushing {
			w.cond.Wait()
			continue
		}
		if len(w.buf) == 0 {
			return nil
		}
		if err := w.flushOnce(); err != nil {
			return err
		}
	}
}

// flushOnce writes and fsyncs the current buffer as one group. Caller holds
// mu, no flush is in flight and buf is not empty; mu is released during
// the I/O, so appends continue into a fresh buffer (their LSNs account for
// the bytes in flight).
func (w *WAL) flushOnce() error {
	if w.f == nil {
		return errors.New("recovery: WAL is closed")
	}
	data, target, f := w.buf, w.lastSeen, w.f
	off := walHeaderSize + w.durable
	w.buf, w.inflight, w.flushing = nil, int64(len(data)), true

	w.mu.Unlock()
	if flushHook != nil {
		flushHook()
	}
	_, err := f.WriteAt(data, off)
	if err == nil {
		err = f.Sync()
	}
	w.mu.Lock()

	w.flushing, w.inflight = false, 0
	defer w.cond.Broadcast()
	if err != nil {
		w.failed = fmt.Errorf("recovery: WAL flush failed: %w", err)
		return w.failed
	}
	w.durable += int64(len(data))
	w.flushed = target
	w.syncs++
	w.tel.Emit(telemetry.WALFlush, 0, int64(len(data)))
	return nil
}

// SetTelemetry attaches an event bus for WALFlush events.
func (w *WAL) SetTelemetry(b *telemetry.Bus) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.tel = b
}

// Size is the log's length in bytes after the header, including records
// not yet flushed.
func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.durable + w.inflight + int64(len(w.buf))
}

// NextLSN is the LSN the next record will get; FlushedLSN the last durable.
func (w *WAL) NextLSN() storage.LSN {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lsnAt(w.durable + w.inflight + int64(len(w.buf)))
}

func (w *WAL) FlushedLSN() storage.LSN {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flushed
}

// Syncs counts completed group flushes (one fsync each).
func (w *WAL) Syncs() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syncs
}

// Entries returns every durable record, oldest first.
func (w *WAL) Entries() ([]Entry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.flushLocked(); err != nil {
		return nil, err
	}
	entries, _, err := w.scan()
	return entries, err
}

// Checkpoint empties the log. Call it only when every heap page the log
// describes is on stable storage and no transaction has unfinished work
// (a clean shutdown). The base LSN moves past every record ever written.
//
// The switch is atomic: a new header-only log is written to a temporary
// file, synced, and renamed over the old one (then the directory is
// synced). A crash at any point leaves either the old log with its old base
// or the new empty one with the new base, never old records under a new
// base (their LSNs would then exceed page LSNs already on disk and redo
// would replay changes twice).
//
// A failure poisons the log like a failed flush: nothing more can be
// appended, so no transaction can commit. After a failed rename or
// directory fsync it is not even known which file the path names on disk,
// and appending to the old file, which the rename may already have
// unlinked, would acknowledge commits whose records no restart could find.
func (w *WAL) Checkpoint() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.flushLocked(); err != nil {
		return err
	}
	if err := w.checkpointLocked(); err != nil {
		w.failed = fmt.Errorf("recovery: WAL checkpoint failed: %w", err)
		w.cond.Broadcast()
		return w.failed
	}
	return nil
}

// checkpointLocked switches to a new empty log. Caller holds mu, and the
// buffer is flushed.
func (w *WAL) checkpointLocked() error {
	base := w.lsnAt(w.durable)
	tmp := w.path + ".tmp"
	nf, err := w.fs.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	hdr := make([]byte, walHeaderSize)
	copy(hdr, walMagic[:])
	binary.LittleEndian.PutUint64(hdr[8:16], uint64(base))
	if _, err := nf.WriteAt(hdr, 0); err != nil {
		nf.Close()
		return err
	}
	if err := nf.Sync(); err != nil {
		nf.Close()
		return err
	}
	if err := w.fs.Rename(tmp, w.path); err != nil {
		nf.Close()
		return err
	}
	if err := w.fs.SyncDir(filepath.Dir(w.path)); err != nil {
		nf.Close()
		return err
	}
	w.f.Close()
	w.f = nf
	w.base = base
	w.durable = 0
	w.flushed = w.base - 1
	w.lastSeen = w.flushed
	w.lastLSN = map[uint64]storage.LSN{}
	w.imaged = map[string]bool{}
	return nil
}

// Close flushes and closes the log.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return nil
	}
	err := w.flushLocked()
	for w.flushing { // flushLocked returns early only on failure
		w.cond.Wait()
	}
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	w.f = nil
	return err
}

// ---- encoding ----

func encode(e Entry) []byte {
	b := []byte{e.Type}
	b = binary.LittleEndian.AppendUint64(b, e.Txn)
	b = binary.LittleEndian.AppendUint64(b, uint64(e.Prev))
	switch e.Type {
	case recCLR:
		b = binary.LittleEndian.AppendUint64(b, uint64(e.UndoNext))
		if e.Rec == nil {
			return append(b, 0)
		}
		b = append(b, 1)
		return encodeHeap(b, e.Rec)
	case recHeap:
		return encodeHeap(b, e.Rec)
	}
	return b
}

func encodeHeap(b []byte, r *storage.LogRecord) []byte {
	b = append(b, byte(r.Kind))
	b = binary.LittleEndian.AppendUint64(b, r.Txn)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(r.File)))
	b = append(b, r.File...)
	b = binary.LittleEndian.AppendUint32(b, uint32(r.Page))
	b = binary.LittleEndian.AppendUint32(b, uint32(r.Prev))
	b = binary.LittleEndian.AppendUint16(b, uint16(r.Slot))
	b = binary.LittleEndian.AppendUint32(b, uint32(len(r.Old)))
	b = append(b, r.Old...)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(r.New)))
	return append(b, r.New...)
}

var errShort = errors.New("recovery: short log record")

type reader struct {
	b   []byte
	err error
}

func (r *reader) take(n int) []byte {
	if r.err != nil || len(r.b) < n {
		r.err = errShort
		return make([]byte, n)
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out
}
func (r *reader) u8() uint8   { return r.take(1)[0] }
func (r *reader) u16() uint16 { return binary.LittleEndian.Uint16(r.take(2)) }
func (r *reader) u32() uint32 { return binary.LittleEndian.Uint32(r.take(4)) }
func (r *reader) u64() uint64 { return binary.LittleEndian.Uint64(r.take(8)) }

func decode(p []byte) (Entry, error) {
	r := &reader{b: p}
	e := Entry{Type: r.u8(), Txn: r.u64(), Prev: storage.LSN(r.u64())}
	switch e.Type {
	case recCLR:
		e.UndoNext = storage.LSN(r.u64())
		if r.u8() == 1 {
			e.Rec = decodeHeap(r)
		}
	case recHeap:
		e.Rec = decodeHeap(r)
	case recEnd:
	default:
		return e, fmt.Errorf("recovery: unknown record type %d", e.Type)
	}
	if r.err == nil && len(r.b) != 0 {
		r.err = errors.New("recovery: trailing bytes in log record")
	}
	return e, r.err
}

func decodeHeap(r *reader) *storage.LogRecord {
	h := &storage.LogRecord{Kind: storage.LogKind(r.u8()), Txn: r.u64()}
	h.File = string(r.take(int(r.u16())))
	h.Page = storage.PageID(r.u32())
	h.Prev = storage.PageID(r.u32())
	h.Slot = storage.SlotID(r.u16())
	h.Old = append([]byte(nil), r.take(int(r.u32()))...)
	h.New = append([]byte(nil), r.take(int(r.u32()))...)
	return h
}
