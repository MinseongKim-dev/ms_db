# recovery

**Phase 4: write-ahead logging and ARIES crash recovery** for the table heaps. `engine.Open` runs recovery before the execution layer opens any file.

## How it works

- **What gets logged:** every heap change is logged as a physiological `storage.LogRecord`: HeapInit, NewPage, Insert, Overwrite or Delete, each naming its file, page and slot. Each heap page stores the LSN of the last record that changed it (its pageLSN).
- **WAL rule:** the buffer pool flushes the log up to a page's LSN before it writes that page.
- **Commit rule:** `Tx.Commit` flushes the WAL first, then writes the TXNLOG commit record and fsyncs it. That record is the commit point.
- **Full page images:** the first change to a page after a checkpoint also logs a full image of the page. Redo rebuilds a page from its image if a crash tore the page's last write.

## Recovery: Analysis, Redo, Undo

1. **Analysis:** builds the table of active transactions. Winners are the ones the TXNLOG says committed; every other transaction is a loser.
2. **Redo:** repeats history. Every record is replayed in LSN order, but only onto pages whose pageLSN is older than the record.
3. **Undo:** rolls back the losers, always taking the largest pending LSN next.
   - Each undone change gets a CLR whose UndoNext skips past it, so a crash during recovery never undoes anything twice.
   - A fully undone loser gets an END record.
   - Undo is logical and conditional. An insert is undone by deleting its slot, and an overwrite by restoring the old bytes, but only if the slot still holds what the loser wrote. A transaction aborted at runtime leaves its versions in place (MVCC hides them), and a later winner may have changed that same slot.

## Checkpoints

- A clean shutdown flushes every page and then empties the log.
- The switch is atomic: write a temporary file, rename it over the log, then sync the directory.
- LSNs keep growing across checkpoints, so redo never treats an old record as new.

## Known limits

- There are no fuzzy checkpoints during operation, so the log only shrinks at a clean shutdown.
- B+Tree pages are not logged, because the SQL path does not use indexes yet.
- CREATE TABLE is not transactional; its catalog entry is flushed immediately.
