import { Crown, GitCommitHorizontal, Network, ScrollText, Server } from 'lucide-react'
import clsx from 'clsx'
import { useState } from 'react'
import { checkpoint } from '../lib/api'
import type { State } from '../lib/types'

function Row({ label, value, testId, hint }: { label: string; value: string | number; testId?: string; hint?: string }) {
  return (
    <div className="flex justify-between py-0.5 text-[12px]" title={hint}>
      <span className="text-ink-faint">{label}</span>
      <span className="num text-ink-muted" data-testid={testId}>{value}</span>
    </div>
  )
}

function bytes(n: number): string {
  if (n < 1024) return `${n} B`
  if (n < 1 << 20) return `${(n / 1024).toFixed(1)} KB`
  return `${(n / (1 << 20)).toFixed(1)} MB`
}

/** Right-hand engine panel: transactions (MVCC/SSI), the write-ahead log
 *  with a checkpoint button, the table's heap pool, and the Raft cluster
 *  when Studio watches one. */
export function EnginePanel({ state }: { state: State | null }) {
  const [busy, setBusy] = useState(false)
  const [err, setErr] = useState('')
  const txn = state?.txn
  const wal = state?.wal
  const heap = state?.heap ?? []
  const cluster = state?.cluster ?? []

  const doCheckpoint = async () => {
    setBusy(true)
    try {
      await checkpoint()
      setErr('')
    } catch (e) {
      setErr((e as Error).message)
    } finally {
      setBusy(false)
    }
  }

  return (
    <div className="flex flex-col gap-4" data-testid="engine-panel">
      <section>
        <h3 className="mb-1.5 flex items-center gap-1.5 text-[10px] font-medium uppercase tracking-wider text-ink-faint">
          <GitCommitHorizontal className="h-3.5 w-3.5" /> Transactions · MVCC/SSI
        </h3>
        <div className="rounded-md border border-hairline bg-canvas p-2">
          <Row label="last CSN" value={txn?.lastCSN ?? 0} testId="txn-csn" hint="Highest commit visible to new snapshots; only durable commits are visible" />
          <Row label="active" value={txn?.active ?? 0} testId="txn-active" />
          <Row label="committed" value={txn?.committed ?? 0} testId="txn-committed" />
          <Row label="aborted" value={txn?.aborted ?? 0} testId="txn-aborted" hint="Serialization failures and rollbacks" />
          <Row label="TXNLOG fsyncs" value={txn?.syncs ?? 0} hint="Group commit: one fsync can cover many commits" />
        </div>
      </section>

      <section>
        <h3 className="mb-1.5 flex items-center gap-1.5 text-[10px] font-medium uppercase tracking-wider text-ink-faint">
          <ScrollText className="h-3.5 w-3.5" /> Write-ahead log · ARIES
        </h3>
        <div className="rounded-md border border-hairline bg-canvas p-2">
          <Row label="size" value={bytes(wal?.bytes ?? 0)} testId="wal-bytes" />
          <Row label="next LSN" value={wal?.nextLSN ?? 0} />
          <Row label="flushed LSN" value={wal?.flushedLSN ?? 0} />
          <Row label="group flushes" value={wal?.flushes ?? 0} testId="wal-flushes" />
          <Row label="checkpoints" value={wal?.checkpoints ?? 0} testId="wal-checkpoints" />
          <button
            onClick={doCheckpoint}
            disabled={busy || state?.engine.state !== 'running'}
            data-testid="checkpoint"
            className="mt-2 w-full rounded-md border border-hairline bg-raised px-2 py-1 text-[12px] text-ink-muted hover:border-hairline-strong hover:text-ink disabled:opacity-50"
          >
            Checkpoint now
          </button>
          {err && <p className="mt-1 text-[11px] text-alert">{err}</p>}
        </div>
      </section>

      <section>
        <h3 className="mb-1.5 flex items-center gap-1.5 text-[10px] font-medium uppercase tracking-wider text-ink-faint">
          <Server className="h-3.5 w-3.5" /> Heap pool · demo.tbl
        </h3>
        <div className="flex flex-wrap gap-1 rounded-md border border-hairline bg-canvas p-2" data-testid="heap-grid" data-frames={heap.length}>
          {heap.map((f) => (
            <span
              key={f.frame}
              title={f.page === 4294967295 ? `frame ${f.frame}: empty` : `frame ${f.frame}: page ${f.page}${f.dirty ? ' (dirty)' : ''}${f.pins ? `, ${f.pins} pins` : ''}`}
              className={clsx(
                'num flex h-6 w-8 items-center justify-center rounded text-[10px]',
                f.page === 4294967295 ? 'border border-dashed border-hairline text-ink-faint' : f.dirty ? 'bg-dirty/25 text-dirty' : 'bg-raised text-ink-muted',
              )}
            >
              {f.page === 4294967295 ? '' : f.page}
            </span>
          ))}
        </div>
      </section>

      {cluster.length > 0 && (
        <section data-testid="cluster">
          <h3 className="mb-1.5 flex items-center gap-1.5 text-[10px] font-medium uppercase tracking-wider text-ink-faint">
            <Network className="h-3.5 w-3.5" /> Raft cluster
          </h3>
          <div className="flex flex-col gap-1.5">
            {cluster.map((n) => (
              <div key={n.url} className={clsx('rounded-md border p-2 text-[12px]', n.up ? 'border-hairline bg-canvas' : 'border-alert/40 bg-canvas opacity-70')} data-testid="cluster-node">
                <div className="flex items-center justify-between">
                  <span className="flex items-center gap-1.5 text-ink">
                    {n.role === 'leader' && <Crown className="h-3.5 w-3.5 text-dirty" />}
                    node {n.up ? n.id : '?'}
                  </span>
                  <span className={clsx('num text-[11px]', !n.up ? 'text-alert' : n.role === 'leader' ? 'text-dirty' : 'text-ink-faint')}>
                    {n.up ? `${n.role} · term ${n.term}` : 'down'}
                  </span>
                </div>
                {n.up && (
                  <div className="num mt-1 grid grid-cols-3 gap-1 text-[11px] text-ink-faint">
                    <span title="log entries">log {n.logLen}</span>
                    <span title="commit index">commit {n.commitIndex}</span>
                    <span title="last CSN of this copy">csn {n.lastCSN}</span>
                  </div>
                )}
                <div className="num mt-0.5 truncate text-[10px] text-ink-faint">{n.url}</div>
              </div>
            ))}
          </div>
        </section>
      )}
    </div>
  )
}
