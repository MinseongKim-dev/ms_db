import * as Tabs from '@radix-ui/react-tabs'
import { History, ListTree, TriangleAlert } from 'lucide-react'
import clsx from 'clsx'
import { useEffect, useRef, useState } from 'react'
import { runQuery } from '../lib/api'
import type { LogEntry } from '../lib/stream'
import type { EventKind, SQLResult } from '../lib/types'

const KIND: Record<EventKind, { label: string; cls: string; detail: (page: number, arg: number) => string }> = {
  BufferHit: { label: 'hit', cls: 'text-flow', detail: (p) => `page ${p} already in pool` },
  BufferMiss: { label: 'miss', cls: 'text-alert', detail: (p) => `page ${p} read from disk` },
  BufferEvict: { label: 'evict', cls: 'text-alert', detail: (p) => `page ${p} left the pool` },
  BufferWriteBack: { label: 'write-back', cls: 'text-dirty', detail: (p) => `dirty page ${p} written to disk` },
  BTreeSplit: { label: 'split', cls: 'text-intel', detail: (p, a) => `${a === 1 ? 'leaf' : 'internal'} node p${p} split` },
  BTreeMerge: { label: 'merge', cls: 'text-intel', detail: (p, a) => `p${p} absorbed p${a}` },
  BTreeBorrow: { label: 'borrow', cls: 'text-intel', detail: (p, a) => `p${p} borrowed from p${a}` },
  BTreeRootChange: { label: 'root', cls: 'text-intel', detail: (p, a) => `root p${a} → p${p}` },
  TxnBegin: { label: 'begin', cls: 'text-ink-muted', detail: (_, a) => `transaction ${a} began` },
  TxnCommit: { label: 'commit', cls: 'text-flow', detail: (_, a) => `committed as CSN ${a} (visible once durable)` },
  TxnAbort: { label: 'abort', cls: 'text-alert', detail: (_, a) => `transaction ${a} aborted — its versions stay, invisible` },
  WALFlush: { label: 'wal fsync', cls: 'text-dirty', detail: (_, a) => `group flush made ${a} bytes durable` },
  Checkpoint: { label: 'checkpoint', cls: 'text-intel', detail: (_, a) => `checkpoint #${a}: pages flushed, log emptied` },
}

/** Bottom dock: the raw telemetry stream, and MVCC time travel. */
export function BottomDock({ log, lastCSN }: { log: LogEntry[]; lastCSN: number }) {
  const end = useRef<HTMLDivElement>(null)
  // Braces matter: in current Chromium scrollIntoView() returns a Promise,
  // and an effect must return nothing or a cleanup function.
  useEffect(() => {
    end.current?.scrollIntoView({ block: 'end' })
  }, [log])

  return (
    <Tabs.Root defaultValue="events" className="flex h-56 shrink-0 flex-col border-t border-hairline bg-panel">
      <Tabs.List className="flex items-center gap-1 border-b border-hairline px-2">
        {[
          { v: 'events', icon: ListTree, label: 'Events' },
          { v: 'time', icon: History, label: 'Time travel' },
        ].map(({ v, icon: Icon, label }) => (
          <Tabs.Trigger
            key={v}
            value={v}
            className="flex items-center gap-1.5 border-b-2 border-transparent px-2.5 py-2 text-[12px] text-ink-faint data-[state=active]:border-flow data-[state=active]:text-ink"
          >
            <Icon className="h-3.5 w-3.5" /> {label}
          </Tabs.Trigger>
        ))}
        <span className="num ml-auto text-[11px] text-ink-faint">{log.length} recent</span>
      </Tabs.List>

      <Tabs.Content value="events" className="min-h-0 flex-1 overflow-y-auto px-3 py-1" data-testid="event-log">
        <table className="w-full text-[12px]">
          <tbody>
            {log.map((e) =>
              e.type === 'drop' ? (
                <tr key={`d${e.seq}-${e.count}`} className="text-alert">
                  <td colSpan={3} className="py-0.5">
                    <span className="flex items-center gap-1.5"><TriangleAlert className="h-3 w-3" /> {e.count} events dropped — the bus never blocks the engine, so it skips instead</span>
                  </td>
                </tr>
              ) : (
                <tr key={e.seq} className="[content-visibility:auto]">
                  <td className="num w-16 py-0.5 text-ink-faint">#{e.seq}</td>
                  <td className={clsx('num w-24', KIND[e.kind].cls)}>{KIND[e.kind].label}</td>
                  <td className="text-ink-muted">{KIND[e.kind].detail(e.page, e.arg)}</td>
                </tr>
              ),
            )}
          </tbody>
        </table>
        <div ref={end} />
      </Tabs.Content>

      <Tabs.Content value="time" className="min-h-0 flex-1">
        <TimeTravel lastCSN={lastCSN} />
      </Tabs.Content>
    </Tabs.Root>
  )
}

/** Runs a query AS OF any past commit: MVCC keeps every version, so the
 *  database can be read as it was after commit N. */
function TimeTravel({ lastCSN }: { lastCSN: number }) {
  const [query, setQuery] = useState('SELECT COUNT(*), SUM(v), MIN(k), MAX(k) FROM demo')
  const [csn, setCsn] = useState(0)
  const [follow, setFollow] = useState(true)
  const [res, setRes] = useState<SQLResult | null>(null)
  const at = follow ? lastCSN : Math.min(csn, lastCSN)

  useEffect(() => {
    if (at < 1) return
    let cancelled = false
    const t = window.setTimeout(() => {
      runQuery(`${query} AS OF ${at}`)
        .then((r) => !cancelled && setRes(r))
        .catch((e) => !cancelled && setRes({ error: (e as Error).message, rowsAffected: 0, inTxn: false }))
    }, 120)
    return () => {
      cancelled = true
      window.clearTimeout(t)
    }
  }, [query, at])

  return (
    <div className="flex h-full flex-col gap-2 px-4 py-2">
      <div className="flex items-center gap-3">
        <input
          type="range"
          min={1}
          max={Math.max(1, lastCSN)}
          value={Math.max(1, at)}
          onChange={(e) => {
            setFollow(false)
            setCsn(+e.target.value)
          }}
          aria-label="AS OF commit"
          data-testid="asof-slider"
          className="flex-1 accent-[var(--color-flow)]"
        />
        <span className="num w-36 text-right text-[12px] text-ink-muted" data-testid="asof-csn">AS OF {at} / {lastCSN}</span>
        <label className="flex items-center gap-1 text-[11px] text-ink-faint">
          <input type="checkbox" checked={follow} onChange={(e) => setFollow(e.target.checked)} className="accent-[var(--color-flow)]" /> latest
        </label>
      </div>
      <input
        value={query}
        onChange={(e) => setQuery(e.target.value)}
        spellCheck={false}
        aria-label="Time travel query"
        className="num rounded-md border border-hairline bg-canvas px-2 py-1 text-[12px] text-ink outline-none"
      />
      <div className="min-h-0 flex-1 overflow-auto text-[12px]" data-testid="asof-result">
        {res?.error ? (
          <p className="text-alert">{res.error}</p>
        ) : res?.columns ? (
          <table className="num w-full">
            <thead className="text-ink-faint">
              <tr>{res.columns.map((c, i) => <th key={i} className="px-2 text-left font-normal">{c}</th>)}</tr>
            </thead>
            <tbody>
              {(res.rows ?? []).map((r, i) => (
                <tr key={i} className="text-ink-muted">{r.map((v, j) => <td key={j} className="px-2">{v}</td>)}</tr>
              ))}
            </tbody>
          </table>
        ) : (
          <p className="text-ink-faint">커밋이 생기면 슬라이더로 어느 시점의 데이터베이스든 다시 읽을 수 있습니다 (SELECT … AS OF csn).</p>
        )}
      </div>
    </div>
  )
}
