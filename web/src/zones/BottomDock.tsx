import * as Tabs from '@radix-ui/react-tabs'
import { History, ListTree, TriangleAlert } from 'lucide-react'
import clsx from 'clsx'
import { useEffect, useRef } from 'react'
import type { LogEntry } from '../lib/stream'
import type { EventKind } from '../lib/types'

const KIND: Record<EventKind, { label: string; cls: string; detail: (page: number, arg: number) => string }> = {
  BufferHit: { label: 'hit', cls: 'text-flow', detail: (p) => `page ${p} already in pool` },
  BufferMiss: { label: 'miss', cls: 'text-alert', detail: (p) => `page ${p} read from disk` },
  BufferEvict: { label: 'evict', cls: 'text-alert', detail: (p) => `page ${p} left the pool` },
  BufferWriteBack: { label: 'write-back', cls: 'text-dirty', detail: (p) => `dirty page ${p} written to disk` },
  BTreeSplit: { label: 'split', cls: 'text-intel', detail: (p, a) => `${a === 1 ? 'leaf' : 'internal'} node p${p} split` },
  BTreeMerge: { label: 'merge', cls: 'text-intel', detail: (p, a) => `p${p} absorbed p${a}` },
  BTreeBorrow: { label: 'borrow', cls: 'text-intel', detail: (p, a) => `p${p} borrowed from p${a}` },
  BTreeRootChange: { label: 'root', cls: 'text-intel', detail: (p, a) => `root p${a} → p${p}` },
}

/** Bottom dock: the raw telemetry stream, and the slot where MVCC
 *  time-travel will live. */
export function BottomDock({ log }: { log: LogEntry[] }) {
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

      <Tabs.Content value="time" className="flex flex-1 flex-col justify-center gap-3 px-6">
        <div className="relative h-1.5 rounded-full bg-raised">
          {[8, 21, 37, 52, 66, 81].map((x) => (
            <span key={x} className="absolute top-1/2 h-2 w-2 -translate-y-1/2 rounded-full border border-hairline-strong bg-panel" style={{ left: `${x}%` }} />
          ))}
          <span className="absolute right-0 top-1/2 h-3.5 w-3.5 -translate-y-1/2 rounded-full border-2 border-flow bg-canvas" />
        </div>
        <p className="text-[12px] text-ink-faint">
          MVCC <span className="num text-ink-muted">AS OF</span> 스냅샷 타임머신은 Phase 3에서 활성화됩니다. 슬라이더를 과거 트랜잭션으로 끌면 이 화면 전체가 그 시점으로 되감깁니다.
        </p>
      </Tabs.Content>
    </Tabs.Root>
  )
}
