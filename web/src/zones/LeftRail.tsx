import { Database, HardDrive, Layers } from 'lucide-react'
import type { Command, State } from '../lib/types'

function Row({ label, value, testId }: { label: string; value: string | number; testId?: string }) {
  return (
    <div className="flex justify-between py-0.5 text-[12px]">
      <span className="text-ink-faint">{label}</span>
      <span className="num text-ink-muted" data-testid={testId}>{value}</span>
    </div>
  )
}

const presets: { label: string; cmd: Command }[] = [
  { label: 'Insert 1..200', cmd: { op: 'insert_range', from: 1, to: 200 } },
  { label: 'Insert 100 random', cmd: { op: 'insert_random', count: 100 } },
  { label: 'Delete 50 random', cmd: { op: 'delete_random', count: 50 } },
  { label: 'Reset', cmd: { op: 'reset' } },
]

/** Object tree and quick workload actions. */
export function LeftRail({ state, run, auto, setAuto }: {
  state: State | null
  run: (c: Command) => void
  auto: boolean
  setAuto: (v: boolean) => void
}) {
  const nodes = state?.tree.nodes ?? []
  const leaves = nodes.filter((n) => n.leaf).length
  const leafEntries = state?.tree.truncated ? '—' : nodes.filter((n) => n.leaf).reduce((a, n) => a + n.keys.length, 0)
  const others = (state?.tables ?? []).filter((t) => t.name !== 'demo')
  const pool = state?.pool ?? []
  return (
    <aside className="flex w-60 shrink-0 flex-col gap-4 overflow-y-auto border-r border-hairline bg-panel p-3">
      <section>
        <h2 className="mb-2 text-[10px] font-medium uppercase tracking-wider text-ink-faint">Objects</h2>
        <div className="rounded-md border border-hairline bg-canvas p-2">
          <div className="mb-1 flex items-center gap-1.5 text-[12px]"><Database className="h-3.5 w-3.5 text-flow" /> demo (k, v)</div>
          <div className="ml-5">
            <div className="flex items-center gap-1.5 text-[12px] text-ink-muted"><Layers className="h-3.5 w-3.5" /> index demo_k</div>
            <div className="ml-5 mt-1">
              <Row label="rows" value={state?.stats.keys ?? 0} testId="key-count" />
              <Row label="entries" value={leafEntries} testId="index-entries" />
              <Row label="height" value={state?.tree.height ?? 0} testId="tree-height" />
              <Row label="nodes" value={`${nodes.length}${state?.tree.truncated ? '+' : ''}`} testId="tree-node-count" />
              <Row label="leaves" value={leaves} />
              <Row label="fanout" value={state ? `${state.tree.leafMax}/${state.tree.internalMax}` : '—'} />
            </div>
            <div className="mt-2 flex items-center gap-1.5 text-[12px] text-ink-muted"><HardDrive className="h-3.5 w-3.5" /> Index buffer pool</div>
            <div className="ml-5 mt-1">
              <Row label="frames" value={pool.length} testId="pool-size" />
              <Row label="pinned" value={pool.filter((f) => f.pins > 0).length} />
              <Row label="dirty" value={pool.filter((f) => f.dirty).length} />
            </div>
          </div>
          {others.map((t) => (
            <div key={t.name} className="mt-1.5 flex items-center gap-1.5 text-[12px] text-ink-muted" data-testid="table-item">
              <Database className="h-3.5 w-3.5 text-ink-faint" /> {t.name}
              {t.indexes.length > 0 && <span className="num text-[10px] text-ink-faint">({t.indexes.join(', ')})</span>}
            </div>
          ))}
        </div>
      </section>

      <section>
        <h2 className="mb-2 text-[10px] font-medium uppercase tracking-wider text-ink-faint">Workload</h2>
        <div className="flex flex-col gap-1.5">
          {presets.map((p) => (
            <button
              key={p.label}
              onClick={() => run(p.cmd)}
              className="rounded-md border border-hairline bg-raised px-2.5 py-1.5 text-left text-[12px] text-ink-muted transition hover:border-hairline-strong hover:text-ink"
            >
              {p.label}
            </button>
          ))}
          <label className="mt-1 flex cursor-pointer items-center justify-between rounded-md border border-hairline px-2.5 py-1.5 text-[12px] text-ink-muted">
            Random churn
            <input type="checkbox" checked={auto} onChange={(e) => setAuto(e.target.checked)} className="accent-[var(--color-flow)]" />
          </label>
        </div>
      </section>

      <p className="mt-auto text-[11px] leading-relaxed text-ink-faint">
        MVCC라서 DELETE·UPDATE도 인덱스 항목을 지우지 않습니다. 버전마다 항목이 남으므로 entries가 rows보다 많습니다. 보는 행위가 엔진을 바꾸지 않도록, Studio는 pin·LRU·이벤트를 건드리지 않는 읽기 전용 경로(PeekPage)로만 들여다봅니다.
      </p>
    </aside>
  )
}
