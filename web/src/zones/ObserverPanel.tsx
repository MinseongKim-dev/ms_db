import { Eye } from 'lucide-react'
import clsx from 'clsx'
import type { ObserverState } from '../lib/types'

const RULE_LABEL: Record<string, string> = {
  engine_stopped: 'Engine stopped',
  flush_stall: 'Status-log fsync stall',
  commit_stall: 'Commit stall',
  wal_no_checkpoint: 'WAL not checkpointed',
  conflict_storm: 'Serialization conflict storm',
  telemetry_drops: 'Telemetry drops',
}

function time(at: string): string {
  const d = new Date(at)
  return isNaN(d.getTime()) ? '' : d.toLocaleTimeString()
}

/** WAL and transaction observer: deterministic rules over the engine's
 *  counters. It only reports; it never acts on the engine. */
export function ObserverPanel({ observer }: { observer: ObserverState | null }) {
  if (!observer) return null
  const reports = [...observer.reports].reverse().slice(0, 6)
  return (
    <section data-testid="observer-panel">
      <h3 className="mb-2 flex items-center gap-1.5 text-[10px] font-medium uppercase tracking-wider text-ink-faint">
        <Eye className="h-3 w-3" /> Observer
        <span className="ml-auto num normal-case tracking-normal" data-testid="observer-active">
          {observer.active.length === 0 ? 'quiet' : `${observer.active.length} firing`}
        </span>
      </h3>
      {reports.length === 0 ? (
        <p className="text-[12px] text-ink-faint">No anomalies in the WAL or transactions.</p>
      ) : (
        <ul className="space-y-2">
          {reports.map((r) => {
            const firing = !r.cleared
            return (
              <li key={r.id} data-testid="observer-report" data-rule={r.rule}
                className={clsx('rounded-md border px-2 py-1.5 text-[12px]',
                  firing ? 'border-alert/50 bg-alert/10' : 'border-hairline bg-raised')}>
                <div className="flex items-baseline justify-between gap-2">
                  <span className="text-ink">{RULE_LABEL[r.rule] ?? r.rule}</span>
                  <span className="num shrink-0 text-[11px] text-ink-faint">{time(r.at)}{firing ? '' : ' · cleared'}</span>
                </div>
                <p className="mt-0.5 text-[11px] leading-snug text-ink-muted" title={`explained by ${r.explainedBy}`}>
                  {r.explanation}
                </p>
              </li>
            )
          })}
        </ul>
      )}
    </section>
  )
}
