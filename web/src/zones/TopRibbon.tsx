import * as Tooltip from '@radix-ui/react-tooltip'
import { Activity, Bot, Eye, Sparkles } from 'lucide-react'
import clsx from 'clsx'
import type { Conn, Sample } from '../lib/stream'
import type { State } from '../lib/types'
import { Spark } from './Spark'

const tokens = {
  flow: 'oklch(0.8 0.13 210)',
  ok: 'oklch(0.74 0.15 162)',
  alert: 'oklch(0.68 0.19 15)',
}

function Metric(props: { label: string; value: string; spark: number[]; color: string; testId?: string }) {
  return (
    <div className="flex items-center gap-2 px-3">
      <div className="leading-tight">
        <div className="text-[10px] uppercase tracking-wider text-ink-faint">{props.label}</div>
        <div className="num text-[13px] text-ink" data-testid={props.testId}>{props.value}</div>
      </div>
      <Spark values={props.spark} color={props.color} />
    </div>
  )
}

/** Telemetry ribbon: connection, live rates and the autonomy switch. */
export function TopRibbon({ conn, state, history }: { conn: Conn; state: State | null; history: Sample[] }) {
  const last = history[history.length - 1]
  const hit = last?.hitRatio
  return (
    <header className="flex h-11 items-center border-b border-hairline bg-panel px-3">
      <div className="flex items-center gap-2 pr-4">
        <svg viewBox="0 0 32 32" className="h-5 w-5" aria-hidden>
          <path d="M8 22V10l8 7 8-7v12" fill="none" stroke="var(--color-flow)" strokeWidth="2.5" strokeLinejoin="round" />
        </svg>
        <span className="font-semibold tracking-tight">MS_DB</span>
        <span className="text-ink-faint">Studio</span>
      </div>

      <div
        className="flex items-center gap-1.5 rounded-full border border-hairline px-2 py-0.5 text-[11px]"
        data-testid="conn"
        data-state={conn}
      >
        <span
          className={clsx('h-1.5 w-1.5 rounded-full', {
            'bg-ok': conn === 'live',
            'bg-dirty animate-pulse': conn === 'connecting',
            'bg-alert': conn === 'offline',
          })}
        />
        {conn === 'live' ? 'Live' : conn === 'connecting' ? 'Connecting' : 'Offline'}
      </div>

      <div className="ml-4 flex divide-x divide-hairline">
        <Metric label="ops/s" value={last ? last.opsPerSec.toFixed(0) : '—'} spark={history.map((h) => h.opsPerSec)} color={tokens.flow} />
        <Metric
          label="hit ratio"
          value={hit == null ? '—' : `${(hit * 100).toFixed(1)}%`}
          spark={history.map((h) => h.hitRatio ?? 0)}
          color={tokens.ok}
        />
        <Metric label="evict/s" value={last ? last.evictPerSec.toFixed(0) : '—'} spark={history.map((h) => h.evictPerSec)} color={tokens.alert} />
        <div className="flex items-center gap-2 px-3">
          <Activity className="h-3.5 w-3.5 text-ink-faint" />
          <span className="text-[11px] text-ink-faint">dropped</span>
          <span className={clsx('num', state && state.stats.dropped > 0 ? 'text-alert' : 'text-ink-muted')}>
            {state?.stats.dropped ?? 0}
          </span>
        </div>
      </div>

      <Tooltip.Provider delayDuration={150}>
        <div className="ml-auto flex items-center rounded-md border border-hairline bg-canvas p-0.5 text-[11px]" role="radiogroup" aria-label="Autonomy">
          <span className="flex items-center gap-1 rounded bg-raised px-2 py-1 text-ink" role="radio" aria-checked>
            <Eye className="h-3 w-3" /> Observe
          </span>
          {[
            { icon: Sparkles, label: 'Suggest' },
            { icon: Bot, label: 'Autopilot' },
          ].map(({ icon: Icon, label }) => (
            <Tooltip.Root key={label}>
              <Tooltip.Trigger asChild>
                <span className="flex cursor-not-allowed items-center gap-1 px-2 py-1 text-ink-faint" role="radio" aria-checked={false} aria-disabled>
                  <Icon className="h-3 w-3" /> {label}
                </span>
              </Tooltip.Trigger>
              <Tooltip.Portal>
                <Tooltip.Content className="rounded border border-hairline bg-overlay px-2 py-1 text-[11px] text-ink-muted" sideOffset={6}>
                  AI가 엔진을 바꾸는 단계 — Phase 4 이후. 지금은 관찰만 합니다.
                </Tooltip.Content>
              </Tooltip.Portal>
            </Tooltip.Root>
          ))}
        </div>
      </Tooltip.Provider>
    </header>
  )
}
