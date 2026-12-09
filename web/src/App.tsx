import { useCallback, useEffect, useState } from 'react'
import { describe, runCommand } from './lib/api'
import { useStudio } from './lib/stream'
import type { Command } from './lib/types'
import { BottomDock } from './zones/BottomDock'
import { BufferGrid } from './zones/BufferGrid'
import { Console } from './zones/Console'
import { LeftRail } from './zones/LeftRail'
import { TopRibbon } from './zones/TopRibbon'
import { TreeView } from './zones/TreeView'
import { ZoneBoundary } from './zones/ZoneBoundary'

export function App() {
  const s = useStudio()
  const [lastResult, setLastResult] = useState('')
  const [auto, setAuto] = useState(false)

  const run = useCallback(async (c: Command) => {
    try {
      const n = await runCommand(c)
      setLastResult(`${describe(c)} → ${n} applied`)
    } catch (e) {
      setLastResult(`${describe(c)} failed: ${(e as Error).message}`)
    }
  }, [])

  // Random churn: a steady mix of inserts and deletes from the browser.
  useEffect(() => {
    if (!auto) return
    let flip = false
    const id = window.setInterval(() => {
      flip = !flip
      runCommand(flip ? { op: 'insert_random', count: 6 } : { op: 'delete_random', count: 4 }).catch(() => {})
    }, 150)
    return () => window.clearInterval(id)
  }, [auto])

  return (
    <div className="flex h-full flex-col">
      <ZoneBoundary name="Ribbon">
        <TopRibbon conn={s.conn} state={s.state} history={s.history} />
      </ZoneBoundary>
      <div className="flex min-h-0 flex-1">
        <ZoneBoundary name="Objects">
          <LeftRail state={s.state} run={run} auto={auto} setAuto={setAuto} />
        </ZoneBoundary>
        <main className="flex min-w-0 flex-1 flex-col">
          <ZoneBoundary name="Console">
            <Console run={run} lastResult={lastResult} />
          </ZoneBoundary>
          <ZoneBoundary name="B+Tree">
            <TreeView
              tree={s.state?.tree ?? null}
              activity={s.activity}
              paused={s.paused}
              queued={s.queued}
              onPause={s.pause}
              onResume={s.resume}
              onStep={s.step}
            />
          </ZoneBoundary>
        </main>
        <aside className="w-[332px] shrink-0 overflow-y-auto border-l border-hairline bg-panel p-4">
          <h2 className="mb-3 text-[10px] font-medium uppercase tracking-wider text-ink-faint">Buffer pool · X-Ray</h2>
          <ZoneBoundary name="Buffer pool">
            <BufferGrid pool={s.state?.pool ?? []} activity={s.activity} />
          </ZoneBoundary>
          <div className="mt-6 rounded-md border border-dashed border-hairline p-3 text-[11px] leading-relaxed text-ink-faint">
            <div className="mb-1 text-[10px] uppercase tracking-wider">Query DAG</div>
            Phase 2 실행기가 들어오면 이 패널에 쿼리 실행 파이프라인이 그려집니다. 노드 표시 방식은 왼쪽 B+Tree 뷰와 같습니다.
          </div>
        </aside>
      </div>
      <ZoneBoundary name="Events">
        <BottomDock log={s.log} />
      </ZoneBoundary>
    </div>
  )
}
