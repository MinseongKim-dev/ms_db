import { useCallback, useEffect, useState } from 'react'
import { describe, outcome, runCommand } from './lib/api'
import { REPLAY } from './lib/replay'
import { useStudio } from './lib/stream'
import type { Command } from './lib/types'
import { BottomDock } from './zones/BottomDock'
import { BufferGrid } from './zones/BufferGrid'
import { Console } from './zones/Console'
import { EngineBanner } from './zones/EngineBanner'
import { EnginePanel } from './zones/EnginePanel'
import { LeftRail } from './zones/LeftRail'
import { ObserverPanel } from './zones/ObserverPanel'
import { ReplayBanner } from './zones/ReplayBanner'
import { TopRibbon } from './zones/TopRibbon'
import { TreeView } from './zones/TreeView'
import { ZoneBoundary } from './zones/ZoneBoundary'

export function App() {
  const s = useStudio()
  const [lastResult, setLastResult] = useState('')
  const [auto, setAuto] = useState(false)

  const run = useCallback(async (c: Command) => {
    try {
      const r = await runCommand(c)
      setLastResult(outcome(c, r))
    } catch (e) {
      setLastResult(`${describe(c)} failed: ${(e as Error).message}`)
    }
  }, [])

  // A stopped or closed engine refuses every write: churning on would only
  // pile up errors, so the switch turns itself off.
  const running = s.state?.engine.state === 'running'
  useEffect(() => {
    if (s.state && !running) setAuto(false)
  }, [s.state, running])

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
      {REPLAY && <ReplayBanner scene={s.scene} />}
      <EngineBanner state={s.state} frameError={s.frameError} run={run} />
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
          <h2 className="mb-3 text-[10px] font-medium uppercase tracking-wider text-ink-faint">Index pool · demo_k · X-Ray</h2>
          <ZoneBoundary name="Buffer pool">
            <BufferGrid pool={s.state?.pool ?? []} activity={s.activity} />
          </ZoneBoundary>
          <div className="mt-6">
            <ZoneBoundary name="Engine">
              <EnginePanel state={s.state} />
            </ZoneBoundary>
          </div>
          <div className="mt-6">
            <ZoneBoundary name="Observer">
              <ObserverPanel observer={s.observer} />
            </ZoneBoundary>
          </div>
        </aside>
      </div>
      <ZoneBoundary name="Events">
        <BottomDock log={s.log} lastCSN={s.state?.txn.lastCSN ?? 0} />
      </ZoneBoundary>
    </div>
  )
}
