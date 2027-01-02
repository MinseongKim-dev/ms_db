import { OctagonAlert } from 'lucide-react'
import { useState } from 'react'
import type { Command, State } from '../lib/types'

/**
 * Shown only when the engine cannot take work, so the rest of the screen is
 * never mistaken for a live, healthy database. After a failed write or fsync
 * the engine stops every commit (fail-stop): nobody knows what reached the
 * disk, and only recovery from what is really there can go on safely.
 * Reopen closes the database and opens it again, which runs ARIES recovery
 * exactly as a restart would.
 */
export function EngineBanner({ state, frameError, run }: {
  state: State | null
  frameError: string
  run: (c: Command) => Promise<void>
}) {
  const [busy, setBusy] = useState(false)
  const engine = state?.engine
  if (!frameError && (!engine || engine.state === 'running')) return null

  const title = frameError
    ? '엔진 상태를 읽지 못했습니다. 화면의 숫자는 마지막으로 읽은 값입니다.'
    : engine?.state === 'stopped'
      ? '엔진이 멈췄습니다. 쓰기나 fsync가 실패해서 모든 커밋을 거절합니다.'
      : '열린 데이터베이스가 없습니다.'
  const reopen = async () => {
    setBusy(true)
    try {
      await run({ op: 'reopen' })
    } finally {
      setBusy(false)
    }
  }

  return (
    <div role="alert" data-testid="engine-banner" data-state={frameError ? 'error' : engine?.state}
      className="flex items-center gap-3 border-b border-alert/40 bg-alert/10 px-4 py-2 text-[12px]">
      <OctagonAlert className="h-4 w-4 shrink-0 text-alert" />
      <div className="min-w-0 flex-1">
        <div className="text-ink">{title}</div>
        <div className="num truncate text-[11px] text-ink-faint" title={frameError || engine?.error}>{frameError || engine?.error}</div>
      </div>
      <button
        onClick={reopen}
        disabled={busy}
        data-testid="engine-reopen"
        title="데이터베이스를 닫고 다시 엽니다. 재시작과 똑같이 ARIES 복구가 디스크에 실제로 남은 것에서 다시 시작합니다. 콘솔에서 열어 둔 트랜잭션은 사라집니다."
        className="shrink-0 rounded-md border border-alert/50 bg-raised px-2.5 py-1 text-ink hover:border-alert disabled:opacity-50"
      >
        {busy ? 'Recovering…' : 'Reopen (run recovery)'}
      </button>
    </div>
  )
}
