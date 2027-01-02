import { Clapperboard } from 'lucide-react'
import type { Scene } from '../lib/replay'

/** Static demo only: says that the screen replays a recorded session of
 *  the real engine, and what the current part of it shows. */
export function ReplayBanner({ scene }: { scene: Scene | null }) {
  return (
    <div data-testid="replay-banner"
      className="flex items-start gap-3 border-b border-hairline bg-raised px-4 py-2 text-[12px]">
      <Clapperboard className="mt-0.5 h-4 w-4 shrink-0 text-ink-faint" />
      <div className="min-w-0 flex-1">
        <div className="text-ink">
          <span className="text-ink-faint">녹화 재생 데모 · </span>
          {scene?.title ?? '불러오는 중…'}
        </div>
        {scene?.note && <div className="text-[11px] text-ink-muted">{scene.note}</div>}
      </div>
      <a href="https://github.com/MinseongKim-dev/ms_db" target="_blank" rel="noreferrer"
        title="실제 Go 엔진에서 녹화한 프레임이에요. 직접 돌리려면 저장소에서 make studio"
        className="shrink-0 rounded-md border border-hairline px-2.5 py-1 text-ink-muted hover:text-ink">
        GitHub
      </a>
    </div>
  )
}
