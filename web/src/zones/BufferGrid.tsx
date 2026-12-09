import { useEffect, useRef } from 'react'
import type { Activity } from '../lib/stream'
import type { FrameInfo } from '../lib/types'
import { INVALID_PAGE } from '../lib/types'

const COLORS = {
  canvas: 'oklch(0.145 0.012 262)',
  raised: 'oklch(0.215 0.016 262)',
  hairline: 'oklch(0.29 0.018 262)',
  ink: 'oklch(0.94 0.008 262)',
  pinned: 'oklch(0.88 0.01 262)',
  faint: 'oklch(0.55 0.016 262)',
  flow: 'oklch(0.8 0.13 210)',
  ok: 'oklch(0.74 0.15 162)',
  dirty: 'oklch(0.8 0.15 75)',
  alert: 'oklch(0.68 0.19 15)',
}

const CELL = 64
const GAP = 6

/**
 * Buffer pool frames on a canvas. Fill = page state (clean / dirty / free),
 * thick white border = pinned, coral ring = next LRU victim, number in the
 * corner = LRU rank. Cells pulse for one frame when they are hit (cyan) or
 * freshly loaded on a miss (coral).
 */
export function BufferGrid({ pool, activity }: { pool: FrameInfo[]; activity: Activity }) {
  const ref = useRef<HTMLCanvasElement>(null)
  const cols = 4
  const rows = Math.max(1, Math.ceil(pool.length / cols))

  useEffect(() => {
    const c = ref.current
    if (!c) return
    const dpr = window.devicePixelRatio || 1
    const w = cols * CELL + (cols - 1) * GAP
    const h = rows * CELL + (rows - 1) * GAP
    c.width = w * dpr
    c.height = h * dpr
    c.style.width = `${w}px`
    c.style.height = `${h}px`
    const g = c.getContext('2d')!
    g.setTransform(dpr, 0, 0, dpr, 0, 0)
    g.clearRect(0, 0, w, h)

    pool.forEach((f, i) => {
      const x = (i % cols) * (CELL + GAP)
      const y = Math.floor(i / cols) * (CELL + GAP)
      const free = f.page === INVALID_PAGE
      const touched = free ? undefined : activity.buffer.get(f.page)

      g.beginPath()
      g.roundRect(x + 0.5, y + 0.5, CELL - 1, CELL - 1, 7)
      g.fillStyle = free ? COLORS.canvas : COLORS.raised
      g.fill()
      if (!free) {
        g.save()
        g.clip()
        g.fillStyle = f.dirty ? COLORS.dirty : COLORS.ok
        g.globalAlpha = 0.16
        g.fillRect(x, y, CELL, CELL)
        g.restore()
      }
      if (touched === 'BufferHit' || touched === 'BufferMiss') {
        g.save()
        g.shadowColor = touched === 'BufferHit' ? COLORS.flow : COLORS.alert
        g.shadowBlur = 14
        g.strokeStyle = g.shadowColor
        g.lineWidth = 2
        g.stroke()
        g.restore()
      } else {
        g.setLineDash(free ? [4, 4] : [])
        g.lineWidth = f.pins > 0 ? 2.5 : 1
        g.strokeStyle = f.pins > 0 ? COLORS.pinned : f.lruRank === 0 ? COLORS.alert : COLORS.hairline
        g.stroke()
        g.setLineDash([])
      }

      g.font = '500 10px "Geist Mono", monospace'
      g.textBaseline = 'top'
      g.fillStyle = COLORS.faint
      g.fillText(`f${f.frame}`, x + 7, y + 7)
      if (free) {
        g.fillText('free', x + 7, y + CELL - 18)
        return
      }
      g.font = '600 15px "Geist Mono", monospace'
      g.fillStyle = COLORS.ink
      g.fillText(`p${f.page}`, x + 7, y + 24)
      g.font = '500 10px "Geist Mono", monospace'
      g.fillStyle = f.dirty ? COLORS.dirty : COLORS.ok
      g.fillText(f.dirty ? 'dirty' : 'clean', x + 7, y + CELL - 18)
      if (f.pins > 0) {
        g.fillStyle = COLORS.pinned
        g.textAlign = 'right'
        g.fillText(`pin ${f.pins}`, x + CELL - 7, y + 7)
        g.textAlign = 'left'
      } else if (f.lruRank >= 0) {
        g.fillStyle = f.lruRank === 0 ? COLORS.alert : COLORS.faint
        g.textAlign = 'right'
        g.fillText(f.lruRank === 0 ? 'next' : `#${f.lruRank}`, x + CELL - 7, y + 7)
        g.textAlign = 'left'
      }
    })
  }, [pool, activity, rows])

  return (
    <div>
      <canvas ref={ref} data-testid="buffer-grid" data-frames={pool.length} role="img" aria-label={`Buffer pool with ${pool.length} frames`} />
      <ul className="mt-3 grid grid-cols-2 gap-x-3 gap-y-1 text-[11px] text-ink-faint">
        <li className="flex items-center gap-1.5"><i className="h-2.5 w-2.5 rounded-sm bg-ok/40" /> clean</li>
        <li className="flex items-center gap-1.5"><i className="h-2.5 w-2.5 rounded-sm bg-dirty/50" /> dirty</li>
        <li className="flex items-center gap-1.5"><i className="h-2.5 w-2.5 rounded-sm border-2 border-ink" /> pinned</li>
        <li className="flex items-center gap-1.5"><i className="h-2.5 w-2.5 rounded-sm border border-flow shadow-[0_0_6px_var(--color-flow)]" /> hit (this frame)</li>
        <li className="flex items-center gap-1.5"><i className="h-2.5 w-2.5 rounded-sm border border-alert shadow-[0_0_6px_var(--color-alert)]" /> miss (this frame)</li>
        <li className="flex items-center gap-1.5"><i className="h-2.5 w-2.5 rounded-sm border border-alert" /> next victim</li>
      </ul>
    </div>
  )
}
