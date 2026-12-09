import { useEffect, useRef } from 'react'
import uPlot from 'uplot'

/** A 64×20 sparkline drawn with uPlot (canvas, cheap at 10 Hz). */
export function Spark({ values, color }: { values: number[]; color: string }) {
  const el = useRef<HTMLDivElement>(null)
  const plot = useRef<uPlot | null>(null)

  useEffect(() => {
    if (!el.current) return
    plot.current = new uPlot(
      {
        width: 64,
        height: 20,
        pxAlign: 0,
        cursor: { show: false },
        legend: { show: false },
        select: { show: false, left: 0, top: 0, width: 0, height: 0 },
        scales: { x: { time: false }, y: { range: (_u, _min, max) => [0, Math.max(max, 1e-9) * 1.15] } },
        axes: [{ show: false }, { show: false }],
        series: [{}, { stroke: color, width: 1.25, fill: color + '22', points: { show: false } }],
      },
      [[], []],
      el.current,
    )
    return () => plot.current?.destroy()
  }, [color])

  useEffect(() => {
    plot.current?.setData([values.map((_, i) => i), values])
  }, [values])

  return <div ref={el} className="h-5 w-16" aria-hidden />
}
