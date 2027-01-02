import { useCallback, useEffect, useRef, useState } from 'react'
import type { EngineEvent, EventKind, Frame, State } from './types'

export type Conn = 'connecting' | 'live' | 'offline'

export type LogEntry =
  | ({ type: 'event' } & EngineEvent)
  | { type: 'drop'; seq: number; count: number }

export interface Sample {
  t: number // seconds
  opsPerSec: number
  hitRatio: number | null
  evictPerSec: number
}

export interface Activity {
  /** Frame number in which each page last changed structurally. */
  structural: Map<number, number>
  /** Pages touched by buffer events in the latest frame, by kind. */
  buffer: Map<number, EventKind>
}

const LOG_LIMIT = 400
const HISTORY = 120 // samples kept for sparklines

const STRUCTURAL: EventKind[] = ['BTreeSplit', 'BTreeMerge', 'BTreeBorrow', 'BTreeRootChange']

/**
 * useStudio keeps one EventSource on /api/events and turns frames into UI
 * state. Every frame that the server sends carries the full engine state, so
 * a missed frame (or a reconnect) never leaves the view out of sync: the next
 * frame simply replaces it.
 */
export function useStudio() {
  const [conn, setConn] = useState<Conn>('connecting')
  const [state, setState] = useState<State | null>(null)
  const [frameNo, setFrameNo] = useState(0)
  const [log, setLog] = useState<LogEntry[]>([])
  const [history, setHistory] = useState<Sample[]>([])
  const [activity, setActivity] = useState<Activity>({ structural: new Map(), buffer: new Map() })
  const [paused, setPaused] = useState(false)
  const [queued, setQueued] = useState(0)
  const [frameError, setFrameError] = useState('')

  const pausedRef = useRef(false)
  const queue = useRef<Frame[]>([])
  const prev = useRef<{ t: number; ops: number; dropped: number } | null>(null)
  const window5s = useRef<{ t: number; hits: number; misses: number; evicts: number }[]>([])

  const apply = useCallback((f: Frame) => {
    if (f.state) setState(f.state)
    setFrameError(f.error ?? '')
    setFrameNo(f.frame)

    // Event log, with a marker wherever the bus had to drop events.
    const now = performance.now() / 1000
    const p = prev.current
    const entries: LogEntry[] = []
    if (p && f.dropped > p.dropped) {
      entries.push({ type: 'drop', seq: f.events[0]?.seq ?? 0, count: f.dropped - p.dropped })
    }
    for (const e of f.events) entries.push({ type: 'event', ...e })
    if (entries.length) setLog((l) => [...l, ...entries].slice(-LOG_LIMIT))

    // Which pages to highlight.
    setActivity((a) => {
      const structural = new Map(a.structural)
      const buffer = new Map<number, EventKind>()
      for (const e of f.events) {
        if (STRUCTURAL.includes(e.kind)) structural.set(e.page, f.frame)
        else if (e.kind.startsWith('Buffer')) buffer.set(e.page, e.kind)
      }
      for (const [page, n] of structural) if (f.frame - n > 30) structural.delete(page)
      return { structural, buffer }
    })

    // Ribbon metrics: rates over the time since the previous frame, hit
    // ratio over the last five seconds.
    const ops = f.state?.stats.ops ?? p?.ops ?? 0
    const c = f.counts
    const w = window5s.current
    w.push({ t: now, hits: c.BufferHit ?? 0, misses: c.BufferMiss ?? 0, evicts: c.BufferEvict ?? 0 })
    while (w.length && now - w[0].t > 5) w.shift()
    if (p) {
      const dt = Math.max(now - p.t, 0.05)
      const hits = w.reduce((s, x) => s + x.hits, 0)
      const misses = w.reduce((s, x) => s + x.misses, 0)
      const sample: Sample = {
        t: now,
        opsPerSec: Math.max(0, ops - p.ops) / dt,
        hitRatio: hits + misses ? hits / (hits + misses) : null,
        evictPerSec: (c.BufferEvict ?? 0) / dt,
      }
      setHistory((h) => [...h, sample].slice(-HISTORY))
    }
    prev.current = { t: now, ops, dropped: f.dropped }
  }, [])

  useEffect(() => {
    let es: EventSource | null = null
    let retry: number | undefined
    const connect = () => {
      setConn('connecting')
      es = new EventSource('/api/events')
      es.onopen = () => setConn('live')
      es.onmessage = (msg) => {
        const f = JSON.parse(msg.data) as Frame
        if (pausedRef.current) {
          queue.current.push(f)
          if (queue.current.length > 600) queue.current.shift()
          setQueued(queue.current.length)
        } else {
          apply(f)
        }
      }
      es.onerror = () => {
        setConn('offline')
        es?.close()
        retry = window.setTimeout(connect, 1000)
      }
    }
    connect()
    return () => {
      es?.close()
      window.clearTimeout(retry)
    }
  }, [apply])

  const pause = useCallback(() => {
    pausedRef.current = true
    setPaused(true)
  }, [])
  const resume = useCallback(() => {
    pausedRef.current = false
    setPaused(false)
    const q = queue.current
    queue.current = []
    setQueued(0)
    for (const f of q) apply(f)
  }, [apply])
  /** Applies the next queued frame while paused: watch the engine change one
   *  frame (≈100 ms of work) at a time. */
  const step = useCallback(() => {
    const f = queue.current.shift()
    setQueued(queue.current.length)
    if (f) apply(f)
  }, [apply])

  return { conn, state, frameError, frameNo, log, history, activity, paused, queued, pause, resume, step }
}
