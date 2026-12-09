import { Background, Handle, Position, ReactFlow, useReactFlow, useViewport, type Edge, type Node, type NodeProps, type Rect } from '@xyflow/react'
import { hierarchy, tree as d3tree } from 'd3-hierarchy'
import { Pause, Play, StepForward } from 'lucide-react'
import clsx from 'clsx'
import { memo, useEffect, useMemo, useRef, type RefObject } from 'react'
import type { Activity } from '../lib/stream'
import type { NodeInfo, TreeSnapshot } from '../lib/types'

type TreeNodeData = { info: NodeInfo; flashKey: number | null; slots: number }

const KEY_W = 34
const NODE_PAD = 12
const NODE_H = 52

/** Below this zoom level keys are unreadable, so pages switch to a compact
 *  rendering (semantic zoom): one solid block per used slot, coloured by node
 *  kind, so the tree's shape and fill stay legible even with hundreds of pages. */
const COMPACT_BELOW = 0.45

/** One B+Tree page: its keys as cells, PEV2-style with the one number that
 *  matters (page id) up front. Violet flash = the engine just restructured it. */
const PageNode = memo(function PageNode({ data }: NodeProps<Node<TreeNodeData>>) {
  const { info, flashKey, slots } = data
  const compact = useViewport().zoom < COMPACT_BELOW
  return (
    <div
      key={flashKey ?? 'still'}
      className={clsx(
        'rounded-md border bg-raised',
        compact ? 'p-1.5' : 'px-1.5 pb-1.5 pt-1',
        info.leaf ? 'border-hairline' : 'border-hairline-strong',
        flashKey != null && 'flash-intel',
      )}
      style={{ width: slots * KEY_W + NODE_PAD, height: compact ? NODE_H : undefined }}
      data-testid="tree-node"
      title={`p${info.page} · ${info.leaf ? 'leaf' : 'internal'} · ${info.keys.join(', ')}`}
    >
      <Handle type="target" position={Position.Top} className="!h-1 !w-1 !border-0 !bg-hairline-strong" />
      {compact ? (
        <div className="flex h-full gap-1">
          {Array.from({ length: slots }, (_, i) => (
            <div
              key={i}
              className={clsx('flex-1 rounded-sm', i < info.keys.length ? (info.leaf ? 'bg-flow/70' : 'bg-ink/60') : 'bg-canvas')}
            />
          ))}
        </div>
      ) : (
        <>
          <div className="mb-1 flex items-center justify-between text-[9px] uppercase tracking-wider text-ink-faint">
            <span>{info.leaf ? 'leaf' : 'node'}</span>
            <span className="num normal-case">p{info.page}</span>
          </div>
          <div className="flex gap-0.5">
            {Array.from({ length: slots }, (_, i) => (
              <div
                key={i}
                className={clsx(
                  'num flex h-5 items-center justify-center rounded-sm text-[10px]',
                  i < info.keys.length ? (info.leaf ? 'bg-canvas text-flow' : 'bg-canvas text-ink') : 'border border-dashed border-hairline',
                )}
                style={{ width: KEY_W - 2 }}
              >
                {i < info.keys.length ? info.keys[i] : ''}
              </div>
            ))}
          </div>
        </>
      )}
      <Handle type="source" position={Position.Bottom} className="!h-1 !w-1 !border-0 !bg-hairline-strong" />
    </div>
  )
})

const nodeTypes = { page: PageNode }

function layout(t: TreeSnapshot, activity: Activity) {
  const byPage = new Map(t.nodes.map((n) => [n.page, n]))
  const root = byPage.get(t.root)
  if (!root) return { nodes: [] as Node<TreeNodeData>[], edges: [] as Edge[], bounds: null }
  const h = hierarchy(root, (n) => (n.children ?? []).map((c) => byPage.get(c)).filter((c): c is NodeInfo => !!c))
  const maxSlots = Math.max(t.leafMax, t.internalMax)
  const w = maxSlots * KEY_W + NODE_PAD + 14
  d3tree<NodeInfo>().nodeSize([w, 110])(h)

  const nodes: Node<TreeNodeData>[] = []
  const edges: Edge[] = []
  h.each((d) => {
    const info = d.data
    nodes.push({
      id: String(info.page),
      type: 'page',
      position: { x: d.x ?? 0, y: d.y ?? 0 },
      data: { info, flashKey: activity.structural.get(info.page) ?? null, slots: info.leaf ? t.leafMax : t.internalMax },
      draggable: false,
    })
    if (d.parent) {
      edges.push({ id: `${d.parent.data.page}-${info.page}`, source: String(d.parent.data.page), target: String(info.page), type: 'smoothstep' })
    }
  })
  // Bounds come from the layout itself, so fitting never waits for React Flow
  // to measure the nodes.
  const xs = nodes.map((n) => n.position.x)
  const ys = nodes.map((n) => n.position.y)
  const bounds: Rect = {
    x: Math.min(...xs),
    y: Math.min(...ys),
    width: Math.max(...xs) - Math.min(...xs) + w,
    height: Math.max(...ys) - Math.min(...ys) + NODE_H,
  }
  return { nodes, edges, bounds }
}

/** Live B+Tree. Pause + Step replays the engine one frame at a time, so a
 *  split or merge can be watched as it happens (explorable-explanation style). */
export function TreeView(props: {
  tree: TreeSnapshot | null
  activity: Activity
  paused: boolean
  queued: number
  onPause: () => void
  onResume: () => void
  onStep: () => void
}) {
  const { tree, activity } = props
  const { nodes, edges, bounds } = useMemo(() => (tree ? layout(tree, activity) : { nodes: [], edges: [], bounds: null }), [tree, activity])
  const shape = tree ? `${tree.height}:${tree.nodes.length}` : ''
  const box = useRef<HTMLElement>(null)

  return (
    <section ref={box} className="relative min-h-0 flex-1 bg-canvas">
      <div className="absolute left-3 top-2.5 z-10 flex items-center gap-2">
        <h2 className="text-[10px] font-medium uppercase tracking-wider text-ink-faint">B+Tree · live</h2>
        <span className="text-[10px] text-ink-faint">scroll to zoom · drag to pan</span>
        {tree?.truncated && <span className="text-[10px] text-dirty">showing first {tree.nodes.length} nodes</span>}
      </div>
      <div className="absolute right-3 top-2 z-10 flex items-center gap-1">
        {props.paused ? (
          <>
            <span className="num mr-1 text-[11px] text-ink-faint">{props.queued} queued</span>
            <button onClick={props.onStep} disabled={!props.queued} className="rounded-md border border-hairline bg-raised p-1.5 text-ink-muted hover:text-ink disabled:opacity-40" aria-label="Step one frame">
              <StepForward className="h-3.5 w-3.5" />
            </button>
            <button onClick={props.onResume} className="rounded-md border border-hairline bg-raised p-1.5 text-ink-muted hover:text-ink" aria-label="Resume">
              <Play className="h-3.5 w-3.5" />
            </button>
          </>
        ) : (
          <button onClick={props.onPause} className="rounded-md border border-hairline bg-raised p-1.5 text-ink-muted hover:text-ink" aria-label="Pause">
            <Pause className="h-3.5 w-3.5" />
          </button>
        )}
      </div>
      <ReactFlow
        key={shape === '' ? 'empty' : undefined}
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        fitView
        fitViewOptions={{ padding: 0.15, maxZoom: 1.2 }}
        minZoom={0.02}
        nodesConnectable={false}
        proOptions={{ hideAttribution: true }}
      >
        <Background gap={24} size={1} color="oklch(0.3 0.02 262)" />
        <FitOnShapeChange shape={shape} bounds={bounds} box={box} />
      </ReactFlow>
    </section>
  )
}

/** Smallest zoom at which key labels stay readable on the initial fit. */
const READABLE_ZOOM = 0.5

/**
 * Re-fit when the tree grows or shrinks, not on every key change. A tree too
 * wide to fit at a readable zoom is anchored root-top-centre at READABLE_ZOOM
 * instead, so the user pans across leaves rather than squinting at dots.
 */
function FitOnShapeChange({ shape, bounds, box }: { shape: string; bounds: Rect | null; box: RefObject<HTMLElement | null> }) {
  const rf = useReactFlow()
  useEffect(() => {
    if (!bounds) return
    const id = requestAnimationFrame(() => {
      const el = box.current
      const w = el?.clientWidth ?? 0
      const h = el?.clientHeight ?? 0
      const fit = Math.min(w / bounds.width, h / bounds.height) * 0.88
      if (!el || fit >= READABLE_ZOOM) {
        rf.fitBounds(bounds, { padding: 0.12, duration: 200 })
        return
      }
      const cx = bounds.x + bounds.width / 2
      rf.setViewport({ x: w / 2 - cx * READABLE_ZOOM, y: 48 - bounds.y * READABLE_ZOOM, zoom: READABLE_ZOOM }, { duration: 200 })
    })
    return () => cancelAnimationFrame(id)
    // eslint-disable-next-line react-hooks/exhaustive-deps -- refit on shape only
  }, [shape, rf])
  return null
}
