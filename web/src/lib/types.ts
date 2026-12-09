// Mirrors studio/engine.go and studio/hub.go.
export const INVALID_PAGE = 4294967295

export interface FrameInfo {
  frame: number
  page: number
  pins: number
  dirty: boolean
  lruRank: number
}
export interface NodeInfo {
  page: number
  leaf: boolean
  depth: number
  keys: number[]
  children?: number[]
  next: number
}
export interface TreeSnapshot {
  root: number
  height: number
  leafMax: number
  internalMax: number
  nodes: NodeInfo[]
  truncated: boolean
}
export interface Stats {
  keys: number
  ops: number
  poolSize: number
  dropped: number
}
export interface State {
  pool: FrameInfo[]
  tree: TreeSnapshot
  stats: Stats
}
export type EventKind =
  | 'BufferHit' | 'BufferMiss' | 'BufferEvict' | 'BufferWriteBack'
  | 'BTreeSplit' | 'BTreeMerge' | 'BTreeBorrow' | 'BTreeRootChange'
export interface EngineEvent {
  seq: number
  kind: EventKind
  page: number
  arg: number
}
export interface Frame {
  frame: number
  counts: Partial<Record<EventKind, number>>
  events: EngineEvent[]
  dropped: number
  state?: State
}
export type Command =
  | { op: 'insert_range'; from: number; to: number }
  | { op: 'insert_random'; count: number }
  | { op: 'delete_random'; count: number }
  | { op: 'reset' }
