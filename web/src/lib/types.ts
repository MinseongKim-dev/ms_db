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
export interface TxnStats {
  active: number
  lastCSN: number
  begun: number
  committed: number
  aborted: number
  syncs: number
}
export interface WALStats {
  bytes: number
  nextLSN: number
  flushedLSN: number
  flushes: number
  checkpoints: number
}
export interface TableInfo {
  name: string
  indexes: string[]
}
export interface NodeStatus {
  url: string
  up: boolean
  id: number
  term: number
  role: string
  leaderHint: number
  commitIndex: number
  lastApplied: number
  logLen: number
  lastCSN: number
  appliedIndex: number
  error?: string
}
export interface State {
  pool: FrameInfo[] // demo_k index pool
  heap: FrameInfo[] // demo table pool
  tree: TreeSnapshot
  stats: Stats
  txn: TxnStats
  wal: WALStats
  tables: TableInfo[]
  cluster: NodeStatus[]
  inTxn: boolean
}
export interface SQLResult {
  columns?: string[]
  rows?: string[][]
  rowsAffected: number
  commitCSN?: number
  plan?: string
  error?: string
  inTxn: boolean
}
export type EventKind =
  | 'BufferHit' | 'BufferMiss' | 'BufferEvict' | 'BufferWriteBack'
  | 'BTreeSplit' | 'BTreeMerge' | 'BTreeBorrow' | 'BTreeRootChange'
  | 'TxnBegin' | 'TxnCommit' | 'TxnAbort' | 'WALFlush' | 'Checkpoint'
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
