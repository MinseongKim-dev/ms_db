import { REPLAY, REPLAY_REFUSED } from './replay'
import type { Command, CommandResult, SQLResult } from './types'

export async function runCommand(c: Command): Promise<CommandResult> {
  if (REPLAY) throw new Error(REPLAY_REFUSED)
  const res = await fetch('/api/workload', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(c),
  })
  if (!res.ok) throw new Error(await res.text())
  return (await res.json()) as CommandResult
}

/** One line on what a command did, for the console status. */
export function outcome(c: Command, r: CommandResult): string {
  if (c.op === 'reopen' && r.recovery) {
    const x = r.recovery
    const rec = `recovery read ${x.Records} log records, redid ${x.Redone}, rolled back ${x.Losers?.length ?? 0} transactions`
    return r.closeError ? `reopen → close failed first (${r.closeError}); ${rec}` : `reopen → ${rec}`
  }
  return `${describe(c)} → ${r.applied} applied`
}

/** Parses console input such as "insert 1..200", "insert random 50",
 *  "delete random 20" or "reset". Returns null when it does not parse. */
export function parseCommand(input: string): Command | null {
  const s = input.trim().toLowerCase().replace(/\s+/g, ' ')
  let m = s.match(/^insert (-?\d+)\s*\.\.\s*(-?\d+)$/)
  if (m) return { op: 'insert_range', from: +m[1], to: +m[2] }
  m = s.match(/^insert random (\d+)$/)
  if (m) return { op: 'insert_random', count: +m[1] }
  m = s.match(/^delete random (\d+)$/)
  if (m) return { op: 'delete_random', count: +m[1] }
  if (s === 'reset') return { op: 'reset' }
  if (s === 'reopen') return { op: 'reopen' }
  return null
}

export function describe(c: Command): string {
  switch (c.op) {
    case 'insert_range': return `insert ${c.from}..${c.to}`
    case 'insert_random': return `insert random ${c.count}`
    case 'delete_random': return `delete random ${c.count}`
    case 'reset': return 'reset'
    case 'reopen': return 'reopen'
  }
}

export async function runSQL(sql: string): Promise<SQLResult> {
  if (REPLAY) throw new Error(REPLAY_REFUSED)
  const res = await fetch('/api/sql', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ sql }),
  })
  if (!res.ok) throw new Error(await res.text())
  return (await res.json()) as SQLResult
}

/** A read-only SELECT (AS OF allowed) outside the console's session, so it
 *  never runs inside or aborts a transaction the user opened there. */
export async function runQuery(sql: string): Promise<SQLResult> {
  if (REPLAY) throw new Error(REPLAY_REFUSED)
  const res = await fetch('/api/query', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ sql }),
  })
  if (!res.ok) throw new Error(await res.text())
  return (await res.json()) as SQLResult
}

export async function checkpoint(): Promise<void> {
  if (REPLAY) throw new Error(REPLAY_REFUSED)
  const res = await fetch('/api/checkpoint', { method: 'POST' })
  if (!res.ok) throw new Error(await res.text())
}
