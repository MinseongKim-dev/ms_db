import type { Command, SQLResult } from './types'

export async function runCommand(c: Command): Promise<number> {
  const res = await fetch('/api/workload', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(c),
  })
  if (!res.ok) throw new Error(await res.text())
  return ((await res.json()) as { applied: number }).applied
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
  return null
}

export function describe(c: Command): string {
  switch (c.op) {
    case 'insert_range': return `insert ${c.from}..${c.to}`
    case 'insert_random': return `insert random ${c.count}`
    case 'delete_random': return `delete random ${c.count}`
    case 'reset': return 'reset'
  }
}

export async function runSQL(sql: string): Promise<SQLResult> {
  const res = await fetch('/api/sql', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ sql }),
  })
  if (!res.ok) throw new Error(await res.text())
  return (await res.json()) as SQLResult
}

export async function checkpoint(): Promise<void> {
  const res = await fetch('/api/checkpoint', { method: 'POST' })
  if (!res.ok) throw new Error(await res.text())
}
