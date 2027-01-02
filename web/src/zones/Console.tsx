import { Command as Cmdk } from 'cmdk'
import { CornerDownLeft, TerminalSquare } from 'lucide-react'
import { useEffect, useState } from 'react'
import { describe, parseCommand, runSQL } from '../lib/api'
import type { Command, SQLResult } from '../lib/types'

const suggestions: Command[] = [
  { op: 'insert_range', from: 1, to: 200 },
  { op: 'insert_range', from: 1, to: 2000 },
  { op: 'insert_random', count: 100 },
  { op: 'delete_random', count: 50 },
  { op: 'delete_random', count: 500 },
  { op: 'reset' },
  { op: 'reopen' },
]

const sqlSamples = [
  'SELECT k, v FROM demo WHERE k = 42',
  'SELECT COUNT(*), SUM(v) FROM demo WHERE k >= 100 AND k < 200',
  'BEGIN',
  'UPDATE demo SET v = v + 1 WHERE k = 7',
  'COMMIT',
  'SELECT * FROM _clients',
]

/**
 * Center-top console. Workload shorthands (insert 1..200, delete random 20,
 * reset) drive the demo table; anything else is real SQL run in one session,
 * so BEGIN … COMMIT spans several lines. A single-table SELECT also shows
 * the access path the planner chose (index range or seq scan).
 */
export function Console({ run, lastResult }: { run: (c: Command) => void; lastResult: string }) {
  const [input, setInput] = useState('')
  const [error, setError] = useState('')
  const [open, setOpen] = useState(false)
  const [result, setResult] = useState<SQLResult | null>(null)
  const [busy, setBusy] = useState(false)

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault()
        setOpen((o) => !o)
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [])

  const submit = async () => {
    const text = input.trim()
    if (!text) return
    const c = parseCommand(text)
    if (c) {
      setError('')
      setResult(null)
      run(c)
      return
    }
    setBusy(true)
    try {
      const r = await runSQL(text.replace(/;\s*$/, ''))
      setResult(r)
      setError(r.error ?? '')
    } catch (e) {
      setError((e as Error).message)
    } finally {
      setBusy(false)
    }
  }

  return (
    <section className="border-b border-hairline bg-panel px-4 py-3">
      <div className="flex items-center gap-2">
        <TerminalSquare className="h-4 w-4 text-ink-faint" />
        <input
          value={input}
          onChange={(e) => setInput(e.target.value)}
          onKeyDown={(e) => e.key === 'Enter' && submit()}
          placeholder="insert 1..200 · or SQL: SELECT * FROM demo WHERE k = 5"
          spellCheck={false}
          aria-label="Workload command or SQL"
          data-testid="console-input"
          className="num flex-1 bg-transparent text-[13px] text-ink outline-none placeholder:text-ink-faint"
        />
        <button
          onClick={submit}
          disabled={busy}
          data-testid="console-run"
          className="flex items-center gap-1 rounded-md border border-hairline bg-raised px-2 py-1 text-[12px] text-ink-muted hover:text-ink"
        >
          Run <CornerDownLeft className="h-3 w-3" />
        </button>
        <kbd className="num rounded border border-hairline px-1.5 py-0.5 text-[10px] text-ink-faint">⌘K</kbd>
      </div>
      <div className="mt-1.5 flex justify-between text-[11px]">
        <span className={error ? 'text-alert' : 'text-ink-faint'} data-testid="console-status">
          {error || (result ? summary(result) : lastResult) || '워크로드 단축어나 SQL을 입력하세요. BEGIN … COMMIT은 여러 줄에 걸쳐 이어집니다.'}
        </span>
        {result?.inTxn && <span className="num rounded border border-dirty/40 px-1.5 text-dirty" data-testid="in-txn">in transaction</span>}
      </div>
      {result?.columns && result.columns.length > 0 && (
        <div className="mt-2 max-h-40 overflow-auto rounded-md border border-hairline" data-testid="sql-result">
          <table className="num w-full text-[12px]">
            <thead className="sticky top-0 bg-raised text-ink-faint">
              <tr>{result.columns.map((c, i) => <th key={i} className="px-2 py-1 text-left font-normal">{c}</th>)}</tr>
            </thead>
            <tbody>
              {(result.rows ?? []).map((r, i) => (
                <tr key={i} className="border-t border-hairline text-ink-muted">
                  {r.map((v, j) => <td key={j} className="px-2 py-0.5">{v}</td>)}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      <Cmdk.Dialog
        open={open}
        onOpenChange={setOpen}
        label="Command palette"
        className="fixed left-1/2 top-[18%] z-50 w-[520px] -translate-x-1/2 overflow-hidden rounded-xl border border-hairline-strong bg-overlay shadow-2xl"
      >
        <Cmdk.Input placeholder="Run a workload…" className="w-full border-b border-hairline bg-transparent px-4 py-3 text-[14px] text-ink outline-none placeholder:text-ink-faint" />
        <Cmdk.List className="max-h-72 overflow-y-auto p-1.5">
          <Cmdk.Empty className="px-3 py-2 text-ink-faint">No matching command</Cmdk.Empty>
          <Cmdk.Group heading="Workload" className="text-[10px] uppercase tracking-wider text-ink-faint [&_[cmdk-group-heading]]:px-2 [&_[cmdk-group-heading]]:py-1">
            {suggestions.map((c) => (
              <Cmdk.Item
                key={describe(c)}
                onSelect={() => {
                  setOpen(false)
                  run(c)
                }}
                className="num cursor-pointer rounded-md px-3 py-2 text-[13px] normal-case tracking-normal text-ink-muted data-[selected=true]:bg-raised data-[selected=true]:text-ink"
              >
                {describe(c)}
              </Cmdk.Item>
            ))}
          </Cmdk.Group>
          <Cmdk.Group heading="SQL" className="text-[10px] uppercase tracking-wider text-ink-faint [&_[cmdk-group-heading]]:px-2 [&_[cmdk-group-heading]]:py-1">
            {sqlSamples.map((q) => (
              <Cmdk.Item
                key={q}
                onSelect={() => {
                  setOpen(false)
                  setInput(q)
                }}
                className="num cursor-pointer rounded-md px-3 py-2 text-[13px] normal-case tracking-normal text-ink-muted data-[selected=true]:bg-raised data-[selected=true]:text-ink"
              >
                {q}
              </Cmdk.Item>
            ))}
          </Cmdk.Group>
        </Cmdk.List>
      </Cmdk.Dialog>
    </section>
  )
}

function summary(r: SQLResult): string {
  const parts: string[] = []
  if (r.columns?.length) parts.push(`${r.rows?.length ?? 0} rows`)
  else parts.push(`ok · ${r.rowsAffected} rows affected`)
  if (r.commitCSN) parts.push(`committed as CSN ${r.commitCSN}`)
  if (r.plan) parts.push(`access path: ${r.plan}`)
  return parts.join(' · ')
}
