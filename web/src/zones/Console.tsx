import { Command as Cmdk } from 'cmdk'
import { CornerDownLeft, TerminalSquare } from 'lucide-react'
import { useEffect, useState } from 'react'
import { describe, parseCommand } from '../lib/api'
import type { Command } from '../lib/types'

const suggestions: Command[] = [
  { op: 'insert_range', from: 1, to: 200 },
  { op: 'insert_range', from: 1, to: 2000 },
  { op: 'insert_random', count: 100 },
  { op: 'delete_random', count: 50 },
  { op: 'delete_random', count: 500 },
  { op: 'reset' },
]

/**
 * Center-top console. Today it speaks a tiny workload language; in Phase 2
 * this zone becomes the SQL editor (same place, same ⌘K palette).
 */
export function Console({ run, lastResult }: { run: (c: Command) => void; lastResult: string }) {
  const [input, setInput] = useState('')
  const [error, setError] = useState('')
  const [open, setOpen] = useState(false)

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

  const submit = () => {
    const c = parseCommand(input)
    if (!c) {
      setError('예: insert 1..200 · insert random 50 · delete random 20 · reset')
      return
    }
    setError('')
    run(c)
  }

  return (
    <section className="border-b border-hairline bg-panel px-4 py-3">
      <div className="flex items-center gap-2">
        <TerminalSquare className="h-4 w-4 text-ink-faint" />
        <input
          value={input}
          onChange={(e) => setInput(e.target.value)}
          onKeyDown={(e) => e.key === 'Enter' && submit()}
          placeholder="insert 1..200"
          spellCheck={false}
          aria-label="Workload command"
          data-testid="console-input"
          className="num flex-1 bg-transparent text-[13px] text-ink outline-none placeholder:text-ink-faint"
        />
        <button
          onClick={submit}
          data-testid="console-run"
          className="flex items-center gap-1 rounded-md border border-hairline bg-raised px-2 py-1 text-[12px] text-ink-muted hover:text-ink"
        >
          Run <CornerDownLeft className="h-3 w-3" />
        </button>
        <kbd className="num rounded border border-hairline px-1.5 py-0.5 text-[10px] text-ink-faint">⌘K</kbd>
      </div>
      <div className="mt-1.5 flex justify-between text-[11px]">
        <span className={error ? 'text-alert' : 'text-ink-faint'}>{error || lastResult || 'SQL 에디터는 Phase 2에서 이 자리에 들어옵니다.'}</span>
      </div>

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
        </Cmdk.List>
      </Cmdk.Dialog>
    </section>
  )
}
