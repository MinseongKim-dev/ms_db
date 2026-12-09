import { RotateCcw, TriangleAlert } from 'lucide-react'
import { Component, type ErrorInfo, type ReactNode } from 'react'

/**
 * Keeps one broken panel from taking the whole Studio down: like any
 * monitoring console, the rest must keep showing the engine while one view
 * fails. The panel shows the error and a retry button instead.
 */
export class ZoneBoundary extends Component<{ name: string; children: ReactNode }, { error: Error | null }> {
  state = { error: null as Error | null }

  static getDerivedStateFromError(error: Error) {
    return { error }
  }

  componentDidCatch(error: Error, info: ErrorInfo) {
    console.error(`[studio] ${this.props.name} crashed`, error, info.componentStack)
  }

  render() {
    if (!this.state.error) return this.props.children
    return (
      <div role="alert" data-testid="zone-error" className="flex h-full min-h-24 flex-col items-center justify-center gap-2 bg-panel p-4 text-center text-[12px]">
        <TriangleAlert className="h-4 w-4 text-alert" />
        <div className="text-ink-muted">{this.props.name} 패널에서 오류가 났습니다</div>
        <div className="num max-w-80 truncate text-[11px] text-ink-faint">{this.state.error.message}</div>
        <button
          onClick={() => this.setState({ error: null })}
          className="mt-1 flex items-center gap-1 rounded-md border border-hairline bg-raised px-2 py-1 text-ink-muted hover:text-ink"
        >
          <RotateCcw className="h-3 w-3" /> 다시 시도
        </button>
      </div>
    )
  }
}
