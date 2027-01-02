import type { Frame } from './types'

/** Built with VITE_REPLAY=1 (the static demo), the UI plays a recorded
 *  session from /replay.json instead of talking to a running engine. */
export const REPLAY = import.meta.env.VITE_REPLAY === '1'

export interface Scene {
  at: number // ms since the start of the recording
  title: string
  note: string
}

export interface Recording {
  recordedAt: string
  duration: number
  scenes: Scene[]
  frames: { at: number; frame: Frame }[]
}

export const REPLAY_REFUSED = '녹화 재생 데모라 실행할 수 없어요. 직접 돌려 보려면 저장소에서 make studio를 실행하세요.'

export async function loadRecording(): Promise<Recording> {
  const res = await fetch('/replay.json')
  if (!res.ok) throw new Error(`replay.json: ${res.status}`)
  return (await res.json()) as Recording
}

/** The scene playing at time t (ms). */
export function sceneAt(rec: Recording, t: number): Scene | null {
  let cur: Scene | null = null
  for (const s of rec.scenes) {
    if (s.at <= t) cur = s
  }
  return cur
}
