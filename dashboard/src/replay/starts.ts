const MINUTE = 60_000

export interface StartChoice {
  start: number
  /** How many alerts were raised in this minute. */
  alerts: number
}

/** Every minute a replay can start from, newest first. */
export function startChoices(earliest: number, latest: number, alertTimes: number[]): StartChoice[] {
  const choices: StartChoice[] = []
  for (let start = latest; start >= earliest; start -= MINUTE) {
    choices.push({ start, alerts: alertTimes.filter((t) => t >= start && t < start + MINUTE).length })
  }
  return choices
}

/** The newest minute in which something happened, or else the newest. */
export const suggestedStart = (choices: StartChoice[]): number | undefined =>
  (choices.find((c) => c.alerts > 0) ?? choices[0])?.start
