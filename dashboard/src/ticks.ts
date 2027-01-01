/** Evenly spaced round values covering low..high; the ends become the axis range. */
export function niceTicks(low: number, high: number, target = 4): number[] {
  const rough = (high - low) / target || 1
  const magnitude = 10 ** Math.floor(Math.log10(rough))
  const step = magnitude * [1, 2, 5, 10].find((m) => m * magnitude >= rough)!
  const first = Math.floor(low / step)
  const last = Math.ceil(high / step)
  // Multiply rather than accumulate, and round away floating-point dust.
  return Array.from({ length: last - first + 1 }, (_, i) => Number(((first + i) * step).toPrecision(12)))
}

/** Whole multiples of `step` (ms) within start..end. */
export function timeTicks(start: number, end: number, step: number): number[] {
  const ticks: number[] = []
  for (let t = Math.ceil(start / step) * step; t <= end; t += step) ticks.push(t)
  return ticks
}
