import { createReplay } from './replay'

export const { source: recordedSource, useReplay } = createReplay(async () => {
  const response = await fetch(`${import.meta.env.BASE_URL}recording.json`) // in src/demo/public
  if (!response.ok) throw new Error(`the recording returned ${response.status}`)
  return response.json()
})
