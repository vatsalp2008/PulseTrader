import type { ReactNode } from 'react'

export function Card({ title, aside, children, className = '' }: {
  title: string
  aside?: ReactNode
  children: ReactNode
  className?: string
}) {
  return (
    <section aria-label={title} className={`min-w-0 rounded-lg border border-line bg-surface ${className}`}>
      <header className="flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1 px-4 pt-3 pb-2">
        <h2 className="font-semibold">{title}</h2>
        {aside && <div className="text-sm text-ink-2">{aside}</div>}
      </header>
      {children}
    </section>
  )
}
