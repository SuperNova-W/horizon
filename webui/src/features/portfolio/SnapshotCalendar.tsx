import { CalendarDays, ChevronLeft, ChevronRight } from 'lucide-react'
import { useEffect, useId, useRef, useState } from 'react'
import { dayKey, formatDay, type DatedSnapshot } from './snapshot-dates'

const WEEKDAYS = ['Su', 'Mo', 'Tu', 'We', 'Th', 'Fr', 'Sa']
const monthOf = (day: string) => day.slice(0, 7)

function shiftMonth(month: string, by: number) {
  const [year, index] = month.split('-').map(Number)
  const moved = new Date(Date.UTC(year!, index! - 1 + by, 1))
  return monthOf(dayKey(moved.getUTCFullYear(), moved.getUTCMonth(), 1))
}

/** Month calendar where only days with a published snapshot can be chosen. Snapshots are newest first. */
export function SnapshotCalendar({
  snapshots,
  value,
  onSelect,
}: {
  snapshots: DatedSnapshot[]
  value: string
  onSelect: (id: string) => void
}) {
  const latest = snapshots[0]!
  const selected = snapshots.find((snapshot) => snapshot.id === value) ?? latest
  const [open, setOpen] = useState(false)
  const [month, setMonth] = useState(monthOf(selected.day))
  const root = useRef<HTMLDivElement>(null)
  const trigger = useRef<HTMLButtonElement>(null)
  const panelId = useId()

  useEffect(() => {
    if (!open) return
    const onPointerDown = (event: PointerEvent) => {
      if (!root.current?.contains(event.target as Node)) setOpen(false)
    }
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return
      setOpen(false)
      trigger.current?.focus()
    }
    document.addEventListener('pointerdown', onPointerDown)
    document.addEventListener('keydown', onKeyDown)
    return () => {
      document.removeEventListener('pointerdown', onPointerDown)
      document.removeEventListener('keydown', onKeyDown)
    }
  }, [open])

  const choose = (id: string) => {
    onSelect(id)
    setOpen(false)
    trigger.current?.focus()
  }

  const days = snapshots.map((snapshot) => snapshot.day).sort()
  const [year, index] = month.split('-').map(Number)
  const offset = new Date(Date.UTC(year!, index! - 1, 1)).getUTCDay()
  const length = new Date(Date.UTC(year!, index!, 0)).getUTCDate()
  const sameDay = snapshots.filter((snapshot) => snapshot.day === selected.day)

  return (
    <div className="snapshot-control snapshot-calendar" ref={root}>
      <span className="snapshot-control-label" aria-hidden="true">
        View portfolio as of
      </span>
      <button
        ref={trigger}
        type="button"
        className="snapshot-calendar-trigger"
        aria-label={`View portfolio as of ${formatDay(selected.day, { dateStyle: 'long' })}. Choose a date`}
        aria-haspopup="dialog"
        aria-expanded={open}
        aria-controls={open ? panelId : undefined}
        onClick={() => {
          setMonth(monthOf(selected.day))
          setOpen(!open)
        }}
      >
        <CalendarDays size={16} aria-hidden="true" />
        {formatDay(selected.day, { dateStyle: 'medium' })}
        {selected.id === latest.id && <small>Latest</small>}
      </button>
      {open && (
        <div
          id={panelId}
          className="snapshot-calendar-panel"
          role="dialog"
          aria-label="Choose a snapshot date"
        >
          <div className="snapshot-calendar-month">
            <button
              type="button"
              className="icon-button"
              aria-label="Previous month"
              disabled={month <= monthOf(days[0]!)}
              onClick={() => setMonth(shiftMonth(month, -1))}
            >
              <ChevronLeft size={16} />
            </button>
            <strong aria-live="polite">
              {formatDay(`${month}-01`, { month: 'long', year: 'numeric' })}
            </strong>
            <button
              type="button"
              className="icon-button"
              aria-label="Next month"
              disabled={month >= monthOf(latest.day)}
              onClick={() => setMonth(shiftMonth(month, 1))}
            >
              <ChevronRight size={16} />
            </button>
          </div>
          <div className="snapshot-calendar-grid">
            {WEEKDAYS.map((name) => (
              <span key={name} className="snapshot-calendar-weekday" aria-hidden="true">
                {name}
              </span>
            ))}
            {Array.from({ length }, (_, position) => {
              const number = position + 1
              const day = dayKey(year!, index! - 1, number)
              const snapshot = snapshots.find((entry) => entry.day === day)
              const style = position === 0 ? { gridColumnStart: offset + 1 } : undefined
              return snapshot ? (
                <button
                  key={day}
                  type="button"
                  style={style}
                  aria-label={formatDay(day, { dateStyle: 'full' })}
                  aria-pressed={day === selected.day}
                  onClick={() => choose(snapshot.id)}
                >
                  {number}
                </button>
              ) : (
                <span key={day} style={style} aria-hidden="true">
                  {number}
                </span>
              )
            })}
          </div>
          {sameDay.length > 1 && (
            <div
              className="snapshot-calendar-times"
              role="group"
              aria-label="Snapshots on this day"
            >
              {sameDay.map((snapshot) => (
                <button
                  key={snapshot.id}
                  type="button"
                  className="filter-chip"
                  aria-pressed={snapshot.id === selected.id}
                  onClick={() => choose(snapshot.id)}
                >
                  {snapshot.label}
                </button>
              ))}
            </div>
          )}
          <div className="snapshot-calendar-footer">
            <span>Highlighted days have a snapshot.</span>
            <button
              type="button"
              className="button button-secondary"
              disabled={selected.id === latest.id}
              onClick={() => choose(latest.id)}
            >
              Latest
            </button>
          </div>
        </div>
      )}
    </div>
  )
}
