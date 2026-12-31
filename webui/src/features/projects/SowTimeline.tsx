import { memo, useEffect, useRef, type CSSProperties } from 'react'
import { Check, Circle, CircleAlert, ListTodo } from 'lucide-react'
import { useLocation } from 'react-router-dom'
import type { SowTask, SowTimelineDocument } from '../../api/contracts/projects'
import { externalHttpUrl, taskAnchor } from '../../api/links'
import { Card } from '../../components/ui/Card'
import { whenVisible } from '../../components/ui/motion'
import { EmptyState } from '../../components/ui/States'
import { percent, shortDate } from '../../format'

const status = {
  done: { label: 'Done', icon: Check },
  in_progress: { label: 'In progress', icon: Circle },
  not_started: { label: 'Not started', icon: Circle },
  overdue: { label: 'Unconfirmed', icon: CircleAlert },
}

const completionLabel = (value: SowTask['completion']) =>
  value === null ? 'unspecified' : value === 'not_done' ? 'not done' : value

function pendingOwnerText(task: SowTask) {
  const ownerPks = task.pendingOverride?.ownerPks
  if (ownerPks === undefined || ownerPks === null) return null
  if (ownerPks.length === 0) return 'Owners will be cleared next run'
  const knownOwners = new Map(task.owners.map((owner) => [owner.userPk, owner.name]))
  const names = ownerPks.map((ownerPk) => knownOwners.get(ownerPk))
  return names.every((name): name is string => Boolean(name))
    ? `Owners will change to ${names.join(', ')} next run`
    : 'Owner change pending next run'
}

const Task = memo(function Task({
  task,
  selected,
  index,
  anchorId,
}: {
  task: SowTask
  selected: boolean
  index: number
  anchorId?: string
}) {
  const { label, icon: Icon } = status[task.timelineStatus]
  const override = task.override
  const pending = task.pendingOverride
  const ownerChange = pendingOwnerText(task)
  return (
    <li
      id={anchorId}
      className={`sow-task sow-task-${task.timelineStatus}`}
      style={{ '--node-delay': `${Math.min(index, 11) * 34}ms` } as CSSProperties}
    >
      <span className="sow-status-icon">
        {task.timelineStatus === 'done' ? (
          <svg
            width="16"
            height="16"
            viewBox="0 0 24 24"
            fill="none"
            stroke="currentColor"
            strokeWidth="2"
            strokeLinecap="round"
            strokeLinejoin="round"
            aria-hidden="true"
          >
            <path pathLength="1" d="m5 12 4 4L19 6" />
          </svg>
        ) : (
          <Icon size={16} aria-hidden="true" />
        )}
      </span>
      <details open={selected || undefined}>
        <summary>
          <strong>{task.title}</strong>
          <span className="sow-status">{label}</span>
          <span className="sow-facts">
            {task.dueDate ? (
              <time dateTime={task.dueDate}>{shortDate.format(new Date(task.dueDate))}</time>
            ) : (
              'No date'
            )}
            {task.dueDate &&
              task.dueDateSource !== 'none' &&
              (task.dueDateSource === 'recommended'
                ? ' · recommended pace'
                : ` · ${task.dueDateSource} date`)}
            {' · '}
            {task.owners.length ? task.owners.map((owner) => owner.name).join(', ') : 'Unassigned'}
          </span>
          {pending && <span className="sow-pending">Pending next run</span>}
        </summary>
        <div className="sow-task-details">
          <div>
            {task.description && <p>{task.description}</p>}
            {task.milestone && <p>Milestone: {task.milestone}</p>}
            <h3>Acceptance criteria</h3>
            <p>{task.acceptanceCriteria}</p>
            {task.sourceRef && <p>Source {task.sourceRef}</p>}
            {task.matchedPrs.length > 0 && (
              <>
                <h3>Matched pull requests</h3>
                <ul>
                  {task.matchedPrs.map((pr) => {
                    const url = externalHttpUrl(pr.url)
                    const label = `${pr.repository} #${pr.number}`
                    return (
                      <li key={`${pr.repository}:${pr.number}`}>
                        {url ? (
                          <a href={url} rel="noreferrer">
                            {label}
                          </a>
                        ) : (
                          label
                        )}{' '}
                        · {pr.confidence} confidence
                        {pr.merged && ' · merged'}
                        <p>{pr.reason}</p>
                      </li>
                    )
                  })}
                </ul>
              </>
            )}
            {override && (
              <p>
                Applied override · completion {completionLabel(override.completion)}
                {override.reason && ` · ${override.reason}`}
              </p>
            )}
            {pending && (
              <p>
                Pending next run
                {pending.completion !== null &&
                  ` · completion ${completionLabel(pending.completion)}`}
                {ownerChange && ` · ${ownerChange}`}
                {pending.reason && ` · ${pending.reason}`}
              </p>
            )}
          </div>
        </div>
      </details>
    </li>
  )
})

function todayBoundary(tasks: SowTask[], todayKey: string) {
  const firstFuture = tasks.findIndex((task) => task.dueDate !== null && task.dueDate >= todayKey)
  if (firstFuture >= 0) return firstFuture
  let lastDated = -1
  tasks.forEach((task, index) => {
    if (task.dueDate !== null) lastDated = index
  })
  return lastDated < 0 ? null : lastDated + 1
}

export function SowTimeline({
  document,
  projectPk,
  now = () => new Date(),
}: {
  document: SowTimelineDocument
  projectPk: string
  now?: () => Date
}) {
  const { hash } = useLocation()
  const anchor = hash.slice(1)
  const rail = useRef<HTMLOListElement>(null)
  const markerRef = useRef<HTMLLIElement>(null)
  useEffect(() => {
    const list = rail.current
    if (!list) return
    return whenVisible(list, () => {
      list.dataset.motion = 'ready'
    })
  }, [document])
  useEffect(() => {
    const marker = markerRef.current
    if (!marker || !('IntersectionObserver' in window)) return
    const observer = new IntersectionObserver(([entry]) => {
      marker.dataset.onscreen = String(entry?.isIntersecting)
    })
    observer.observe(marker)
    return () => observer.disconnect()
  }, [document])
  useEffect(() => {
    if (anchor) window.document.getElementById(anchor)?.scrollIntoView?.({ block: 'nearest' })
  }, [anchor, document])

  if (document.sow === null) {
    const peoplePortal =
      externalHttpUrl(import.meta.env.VITE_HORIZON_PEOPLE_PORTAL_URL) ??
      'https://corp.appdevclub.com'
    const team = new URL(`/org/teams/${encodeURIComponent(projectPk)}`, peoplePortal)
    return (
      <Card title="SOW progress" icon={ListTodo} tone="green">
        <EmptyState
          title="No SOW yet"
          description="The project lead uploads the statement of work on the team page in People Portal."
          action={
            <a className="button button-secondary" href={team.href}>
              Open team in People Portal
            </a>
          }
        />
      </Card>
    )
  }

  const { progress, tasks } = document
  const todayKey = now().toISOString().slice(0, 10)
  const marker = todayBoundary(tasks, todayKey)
  const todayMarker = (
    <li key="today" ref={markerRef} className="sow-today">
      <time dateTime={todayKey}>Today</time>
    </li>
  )
  const firstAnchorByKey = new Set<string>()
  const taskNodes = tasks.map((task, index) => {
    const id = taskAnchor(task.taskKey)
    const hasAnchor = !firstAnchorByKey.has(id)
    firstAnchorByKey.add(id)
    return (
      <Task
        key={task.taskId}
        index={index}
        task={task}
        anchorId={hasAnchor ? id : undefined}
        selected={hasAnchor && anchor === id}
      />
    )
  })
  return (
    <Card title="SOW progress" icon={ListTodo} tone="green" description={document.sow.fileName}>
      <progress
        className="sow-overall"
        aria-label="SOW completion"
        value={progress.percentComplete}
        max={1}
      />
      <p>
        {percent.format(progress.percentComplete)} confirmed · {progress.done} / {progress.total}{' '}
        done · {progress.overdue} unconfirmed
      </p>
      {tasks.length === 0 ? (
        <EmptyState title="No SOW tasks" description="This published SOW has no timeline tasks." />
      ) : (
        <ol ref={rail} className="sow-timeline" aria-label="SOW tasks">
          {marker === null
            ? taskNodes
            : [...taskNodes.slice(0, marker), todayMarker, ...taskNodes.slice(marker)]}
        </ol>
      )}
    </Card>
  )
}
