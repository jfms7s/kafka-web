import { useState } from 'react'
import type { FormEvent } from 'react'
import { Link, useParams } from 'react-router'
import { applyFieldError } from '../api/fieldErrors'
import type { FieldErrors } from '../api/fieldErrors'
import {
  fetchOffsetsCsv,
  groupsPath,
  useCreateGroup,
  useGroups,
  useLagOverview,
} from '../api/hooks/groups'
import type { CreateGroupRequest, GroupLag, LagOverview } from '../api/hooks/groups'
import { useTopics } from '../api/hooks/topics'
import { useWriteGuard } from '../api/hooks/writeGuard'
import { Field } from '../components/Field'
import { GroupStateBadge } from '../components/GroupStateBadge'
import { ListFilter, ListStatus } from '../components/ListControls'
import { useToast } from '../components/Toasts'
import { WriteButton } from '../components/WriteGuarded'
import { BUTTON, INPUT, TABLE, TH } from '../components/styles'

export function ConsumerGroups() {
  const { cluster = '' } = useParams()
  const { data: groups, error, isPending, isFetching, refetch } = useGroups(cluster)
  const guard = useWriteGuard(cluster, 'This cluster is read-only, so groups cannot be created.')
  const [filter, setFilter] = useState('')
  const [creating, setCreating] = useState(false)
  const lagView = useLagView(cluster, filter)

  const needle = filter.trim().toLowerCase()
  const visible = groups?.filter((g) => g.group_id.toLowerCase().includes(needle))
  const rows = lagView.sorted(visible)

  return (
    <div>
      <div className="flex items-center justify-between gap-4">
        <h1 className="text-2xl font-semibold text-slate-900">Consumer Groups</h1>
        <div className="flex items-center gap-2">
          <CreateGroupButton guard={guard} creating={creating} onCreate={() => setCreating(true)} />
          <button
            type="button"
            onClick={() => void refetch()}
            disabled={isFetching}
            className={BUTTON}
          >
            Refresh
          </button>
          <LagButtons view={lagView} />
        </div>
      </div>

      {guard.allowed && creating && (
        <CreateGroupForm cluster={cluster} onDone={() => setCreating(false)} />
      )}

      <ListFilter
        noun="groups"
        filter={filter}
        onFilter={setFilter}
        total={groups?.length}
        visible={visible?.length}
      />

      <ListStatus
        noun="groups"
        isPending={isPending}
        error={error}
        filter={filter}
        noMatch={visible?.length === 0 && needle !== ''}
      />

      <LagStatus lag={lagView.lag} />

      {rows && rows.length > 0 && (
        <GroupsTable
          cluster={cluster}
          groups={rows}
          lag={lagView.byGroup}
          descending={lagView.descending}
          onToggleSort={lagView.toggleSort}
        />
      )}
    </div>
  )
}

/** Download the offsets CSV of the groups matching `filter`; failures are toasted. */
function useOffsetsDownload(cluster: string, filter: string) {
  const toast = useToast()
  const [downloading, setDownloading] = useState(false)
  const download = async () => {
    setDownloading(true)
    try {
      const { blob, filename } = await fetchOffsetsCsv(cluster, filter.trim())
      const url = URL.createObjectURL(blob)
      const link = document.createElement('a')
      link.href = url
      link.download = filename
      document.body.append(link)
      link.click()
      link.remove()
      URL.revokeObjectURL(url)
    } catch (failure) {
      toast.error(failure)
    } finally {
      setDownloading(false)
    }
  }
  return { downloading, download }
}

/** Lag state of the page: the query, its load trigger, the CSV download and the sort order. */
function useLagView(cluster: string, filter: string) {
  // The filter text sent with the last Load lag click; null until the first click.
  const [lagFilter, setLagFilter] = useState<string | null>(null)
  const [descending, setDescending] = useState(true)
  const lag = useLagOverview(cluster, lagFilter ?? '', lagFilter !== null)
  const csv = useOffsetsDownload(cluster, filter)
  const byGroup = lag.data ? new Map(lag.data.groups.map((g) => [g.group_id, g])) : undefined

  const load = () => {
    const sent = filter.trim()
    if (sent === lagFilter) void lag.refetch()
    else setLagFilter(sent)
  }
  const sorted = (visible?: GroupRow[]) =>
    visible && byGroup ? sortByLag(visible, byGroup, descending) : visible

  return {
    lag,
    byGroup,
    descending,
    toggleSort: () => setDescending((d) => !d),
    load,
    sorted,
    ...csv,
  }
}

type LagView = ReturnType<typeof useLagView>

function LagButtons({ view }: { view: LagView }) {
  return (
    <>
      <button type="button" onClick={view.load} disabled={view.lag.isFetching} className={BUTTON}>
        {view.lag.data ? 'Refresh lag' : 'Load lag'}
      </button>
      <button
        type="button"
        onClick={() => void view.download()}
        disabled={view.downloading}
        className={BUTTON}
      >
        Download offsets CSV
      </button>
    </>
  )
}

function LagStatus({ lag }: { lag: LagView['lag'] }) {
  return (
    <>
      {lag.error && (
        <p role="alert" className="mt-2 text-sm text-red-700">
          Could not load lag: {lag.error.message}
        </p>
      )}
      {lag.data && <LagSummary overview={lag.data} />}
    </>
  )
}

/** The Create group button, hidden while the create form is open. */
function CreateGroupButton({
  guard,
  creating,
  onCreate,
}: {
  guard: ReturnType<typeof useWriteGuard>
  creating: boolean
  onCreate: () => void
}) {
  if (creating) return null
  return (
    <WriteButton guard={guard} onClick={onCreate} className={BUTTON}>
      Create group
    </WriteButton>
  )
}

type GroupRow = NonNullable<ReturnType<typeof useGroups>['data']>[number]

/** Sort by total lag; groups with unknown lag (or no entry) always come last. */
function sortByLag(groups: GroupRow[], lag: Map<string, GroupLag>, descending: boolean) {
  const value = (g: GroupRow) => lag.get(g.group_id)?.total_lag ?? null
  return [...groups].sort((a, b) => {
    const x = value(a)
    const y = value(b)
    if (x === null || y === null) return x === y ? 0 : x === null ? 1 : -1
    return descending ? y - x : x - y
  })
}

function LagSummary({ overview }: { overview: LagOverview }) {
  const at = new Date(overview.captured_at).toLocaleTimeString('en-GB')
  return (
    <p className="mt-2 text-sm text-slate-600">
      Lag at {at}
      {overview.truncated &&
        ` for ${overview.included_groups} of ${overview.total_groups} groups — narrow the filter to see the rest`}
    </p>
  )
}

function GroupsTable({
  cluster,
  groups,
  lag,
  descending,
  onToggleSort,
}: {
  cluster: string
  groups: GroupRow[]
  lag?: Map<string, GroupLag>
  descending: boolean
  onToggleSort: () => void
}) {
  return (
    <table className={`mt-4 ${TABLE}`}>
      <thead className="bg-slate-100 text-left text-slate-600">
        <tr>
          <th className={TH}>Group id</th>
          <th className={TH}>State</th>
          <th className={TH}>Type</th>
          {lag && <th className={TH}>Members</th>}
          {lag && (
            <th className={TH} aria-sort={descending ? 'descending' : 'ascending'}>
              <button type="button" onClick={onToggleSort} className="font-medium">
                Lag {descending ? '▼' : '▲'}
              </button>
            </th>
          )}
        </tr>
      </thead>
      <tbody>
        {groups.map((group) => (
          <tr key={group.group_id} className="border-t border-slate-100 hover:bg-slate-50">
            <td className="px-3 py-2">
              <Link
                to={groupsPath(cluster, group.group_id)}
                className="font-mono text-slate-900 underline-offset-2 hover:underline"
              >
                {group.group_id}
              </Link>
            </td>
            <td className="px-3 py-2">
              <GroupStateBadge state={group.state} />
            </td>
            <td className="px-3 py-2">{group.type}</td>
            {lag && <LagCells entry={lag.get(group.group_id)} />}
          </tr>
        ))}
      </tbody>
    </table>
  )
}

function LagCells({ entry }: { entry?: GroupLag }) {
  return (
    <>
      <td className="px-3 py-2">{entry?.members ?? '—'}</td>
      <td className="px-3 py-2">
        <LagValue entry={entry} />
      </td>
    </>
  )
}

function LagValue({ entry }: { entry?: GroupLag }) {
  if (entry?.error) {
    return (
      <span title={entry.error.message} className="font-semibold text-red-700">
        !
      </span>
    )
  }
  return <>{entry?.total_lag?.toLocaleString('en-US') ?? '—'}</>
}

/** The API field names the create form shows an error under; others are toasted. */
const CREATE_FIELDS = ['group_id', 'topic']

function CreateGroupForm({ cluster, onDone }: { cluster: string; onDone: () => void }) {
  const toast = useToast()
  const create = useCreateGroup(cluster)
  const { data: topics } = useTopics(cluster)
  const [groupId, setGroupId] = useState('')
  const [topic, setTopic] = useState('')
  const [start, setStart] = useState<CreateGroupRequest['start']>('earliest')
  const [errors, setErrors] = useState<FieldErrors>({})

  const submit = (event: FormEvent) => {
    event.preventDefault()
    const problems = {
      ...(groupId.trim() === '' && { group_id: 'Group id is required' }),
      ...(topic === '' && { topic: 'Topic is required' }),
    }
    setErrors(problems)
    if (Object.keys(problems).length > 0) return
    create.mutate(
      { group_id: groupId.trim(), topic, start },
      {
        onSuccess: (created) => {
          toast.success(`Created group ${created.group_id}.`)
          onDone()
        },
        onError: (failure) => applyFieldError(failure, CREATE_FIELDS, setErrors, toast.error),
      },
    )
  }

  return (
    <form
      onSubmit={submit}
      aria-label="Create group"
      className="mt-4 max-w-xl space-y-3 rounded-lg border border-slate-200 bg-white p-4"
    >
      <p className="text-sm text-slate-600">
        A new group is created by committing its starting offsets for every partition of a topic.
      </p>
      <Field label="Group id" error={errors.group_id}>
        {(props) => (
          <input
            {...props}
            autoComplete="off"
            value={groupId}
            onChange={(e) => setGroupId(e.target.value)}
            className={`${INPUT} w-full font-mono`}
          />
        )}
      </Field>
      <Field label="Topic" error={errors.topic}>
        {(props) => (
          <select
            {...props}
            value={topic}
            onChange={(e) => setTopic(e.target.value)}
            className={`${INPUT} w-full`}
          >
            <option value="">Select a topic…</option>
            {topics
              ?.filter((t) => !t.internal)
              .map((t) => (
                <option key={t.name} value={t.name}>
                  {t.name}
                </option>
              ))}
          </select>
        )}
      </Field>
      <Field label="Start">
        {(props) => (
          <select
            {...props}
            value={start}
            onChange={(e) => setStart(e.target.value as CreateGroupRequest['start'])}
            className={`${INPUT} w-full`}
          >
            <option value="earliest">earliest</option>
            <option value="latest">latest</option>
          </select>
        )}
      </Field>
      <div className="flex gap-2">
        <button type="submit" disabled={create.isPending} className={BUTTON}>
          {create.isPending ? 'Creating…' : 'Create'}
        </button>
        <button type="button" onClick={onDone} className={BUTTON}>
          Cancel
        </button>
      </div>
    </form>
  )
}
