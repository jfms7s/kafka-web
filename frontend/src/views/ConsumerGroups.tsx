import { useState } from 'react'
import type { FormEvent } from 'react'
import { Link, useParams } from 'react-router'
import { applyFieldError } from '../api/fieldErrors'
import type { FieldErrors } from '../api/fieldErrors'
import { groupsPath, useCreateGroup, useGroups } from '../api/hooks/groups'
import type { CreateGroupRequest } from '../api/hooks/groups'
import { useTopics } from '../api/hooks/topics'
import { useWriteGuard } from '../api/hooks/writeGuard'
import { Field } from '../components/Field'
import { GroupStateBadge } from '../components/GroupStateBadge'
import { ListStatus } from '../components/ListStatus'
import { useToast } from '../components/Toasts'
import { WriteButton } from '../components/WriteGuarded'
import { BUTTON, INPUT, TABLE, TH } from '../components/styles'

export function ConsumerGroups() {
  const { cluster = '' } = useParams()
  const { data: groups, error, isPending, isFetching, refetch } = useGroups(cluster)
  const guard = useWriteGuard(cluster, 'This cluster is read-only, so groups cannot be created.')
  const [filter, setFilter] = useState('')
  const [creating, setCreating] = useState(false)

  const needle = filter.trim().toLowerCase()
  const visible = groups?.filter((g) => g.group_id.toLowerCase().includes(needle))

  return (
    <div>
      <div className="flex items-center justify-between gap-4">
        <h1 className="text-2xl font-semibold text-slate-900">Consumer Groups</h1>
        <div className="flex items-center gap-2">
          {!creating && (
            <WriteButton guard={guard} onClick={() => setCreating(true)} className={BUTTON}>
              Create group
            </WriteButton>
          )}
          <button
            type="button"
            onClick={() => void refetch()}
            disabled={isFetching}
            className={BUTTON}
          >
            Refresh
          </button>
        </div>
      </div>

      {guard.allowed && creating && (
        <CreateGroupForm cluster={cluster} onDone={() => setCreating(false)} />
      )}

      <div className="mt-4 flex items-center gap-4">
        <input
          type="search"
          aria-label="Filter groups"
          placeholder="Filter groups…"
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
          className="w-full max-w-sm rounded border border-slate-300 px-3 py-1.5 text-sm"
        />
        <GroupCount groups={groups} visible={visible} filtered={needle !== ''} />
      </div>

      <ListStatus
        noun="groups"
        isPending={isPending}
        error={error}
        filter={filter}
        noMatch={visible?.length === 0 && needle !== ''}
      />

      {visible && visible.length > 0 && <GroupsTable cluster={cluster} groups={visible} />}
    </div>
  )
}

function GroupCount({
  groups,
  visible,
  filtered,
}: {
  groups?: GroupRow[]
  visible?: GroupRow[]
  filtered: boolean
}) {
  if (!groups || !visible) return null
  const label = filtered ? `${visible.length} of ${groups.length} groups` : `${groups.length} groups`
  return <p className="text-sm text-slate-500">{label}</p>
}

type GroupRow = NonNullable<ReturnType<typeof useGroups>['data']>[number]

function GroupsTable({ cluster, groups }: { cluster: string; groups: GroupRow[] }) {
  return (
    <table className={`mt-4 ${TABLE}`}>
      <thead className="bg-slate-100 text-left text-slate-600">
        <tr>
          <th className={TH}>Group id</th>
          <th className={TH}>State</th>
          <th className={TH}>Type</th>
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
          </tr>
        ))}
      </tbody>
    </table>
  )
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
