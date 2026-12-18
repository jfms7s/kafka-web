import { Link } from 'react-router'
import { groupsPath, useLagOverview } from '../api/hooks/groups'
import { GroupStateBadge } from '../components/GroupStateBadge'
import { TABLE, TH } from '../components/styles'

/** The groups with committed offsets on this topic, from the cluster-wide lag overview. */
export function ConsumersTab({ cluster, topic }: { cluster: string; topic: string }) {
  const { data, error, isPending } = useLagOverview(cluster, '', true)

  if (isPending) return <p className="text-sm text-slate-500">Loading consumers…</p>
  if (error) {
    return (
      <p role="alert" className="text-sm text-red-700">
        Could not load consumers: {error.message}
      </p>
    )
  }

  const rows = data.groups
    .flatMap((group) => {
      const entry = group.topics.find((t) => t.topic === topic)
      return entry ? [{ group, entry }] : []
    })
    .sort((a, b) => {
      const x = a.entry.lag
      const y = b.entry.lag
      if (x === null || y === null) return x === y ? 0 : x === null ? 1 : -1
      return y - x
    })

  return (
    <div>
      {data.truncated && (
        <p className="mb-2 text-sm text-slate-600">
          checked {data.included_groups} of {data.total_groups} groups
        </p>
      )}
      {rows.length === 0 ? (
        <p className="text-sm text-slate-500">No consumer group has committed offsets on this topic.</p>
      ) : (
        <table className={TABLE}>
          <thead className="bg-slate-100 text-left text-slate-600">
            <tr>
              <th className={TH}>Group id</th>
              <th className={TH}>State</th>
              <th className={TH}>Members</th>
              <th className={TH}>Lag</th>
              <th className={TH}>Partitions</th>
            </tr>
          </thead>
          <tbody>
            {rows.map(({ group, entry }) => (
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
                <td className="px-3 py-2">{group.members ?? '—'}</td>
                <td className="px-3 py-2">{entry.lag?.toLocaleString('en-US') ?? '—'}</td>
                <td className="px-3 py-2">{entry.partitions}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  )
}
