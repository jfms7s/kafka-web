import { useState } from 'react'
import { Link, useParams } from 'react-router'
import { topicsPath, useTopics } from '../api/hooks/topics'
import { ListStatus } from '../components/ListStatus'
import { BUTTON, TABLE, TH } from '../components/styles'

export function TopicBrowser() {
  const { cluster = '' } = useParams()
  const { data: topics, error, isPending, isFetching, refetch } = useTopics(cluster)
  const [filter, setFilter] = useState('')

  const needle = filter.trim().toLowerCase()
  const visible = topics?.filter((t) => t.name.toLowerCase().includes(needle))

  return (
    <div>
      <div className="flex items-center justify-between gap-4">
        <h1 className="text-2xl font-semibold text-slate-900">Topics</h1>
        <button
          type="button"
          onClick={() => void refetch()}
          disabled={isFetching}
          className={BUTTON}
        >
          Refresh
        </button>
      </div>

      <div className="mt-4 flex items-center gap-4">
        <input
          type="search"
          aria-label="Filter topics"
          placeholder="Filter topics…"
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
          className="w-full max-w-sm rounded border border-slate-300 px-3 py-1.5 text-sm"
        />
        {topics && visible && (
          <p className="text-sm text-slate-500">
            {needle ? `${visible.length} of ${topics.length} topics` : `${topics.length} topics`}
          </p>
        )}
      </div>

      <ListStatus
        noun="topics"
        isPending={isPending}
        error={error}
        filter={filter}
        noMatch={visible?.length === 0 && needle !== ''}
      />

      {visible && visible.length > 0 && <TopicsTable cluster={cluster} topics={visible} />}
    </div>
  )
}

type TopicRow = NonNullable<ReturnType<typeof useTopics>['data']>[number]

function TopicsTable({ cluster, topics }: { cluster: string; topics: TopicRow[] }) {
  return (
    <table className={`mt-4 ${TABLE}`}>
      <thead className="bg-slate-100 text-left text-slate-600">
        <tr>
          <th className={TH}>Name</th>
          <th className={TH}>Partitions</th>
          <th className={TH}>Replication factor</th>
        </tr>
      </thead>
      <tbody>
        {topics.map((topic) => (
          <tr key={topic.name} className="border-t border-slate-100 hover:bg-slate-50">
            <td className="px-3 py-2">
              <Link to={topicsPath(cluster, topic.name)} className="font-mono text-slate-900 underline-offset-2 hover:underline">
                {topic.name}
              </Link>
              {topic.internal && (
                <span className="ml-2 rounded-full bg-slate-200 px-2 py-0.5 text-xs text-slate-700">
                  internal
                </span>
              )}
            </td>
            <td className="px-3 py-2">{topic.partitions}</td>
            <td className="px-3 py-2">{topic.replication_factor}</td>
          </tr>
        ))}
      </tbody>
    </table>
  )
}
