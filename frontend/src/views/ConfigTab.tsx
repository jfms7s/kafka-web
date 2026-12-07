import { type ConfigEntry, useTopicConfig } from '../api/hooks/topics'
import { TABLE, TH } from '../components/styles'

/** Kafka's leader id for a partition that has no leader. */
const NO_LEADER = -1

/**
 * Set on the topic itself. `is_default` can't tell: librdkafka marks every source but
 * `DEFAULT_CONFIG` as non-default, including broker-wide values from `server.properties`.
 */
const isSetOnTopic = (entry: ConfigEntry) => entry.source === 'DYNAMIC_TOPIC_CONFIG'

/** Entries set on the topic first, then the rest, each by name. */
const byTopicFirst = (a: ConfigEntry, b: ConfigEntry) =>
  Number(isSetOnTopic(b)) - Number(isSetOnTopic(a)) || a.name.localeCompare(b.name)

export function ConfigTab({ cluster, topic }: { cluster: string; topic: string }) {
  const { data, error, isPending } = useTopicConfig(cluster, topic)

  if (isPending) return <p className="text-slate-500">Loading configuration…</p>
  if (error) return <p className="text-red-700">Could not load configuration: {error.message}</p>

  const count = data.partitions.length
  const anyPartitionError = data.partitions.some((p) => p.error)
  const entries = [...data.entries].sort(byTopicFirst)
  return (
    <div className="space-y-8">
      <section>
        <h2 className="text-lg font-semibold text-slate-900">Partitions</h2>
        <p className="mt-1 text-sm text-slate-600">
          {count} {count === 1 ? 'partition' : 'partitions'} · replication factor {data.replication_factor}
        </p>
        <table className={`${TABLE} mt-3`}>
          <thead className="bg-slate-100 text-left text-slate-600">
            <tr>
              <th className={TH}>Partition</th>
              <th className={TH}>Leader</th>
              <th className={TH}>Replicas</th>
              <th className={TH}>ISR</th>
              {anyPartitionError && <th className={TH}>Error</th>}
            </tr>
          </thead>
          <tbody>
            {data.partitions.map((p) => (
              <tr key={p.id} className="border-t border-slate-100">
                <td className="px-3 py-2">{p.id}</td>
                <td className="px-3 py-2">
                  {p.leader === NO_LEADER ? (
                    <span className="font-medium text-amber-800">none</span>
                  ) : (
                    p.leader
                  )}
                </td>
                <td className="px-3 py-2">{p.replicas.join(', ')}</td>
                <td className="px-3 py-2">{p.isr.join(', ')}</td>
                {anyPartitionError && (
                  <td className="px-3 py-2">
                    {p.error ? <span className="font-mono font-medium text-red-700">{p.error}</span> : '—'}
                  </td>
                )}
              </tr>
            ))}
          </tbody>
        </table>
      </section>

      <section>
        <h2 className="text-lg font-semibold text-slate-900">Configuration</h2>
        <p className="mt-1 text-sm text-slate-600">Highlighted rows are set on this topic.</p>
        <table className={`${TABLE} mt-3`}>
          <thead className="bg-slate-100 text-left text-slate-600">
            <tr>
              <th className={TH}>Name</th>
              <th className={TH}>Value</th>
              <th className={TH}>Source</th>
            </tr>
          </thead>
          <tbody>
            {entries.map((entry) => (
              <tr
                key={entry.name}
                data-set-on-topic={isSetOnTopic(entry)}
                className={`border-t border-slate-100 ${isSetOnTopic(entry) ? 'bg-amber-50' : ''}`}
              >
                <td className="px-3 py-2 font-mono">{entry.name}</td>
                <td className="px-3 py-2 font-mono">
                  {entry.sensitive ? (
                    <span className="text-slate-500 italic">hidden</span>
                  ) : (
                    <span title={entry.value ?? undefined}>{entry.display_value ?? '—'}</span>
                  )}
                </td>
                <td className="px-3 py-2 text-slate-500">{entry.source}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </section>
    </div>
  )
}
