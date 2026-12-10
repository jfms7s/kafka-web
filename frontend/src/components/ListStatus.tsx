/** The loading, load-error and no-match notices shared by the filterable list views. */
export function ListStatus({
  noun,
  isPending,
  error,
  filter,
  noMatch,
}: {
  /** What the list holds, plural: "topics". */
  noun: string
  isPending: boolean
  error: Error | null
  /** The filter text as typed. */
  filter: string
  /** The filter is set and nothing matches it. */
  noMatch: boolean
}) {
  return (
    <>
      {isPending && <p className="mt-6 text-slate-500">Loading {noun}…</p>}
      {error && (
        <p className="mt-6 text-red-700">
          Could not load {noun}: {error.message}
        </p>
      )}
      {noMatch && (
        <p className="mt-6 text-slate-600">
          No {noun} match “{filter.trim()}”.
        </p>
      )}
    </>
  )
}
