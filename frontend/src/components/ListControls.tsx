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

/** The filter box of a list view, with how many of the loaded items it leaves visible. */
export function ListFilter({
  noun,
  filter,
  onFilter,
  total,
  visible,
}: {
  /** What the list holds, plural: "topics". */
  noun: string
  filter: string
  onFilter: (filter: string) => void
  /** The loaded items; undefined until they load. */
  total?: number
  /** The items matching the filter; undefined until they load. */
  visible?: number
}) {
  const filtered = filter.trim() !== ''
  return (
    <div className="mt-4 flex items-center gap-4">
      <input
        type="search"
        aria-label={`Filter ${noun}`}
        placeholder={`Filter ${noun}…`}
        value={filter}
        onChange={(e) => onFilter(e.target.value)}
        className="w-full max-w-sm rounded border border-slate-300 px-3 py-1.5 text-sm"
      />
      {total !== undefined && visible !== undefined && (
        <p className="text-sm text-slate-500">
          {filtered ? `${visible} of ${total} ${noun}` : `${total} ${noun}`}
        </p>
      )}
    </div>
  )
}
