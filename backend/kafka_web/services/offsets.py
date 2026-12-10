"""Pure start-offset planning for snapshot consumption (spec §3)."""

import math
from typing import Literal

StartMode = Literal["earliest", "latest", "offset", "timestamp"]
Watermarks = dict[int, tuple[int, int]]  # partition -> (low, high)

# librdkafka holds offsets and timestamps in int64 and partitions in int32; a larger Python int
# makes the binding raise OverflowError, so request models cap their fields at these.
INT32_MAX = 2**31 - 1
INT64_MAX = 2**63 - 1


def _has_data(marks: Watermarks) -> Watermarks:
    return {p: (low, high) for p, (low, high) in marks.items() if high > low}


def _latest_starts(watermarks: Watermarks, count: int) -> dict[int, int]:
    non_empty = _has_data(watermarks)
    if not non_empty:
        return {}
    per_partition = math.ceil(count / len(non_empty))
    return {p: max(low, high - per_partition) for p, (low, high) in non_empty.items()}


def _offset_starts(watermarks: Watermarks, offset: int | None) -> dict[int, int]:
    if offset is None:
        raise ValueError("start=offset needs an offset")
    if len(watermarks) != 1:
        raise ValueError("start=offset needs exactly one partition")
    ((p, (low, high)),) = watermarks.items()
    return {p: min(max(offset, low), high)}


def _timestamp_starts(
    watermarks: Watermarks, timestamp_offsets: dict[int, int] | None
) -> dict[int, int]:
    if timestamp_offsets is None:
        raise ValueError("start=timestamp needs the offsets-for-times lookup")
    return {p: o for p, o in timestamp_offsets.items() if o >= 0 and p in watermarks}


def plan_start_offsets(
    mode: StartMode,
    watermarks: Watermarks,
    count: int,
    *,
    offset: int | None = None,
    timestamp_offsets: dict[int, int] | None = None,
) -> dict[int, int]:
    """Partition -> start offset, omitting partitions with nothing to read (start >= high)."""
    match mode:
        case "earliest":
            starts = {p: low for p, (low, _) in watermarks.items()}
        case "latest":
            starts = _latest_starts(watermarks, count)
        case "offset":
            starts = _offset_starts(watermarks, offset)
        case "timestamp":
            starts = _timestamp_starts(watermarks, timestamp_offsets)
    return {p: start for p, start in starts.items() if start < watermarks[p][1]}


def end_offsets(watermarks: Watermarks) -> dict[int, int]:
    """Partition -> high watermark: where a snapshot stops reading."""
    return {p: high for p, (_, high) in watermarks.items()}


def is_done(positions: dict[int, int], ends: dict[int, int]) -> bool:
    """True once every planned partition's next offset has reached its end."""
    return all(positions.get(p, 0) >= end for p, end in ends.items())
