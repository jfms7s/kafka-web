import pytest

from kafka_web.services.humanize import humanize_bytes, humanize_config_value, humanize_ms


@pytest.mark.parametrize(
    ("ms", "expected"),
    [
        (-1, "unlimited"),
        (0, "0ms"),
        (1, "1ms"),
        (1500, "1s 500ms"),
        (60_000, "1m"),
        (3_600_000, "1h"),
        (604_800_000, "7d"),
        (90_061_000, "1d 1h 1m 1s"),
        (2**63 - 1, "unlimited"),  # Long.MAX_VALUE: Kafka's "no limit" for some *.ms settings
    ],
)
def test_humanize_ms(ms: int, expected: str) -> None:
    assert humanize_ms(ms) == expected


@pytest.mark.parametrize(
    ("n", "expected"),
    [
        (-1, "unlimited"),
        (0, "0 B"),
        (512, "512 B"),
        (1024, "1 KiB"),
        (1500, "1.46 KiB"),
        (1_048_588, "1.00 MiB"),
        (1_073_741_824, "1 GiB"),
        (1024**4, "1 TiB"),
        (5 * 1024**5, "5120 TiB"),
        (1_048_575, "1.00 MiB"),  # rounds to 1024.00 KiB, so it rolls over to the next unit
        (1024**3 - 1, "1.00 GiB"),
        (1023, "1023 B"),
        (1_048_064, "1023.50 KiB"),
        (1024**5 - 1, "1024.00 TiB"),  # no unit above TiB to roll over to
        (2**63 - 1, "unlimited"),  # Long.MAX_VALUE
    ],
)
def test_humanize_bytes(n: int, expected: str) -> None:
    assert humanize_bytes(n) == expected


@pytest.mark.parametrize(
    ("name", "value", "expected"),
    [
        ("retention.ms", "604800000", "7d"),
        ("retention.ms", "-1", "unlimited"),
        ("retention.bytes", "-1", "unlimited"),
        ("segment.bytes", "1073741824", "1 GiB"),
        ("max.message.bytes", "1048588", "1.00 MiB"),
        ("cleanup.policy", "delete", "delete"),
        ("min.insync.replicas", "2", "2"),
        ("retention.ms", "not-a-number", "not-a-number"),
        ("local.retention.ms", "-2", "-2"),
        ("retention.ms", None, None),
        ("retention.ms", "", ""),
        ("max.compaction.lag.ms", "9223372036854775807", "unlimited"),
        ("retention.bytes", "9223372036854775807", "unlimited"),
    ],
)
def test_humanize_config_value(name: str, value: str | None, expected: str | None) -> None:
    assert humanize_config_value(name, value) == expected
