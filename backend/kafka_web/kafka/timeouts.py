"""The app's Kafka call timeouts and flushes, in one place.

Seconds unless the name says milliseconds.

The live stream's poll interval and probe timeout (`services/stream.py`) and the group-request
retry deadline (`services/groups.py`) stay next to the loops that use them.
"""

ADMIN_CALL_S = 10.0  # one admin call: list/describe topics, groups, offsets, group changes
CONSUMER_CALL_S = 10.0  # one consumer metadata, watermark or offsets-for-times call
# All of a snapshot's or stream's setup calls (metadata + watermarks + offsets-for-times) share
# this budget; the collection window starts afterwards, so worst case is this + the window.
CONSUMER_SETUP_BUDGET_S = 10.0
METADATA_S = 10.0  # publish's topic-existence lookup
PRODUCER_CLOSE_FLUSH_S = 5  # flush when a cluster connection is closed
PUBLISH_FLUSH_S = 30.0  # spec §5: flush(timeout=30) after producing a request's messages

# librdkafka settings, derived so they cannot drift from the values above.
# A TCP/TLS connect never waits longer than an admin call.
SOCKET_CONNECTION_SETUP_TIMEOUT_MS = str(int(ADMIN_CALL_S * 1000))
# A message still undelivered after the publish flush has failed anyway.
MESSAGE_TIMEOUT_MS = str(int(PUBLISH_FLUSH_S * 1000))
