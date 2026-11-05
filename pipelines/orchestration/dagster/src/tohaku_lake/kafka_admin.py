"""Consumer lag of a consumer group, read with the Kafka admin API only (no group membership)."""

from confluent_kafka import ConsumerGroupTopicPartitions, IsolationLevel, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from .settings import Settings

TopicPartitionKey = tuple[str, int]
_TIMEOUT_S = 30


def _admin(bootstrap: str | None) -> AdminClient:
    return AdminClient({"bootstrap.servers": bootstrap or Settings.from_env().kafka_bootstrap})


def _partitions(admin: AdminClient, topics: list[str]) -> list[TopicPartition]:
    metadata = admin.list_topics(timeout=_TIMEOUT_S)
    partitions = []
    for topic in topics:
        described = metadata.topics.get(topic)
        if described is None or described.error is not None:
            continue  # topic does not exist (yet): nothing to lag behind
        partitions += [TopicPartition(topic, p) for p in sorted(described.partitions)]
    return partitions


def existing_topics(topics: list[str], bootstrap: str | None = None) -> set[str]:
    """The subset of ``topics`` the broker knows (the lag helpers skip missing topics)."""
    metadata = _admin(bootstrap).list_topics(timeout=_TIMEOUT_S)
    return {
        topic
        for topic in topics
        if (described := metadata.topics.get(topic)) is not None and described.error is None
    }


def _offsets(admin: AdminClient, partitions: list[TopicPartition], spec) -> dict:
    if not partitions:
        return {}
    futures = admin.list_offsets(
        {tp: spec for tp in partitions},
        # The sink reads read_committed: its end is the last stable offset.
        isolation_level=IsolationLevel.READ_COMMITTED,
        request_timeout=_TIMEOUT_S,
    )
    return {(tp.topic, tp.partition): f.result().offset for tp, f in futures.items()}


def end_offsets(topics: list[str], bootstrap: str | None = None) -> dict[TopicPartitionKey, int]:
    """Next offset to be written (read_committed) of every partition of ``topics``."""
    admin = _admin(bootstrap)
    return _offsets(admin, _partitions(admin, topics), OffsetSpec.latest())


def _committed(admin: AdminClient, group: str, partitions: list[TopicPartition] | None) -> dict:
    request = ConsumerGroupTopicPartitions(group, partitions)
    answer = admin.list_consumer_group_offsets([request], request_timeout=_TIMEOUT_S)[group]
    return {(tp.topic, tp.partition): tp.offset for tp in answer.result().topic_partitions or []}


def consumer_lag(
    group: str, topics: list[str] | None = None, bootstrap: str | None = None
) -> dict[TopicPartitionKey, int]:
    """Messages between the group's committed offset and the end, per (topic, partition).

    ``topics`` unset: the partitions the group has committed. Set: every partition of those
    topics; one the group never committed counts from the earliest retained offset.
    """
    admin = _admin(bootstrap)
    if topics is None:
        committed = _committed(admin, group, None)
        partitions = [TopicPartition(t, p) for t, p in sorted(committed)]
    else:
        partitions = _partitions(admin, topics)
        committed = _committed(admin, group, partitions) if partitions else {}
    if not partitions:
        return {}
    ends = _offsets(admin, partitions, OffsetSpec.latest())
    starts = _offsets(admin, partitions, OffsetSpec.earliest())
    lag = {}
    for key, end in ends.items():
        position = committed.get(key, -1)
        if position < 0:  # OFFSET_INVALID: nothing committed yet
            position = starts[key]
        lag[key] = max(0, end - position)
    return lag
