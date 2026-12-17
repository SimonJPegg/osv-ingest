# Kafka

There's no ZooKeeper since Kafka 4.0. Brokers elect a controller among themselves (Raft) and keep cluster metadata in an internal log.

Auto-creation of topics is off. A typo in a topic name fails, instead of making an uncompacted topic with a 7 day retention.

See [`src/messaging`](../src/messaging/README.md).

## Compacted topics

`cleanup.policy=compact` keeps at least the latest message for each key. Older ones with the same key are removed in the background. The topic becomes a snapshot of the latest state, and it doesn't grow forever.

`osv.raw.pypi` and `osv.processed` are compacted, so a consumer that starts from offset 0 gets every record once (plus whatever hasn't been cleaned yet). Compaction isn't immediate. A topic can hold duplicates for a while, and consumers have to cope. A message with a key and a null value ( tombstone) means "delete this key". We don't special-case them.

`osv.issues` and `osv.dlq` aren't compacted. They're events, so they use time-based retention (14 and 30 days).

## Avro and schema evolution

The schema isn't in the message. A message starts with a zero byte, a 4-byte schema ID, then the Avro body. The consumer fetches that ID from the Schema Registry and decodes with the schema the writer used. The registry enforces a compatibility level when a new version arrives.

`BACKWARD_TRANSITIVE`:  check against every version of the schema
`BACKWARD`: Check against the last version

See [`schemas`](../schemas/README.md).
