# Architecture

HTTP requests authenticate against a local metadata snapshot, validate the stream schema and reserve tenant rate tokens. The batch coordinator bounds outstanding rows and input bytes, including in-flight inserts. Workers combine requests and acknowledge after native ClickHouse insertion. ClickHouse owns persistence and incremental aggregation.

The queue is memory-only. A process crash loses unacknowledged work. Multiple workers may reorder events. The gateway does not provide replay or a durable log.
