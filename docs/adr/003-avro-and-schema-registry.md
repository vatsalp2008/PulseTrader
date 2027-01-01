# 003: Use Avro with a schema registry

**Status:** accepted

## Context

Python writes trades and Java reads them. They are deployed separately, so a change on one side must not silently break the other. At 10,000 messages a second, message size matters too.

## Options

- **JSON.** Readable and needs nothing extra. Nothing stops a producer from renaming a field, and every message repeats every field name.
- **Protobuf.** Compact and well supported, and also works with the registry. A reasonable alternative.
- **Avro.** Compact, and the usual choice with Confluent's registry. The reader and writer may use different versions of a schema, and Avro resolves the difference.

## Decision

Avro for every topic. The `.avsc` files in `schemas/` are the single source: Python loads them directly and the Java classes are generated from them. The registry enforces `BACKWARD` compatibility, so new readers can always read old messages.

## Consequences

- A trade takes 81 bytes instead of 201 as compact JSON, 60% less (5,000 live messages).
- The registry refuses breaking changes. Checked against the live trade schema: adding an optional field or removing a field is allowed, while adding a required field or changing `price` to a string is refused.
- `BACKWARD` sets the rollout order: upgrade readers before writers.
- Messages can't be read without tooling. Kafka UI (port 8080) decodes them.
- The registry becomes something the pipeline depends on. If it can't be reached, the normalizer stops and retries rather than rejecting messages that may be fine.
