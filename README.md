# orleans-streaming-nats
Orleans NATS Streaming

## Streams and consumers

The provider uses two JetStream streams:

| Stream | Option (default) | Captures |
| --- | --- | --- |
| Events | `StreamName` (`EVENTS`) | `{SubjectPrefix}.>` (`events.>`) |
| Dead letters | `DeadLetterStreamName` (`EVENTS_DLQ`) | `{DeadLetterSubjectPrefix}.>` (`dlq.events.>`) |

When a silo starts, before its stream provider initializes, it checks both streams. If a check fails, the silo doesn't
start, and an `OrleansConfigurationException` names the provider, the stream, and the subject, for every broken stream
at once.

- **`ProvisionStreams = false`** (the default, for streams managed outside the application): the provider only
  verifies. Each stream must exist, and one of its subjects must cover the expected subject: `events.>`, `*.>`, and
  `>` all capture `events.>`, but `events.*` doesn't. The provider never creates or changes a stream. The connection
  needs permission to read stream info (`$JS.API.STREAM.INFO.<stream>`).
- **`ProvisionStreams = true`**: the provider creates a missing stream with its subject, file storage, limits
  retention, and `DuplicateWindow`. It merges an existing stream instead of replacing it: the settings and subjects an
  operator chose (replicas, max age, limits, other subjects) are kept, the subject is added if no subject of the stream
  covers it, and the duplicate window is set. When a stream can't be merged, it's verified instead: a stream that
  captures the subject is used as it is, with a warning, and any other stream stops the start. That's the case when
  its storage or retention differs (NATS can't change those on an existing stream), or when the connection may not
  create or update it. Several silos or providers can provision the same stream at once: a stream another one created
  first is merged, and a subject another one's update dropped is added again. The connection also needs
  `$JS.API.STREAM.CREATE.<stream>` and `$JS.API.STREAM.UPDATE.<stream>` for the provider to create and merge streams.

Only silos check the streams. Clients only publish, and don't need these permissions.

The durable consumers, one per partition (named `{ConsumerPrefix}-{partition}`), are always created or updated by the
provider, whichever way the streams are managed. Each partition's receiver creates or updates its consumer when it
starts, so a restarted silo binds the same consumers and resumes where they left off.

## Retries and dead letters

Nothing is dropped silently. Every message is retried with back-off, and parked in the dead-letter stream when it
can't be delivered:

- **A failed delivery** (Orleans gave up delivering it to a consumer, after retrying for
  `StreamPullingAgentOptions.MaxEventDeliveryTime`) isn't acked, so JetStream delivers it again after the next
  `BackOff` entry. The subscription isn't faulted. The message is delivered again to every subscription of its stream,
  so consumers must tolerate duplicates.
- **After the last delivery** (`MaxDeliver`, 6 by default), the message is published to the dead-letter stream
  `DeadLetterStreamName` (`EVENTS_DLQ`), under `{DeadLetterSubjectPrefix}.{original subject}`
  (`dlq.events.events.6.org-01.…`), and then terminated (`+TERM`).
- **A message that can't be decoded** as a CloudEvent goes to the dead-letter stream at once.
- **A CloudEvent that can't be mapped** to a stream is retried like a failed delivery, and goes to the dead-letter
  stream after the last delivery.
- **If the dead-letter publish fails**, the message isn't terminated: it stays in the event stream, and JetStream
  delivers it again. While the dead-letter stream is unavailable, such messages are retried with the last `BackOff`
  entry and count against `MaxAckPending`.

The provider, not the server, enforces `MaxDeliver`: the durable consumers have no delivery limit, so a message whose
dead-letter publish failed is delivered again instead of being dropped by the server.

A dead-lettered message keeps its body and headers, except the `Nats-Expected-*` and `Nats-Rollup` headers, and gets
these headers:

| Header | Value |
| --- | --- |
| `escendit-dlq-reason` | `delivery-failed`, `decode-failed`, or `mapping-failed` |
| `escendit-dlq-consumer` | The durable consumer the message came from |
| `escendit-dlq-delivered` | How many times it was delivered |
| `escendit-dlq-stream-seq` | Its stream sequence in the event stream |

`Nats-Msg-Id` is kept, so the dead-letter stream drops a message that is dead-lettered twice within its duplicate
window.

## Telemetry

The provider emits traces and metrics under one name, `Escendit.Orleans.Streaming.Nats`
(`NatsStreamingTelemetry.Name`). Enable both, for example with OpenTelemetry:

```csharp
builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing.AddSource(NatsStreamingTelemetry.Name))
    .WithMetrics(metrics => metrics.AddMeter(NatsStreamingTelemetry.Name));
```

### Traces

| Span | Kind | Parent |
| --- | --- | --- |
| `publish` | Producer | The current activity, such as the grain call that publishes. It links to the event's own `traceparent`, if the event has one. |
| `receive` | Consumer | The event's `ce-traceparent` and `ce-tracestate` headers, so it continues the trace of the publish. |

An event published without a `traceparent` carries the context of its `publish` span. Both spans have the OpenTelemetry
messaging attributes: `messaging.system` (`nats`), `messaging.operation.type`, `messaging.operation.name`,
`messaging.destination.name`, and `messaging.message.id` (the CloudEvent `id`). The `receive` span also has
`messaging.consumer.group.name`, `messaging.nats.stream.sequence`, and `messaging.nats.message.delivery_count`. A
failure marks the span as an error with `error.type` only.

The provider applies the W3C Trace Context limits to every `tracestate` it puts on a span, a link, or a header that it
adds. A `tracestate` with a malformed entry or more than 32 entries is dropped, but the `traceparent` is kept. One
longer than 512 characters loses whole entries: those longer than 128 characters first, then the last ones. An event's
own `ce-tracestate` is part of the event, so it's published unchanged.

`messaging.destination.name` is the NATS subject, which holds the organization and the aggregate ID. Logs and metric
tags never do.

### Metrics

| Instrument | Unit | Counts | Tags |
| --- | --- | --- | --- |
| `messaging.client.sent.messages` | `{message}` | Every event the provider tried to publish | `orleans.stream.provider`, `escendit.streaming.nats.stream`, `messaging.system`, `messaging.operation.name`, and `error.type` on failure |
| `escendit.streaming.nats.publish.rejected` | `{message}` | Every event rejected before publishing | `orleans.stream.provider`, `escendit.streaming.nats.reason`: `not_a_cloud_event`, `envelope`, `organization`, `mapping`, or `subject` |
| `escendit.streaming.nats.receive.redelivered` | `{message}` | Every fetched message that JetStream delivered before | `orleans.stream.provider`, `messaging.consumer.group.name` |
| `escendit.streaming.nats.dead_lettered` | `{message}` | Every message stored in the dead-letter stream | `orleans.stream.provider`, `messaging.consumer.group.name`, `escendit.streaming.nats.reason`: `delivery-failed`, `decode-failed`, or `mapping-failed` |

The meter is created with the host's `IMeterFactory`.

### Logs

Logs never contain payloads, tokens, the subject, the organization, or the aggregate ID. A silo logs a warning (event
21) at startup for every provider with an empty `ConsumerPrefix`: services that use the same consumer names on its
stream split the events between them instead of each getting all of them.
