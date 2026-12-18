# orleans-streaming-nats
Orleans NATS Streaming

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
| `escendit.streaming.nats.dead_lettered` | `{message}` | Every message moved to the dead-letter stream. Not recorded yet: it's reserved for the dead-letter stream (#22) | `orleans.stream.provider`, `messaging.consumer.group.name`, `escendit.streaming.nats.reason` |

The meter is created with the host's `IMeterFactory`.

### Logs

Logs never contain payloads, tokens, the subject, the organization, or the aggregate ID. A silo logs a warning (event
21) at startup for every provider with an empty `ConsumerPrefix`: services that use the same consumer names on its
stream split the events between them instead of each getting all of them.
