# Escendit.Orleans.Streaming.Nats

An Orleans stream provider for NATS JetStream. Stream items are CloudEvents, and the provider follows a fixed set of
conventions for subjects, partitioning, and headers, so Orleans and non-Orleans publishers and consumers see the same
messages.

- For .NET 10 and Orleans 10. The package version is the Orleans version it's built against.
- A persistent stream provider: one Orleans queue per partition, each read by a durable JetStream pull consumer, with
  retries, back-off, and a dead-letter stream. Delivery is at least once.
- Traces and metrics through OpenTelemetry, under the name `Escendit.Orleans.Streaming.Nats`.

## Quick start

Register the NATS connection, and add the provider to the silo and the client:

```csharp
// Silo
silo.Services.AddSingleton<INatsConnection>(_ => new NatsConnection(new NatsOpts { Url = "nats://localhost:4222" }));
silo.AddMemoryGrainStorage("PubSubStore");
silo.AddNatsStreams("nats", options => options.ProvisionStreams = true);

// Client
client.Services.AddSingleton<INatsConnection>(_ => new NatsConnection(new NatsOpts { Url = "nats://localhost:4222" }));
client.AddNatsStreams("nats");
```

Publish a CloudEvent to the stream of its event type (without the `com.escendit.` prefix) and aggregate
(`{organization}/{aggregate-id}`):

```csharp
var stream = this.GetStreamProvider("nats")
    .GetStream<CloudEvent>(StreamId.Create("sales.order.placed.v1", "org-01/order-12345"));
await stream.OnNextAsync(cloudEvent);
```

The event needs `id`, `source`, `type`, `time`, `datacontenttype`, `dataschema`, `subject`, and the extensions
`organization` and `partitionkey`.

## Conventions

Events are stored in the JetStream stream `EVENTS`, in binary mode (`ce-*` headers, `Nats-Msg-Id` = the event `id`),
on this subject:

```text
events.{partition}.{organization}.{domain}.{entity}.{event}.v{major}.{aggregate-id}
```

The partition is `FNV-1a-32(UTF-8 bytes of partitionkey) mod 32`. Test vector:
`org-01/sales/order/order-12345` → `0xCFEFF006` → partition `6`, so that event's subject is
`events.6.org-01.sales.order.placed.v1.order-12345`.

To check an event before publishing it, with the same rules the provider applies, use
`new CloudEventEnvelopeValidator(requireTraceParent: false).Validate(cloudEvent)` for the envelope and
`new NatsSubjectValidator().Validate(cloudEvent)` for the subject. Each result lists every violation.

## Documentation

- [Conventions](https://github.com/escendit/orleans-streaming-nats#conventions)
- [Configuration](https://github.com/escendit/orleans-streaming-nats#configuration)
- [NATS permissions](https://github.com/escendit/orleans-streaming-nats#nats-permissions)
- [Retries and dead letters](https://github.com/escendit/orleans-streaming-nats#retries-and-dead-letters)
- [Limits](https://github.com/escendit/orleans-streaming-nats#limits)
- [Versioning](https://github.com/escendit/orleans-streaming-nats#versioning)
- [AsyncAPI document](https://github.com/escendit/orleans-streaming-nats/blob/main/asyncapi/asyncapi.yaml)

Licensed under the Apache License 2.0.
