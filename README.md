# Escendit.Orleans.Streaming.Nats

An [Orleans](https://learn.microsoft.com/dotnet/orleans/) stream provider for
[NATS JetStream](https://docs.nats.io/nats-concepts/jetstream). Stream items are
[CloudEvents](https://cloudevents.io/). The provider follows a fixed set of conventions for subjects, partitioning,
and headers, so Orleans and non-Orleans publishers and consumers see the same messages.

- Package: `Escendit.Orleans.Streaming.Nats`, for .NET 10 and Orleans 10.
- A persistent stream provider: one Orleans queue per partition, each read by a durable JetStream pull consumer.
  Delivery is at least once.
- The wire contract is also described in AsyncAPI 3: [`asyncapi/asyncapi.yaml`](asyncapi/asyncapi.yaml).

## Contents

- [Quick start](#quick-start)
- [Conventions](#conventions)
- [Configuration](#configuration)
- [Streams and consumers](#streams-and-consumers)
- [NATS permissions](#nats-permissions)
- [Retries and dead letters](#retries-and-dead-letters)
- [Telemetry](#telemetry)
- [Limits](#limits)
- [Versioning](#versioning)
- [Contributing and security](#contributing-and-security)

## Quick start

```sh
dotnet add package Escendit.Orleans.Streaming.Nats
```

The provider takes its NATS connection from dependency injection: the `INatsConnection` keyed by the provider name, or
else the unkeyed one. Configure credentials and TLS on the connection. The provider options never hold them.

On a silo:

```csharp
using NATS.Client.Core;
using Orleans.Hosting;

builder.UseOrleans(silo =>
{
    silo.Services.AddSingleton<INatsConnection>(_ => new NatsConnection(new NatsOpts { Url = "nats://localhost:4222" }));
    silo.AddMemoryGrainStorage("PubSubStore");
    silo.AddNatsStreams("nats", options =>
    {
        // Create or update the streams at startup. Leave it off when the streams are managed outside the application.
        options.ProvisionStreams = true;
    });
});
```

On a cluster client, which only publishes:

```csharp
builder.UseOrleansClient(client =>
{
    client.Services.AddSingleton<INatsConnection>(_ => new NatsConnection(new NatsOpts { Url = "nats://localhost:4222" }));
    client.AddNatsStreams("nats");
});
```

Silos and clients of a provider must use the same options that shape the subjects (`SubjectPrefix`, `PartitionCount`,
and `TypePrefix`).

Publish a CloudEvent to the stream of its event type and aggregate. The stream namespace is the event type without the
type prefix, and the stream key is `{organization}/{aggregate-id}`:

```csharp
using System.Text.Json;
using CloudNative.CloudEvents;
using Orleans.Runtime;

var cloudEvent = new CloudEvent
{
    Id = "0192f0c4-bbbb-7000-8000-000000000001",
    Source = new Uri("urn:escendit:sales"),
    Type = "com.escendit.sales.order.placed.v1",
    Time = DateTimeOffset.UtcNow,
    DataContentType = "application/json",
    DataSchema = new Uri("https://schemas.escendit.com/sales/order/placed/v1.0.json"),
    Subject = "order-12345",
    Data = JsonSerializer.SerializeToElement(new { orderId = "order-12345" }),
    ["organization"] = "org-01",
    ["partitionkey"] = "org-01/sales/order/order-12345",
};

var stream = this.GetStreamProvider("nats")
    .GetStream<CloudEvent>(StreamId.Create("sales.order.placed.v1", "org-01/order-12345"));
await stream.OnNextAsync(cloudEvent);
```

Subscribe from a grain like with any Orleans stream: `GetStream<CloudEvent>(…)` with the same stream ID, then
`SubscribeAsync`, or an implicit subscription on the stream namespace.

## Conventions

These conventions are the wire contract. Other services publish and consume the same subjects, so they change only
with a breaking release (see [Versioning](#versioning)). The values below are the defaults; the options that change
them are listed under [Configuration](#configuration).

```mermaid
sequenceDiagram
    participant P as Publishing grain or client
    participant A as Queue adapter
    participant E as JetStream stream EVENTS
    participant R as Partition receiver (durable consumer)
    participant C as Consuming grain
    participant D as JetStream stream EVENTS_DLQ
    P->>A: OnNextAsync(CloudEvent)
    A->>A: Check the envelope, the organization, the mapping, and the subject
    A->>E: Publish in binary mode to events.{partition}.…, Nats-Msg-Id = id
    E->>R: Deliver (at least once)
    R->>C: OnNextAsync(CloudEvent)
    alt Delivered
        R->>E: Ack
    else Delivery failed, before MaxDeliver
        R->>E: No ack: redelivered after the next back-off
    else Delivery MaxDeliver failed, or the message can't be decoded
        R->>D: Publish to dlq.events.{original subject}
        R->>E: Terminate (+TERM)
    end
```

### Subjects

Every event is stored on this subject in the stream `EVENTS`, which captures `events.>`:

```text
events.{partition}.{organization}.{domain}.{entity}.{event}.v{major}.{aggregate-id}
```

For example, `events.6.org-01.sales.order.placed.v1.order-12345`.

| Token | From | Example |
| --- | --- | --- |
| `events` | `SubjectPrefix` | `events` |
| `{partition}` | FNV-1a-32 of `partitionkey`, modulo `PartitionCount` (see [Partitioning](#partitioning)) | `6` |
| `{organization}` | The `organization` extension | `org-01` |
| `{domain}.{entity}.{event}.v{major}` | The CloudEvent `type` without `TypePrefix` (`com.escendit.`) | `sales.order.placed.v1` |
| `{aggregate-id}` | The CloudEvent `subject` | `order-12345` |

- Every token must be a valid NATS subject token: not empty, and without `.`, `*`, `>`, whitespace, or control
  characters. A value can never add tokens to the subject or turn it into a wildcard.
- `{major}` is an ASCII number without leading zeros (`v1`, `v12`, not `v01`), so one version has one subject.
- To check an event against these rules before publishing it, see
  [Checking events before publishing](#checking-events-before-publishing).
- The partition consumer `k` filters on `events.{k}.>` (or `events.{k}.{AdditionalFilter}`). Other consumers can use
  any wildcard filter, for example `events.*.org-01.sales.order.>` for all order events of one organization.

### Partitioning

The partition is computed from the `partitionkey` extension, by every publisher, in every language:

```text
partition = FNV-1a-32(UTF-8 bytes of partitionkey) mod PartitionCount

FNV-1a-32:  h = 0x811C9DC5                                          (offset basis)
            for each byte b:  h = (h XOR b) * 0x01000193 mod 2^32    (FNV prime)
```

Test vector, which every implementation must pass: `org-01/sales/order/order-12345` → `0xCFEFF006` → partition `6`
(with the default 32 partitions).

- Hash the UTF-8 bytes. Never use a runtime hash such as .NET's `string.GetHashCode()`: it's randomized per process.
- The partition key defines the ordering scope. The recommended key is
  `{organization}/{domain}/{entity}/{aggregate-id}`: all events of an aggregate (placed, paid, shipped, …) share a
  partition and stay in order, while different aggregates spread across partitions. See [Limits](#limits) for coarser
  keys.

### CloudEvents

- **Binary mode on publish.** Every attribute, including `specversion` and the extensions, is a `ce-{name}` header,
  with the attribute's canonical string value, percent-encoded. `datacontenttype` is also written as
  `Content-Type`. The body is the event data.
- **Both modes on receipt.** A `Content-Type` of `application/cloudevents+json` means structured mode (the JSON event
  format). Anything else with a `ce-` header is binary mode. A message that can't be decoded goes to the dead-letter
  stream.
- **Required attributes:** `id`, `source`, `type`, `time`, `datacontenttype`, `dataschema`, `subject`, and the
  extensions `partitionkey` and `organization`. String values must not be empty or white space.
- **Optional extensions:** `traceparent` and `tracestate` (W3C Trace Context; a `traceparent` must be valid if it's
  set), `correlationid`, `causationid`, `authtype` and `authid`, and `dataref`.
- To check an event against these rules before publishing it, see
  [Checking events before publishing](#checking-events-before-publishing).

### Deduplication

The CloudEvent `id` is sent as `Nats-Msg-Id`. JetStream drops a message whose ID it has seen within the stream's
duplicate window (`DuplicateWindow`, 2 minutes by default). Publishing a batch again after a failure is therefore
safe: the events that were already stored are dropped. Beyond the window, consumers deduplicate on `source` + `id`.

### Stream mapping

The provider maps an event to an Orleans stream with an `ICloudEventStreamIdMapper`. The default,
`DefaultCloudEventStreamIdMapper`, maps:

- the **namespace** to the event type without the type prefix: `sales.order.placed.v1`;
- the **key** to `{organization}/{aggregate-id}`: `org-01/order-12345`.

A grain that wants several event types of an aggregate subscribes to one stream per event type. All of them share a
partition, so they come from the same queue. To map differently, register your own mapper keyed by the provider name:
`services.AddKeyedSingleton<ICloudEventStreamIdMapper, MyMapper>("nats")`.

### Organization and mapping checks

Before publishing a batch, the provider checks every event, and publishes none if one fails:

1. The item is a `CloudEvent`; otherwise `ArgumentException`.
2. The envelope is valid (see [CloudEvents](#cloudevents)); otherwise `ArgumentException`.
3. The `organization` is the organization in the stream key; otherwise `OrganizationMismatchException`. An event can't
   be published to another organization's stream.
4. The mapper maps the event to the stream it's published to; otherwise `StreamMappingMismatchException`.
5. The attributes make a valid subject; otherwise `ArgumentException`.

Rejected events are logged and counted by reason, without their data, organization, or aggregate ID.

### Checking events before publishing

A publisher that retries a failed batch until it succeeds can check its events first, with the same rules the
provider uses, so one event the provider can't accept doesn't stop it for good:

- `CloudEventEnvelopeValidator` makes check 2 above. Pass `requireTraceParent: false` to check exactly what the
  provider checks: it sets a missing `traceparent` itself. The default, `true`, also requires `traceparent`.
- `NatsSubjectValidator` makes check 5: the `type` (`TypePrefix` and `{domain}.{entity}.{event}.v{major}`), the
  `organization`, and the `subject` make a valid NATS subject. Pass the provider's `TypePrefix` if you changed it.
  `NatsSubjectValidator.IsValidToken` checks a single value, such as an organization or an aggregate ID, against the
  token rules.

```csharp
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Conventions;

var envelope = new CloudEventEnvelopeValidator(requireTraceParent: false);
var subject = new NatsSubjectValidator();

foreach (var cloudEvent in batch)
{
    var violations = envelope.Validate(cloudEvent).Violations.Concat(subject.Validate(cloudEvent).Violations);
    if (violations.Any())
    {
        // For example: "CloudEvent attribute 'partitionkey' is missing."
        throw new InvalidOperationException(string.Join(" ", violations));
    }
}
```

Both results list every violation, not only the first, as a `CloudEventViolation`: the attribute name and a
`CloudEventViolationKind` (`Missing`, `Empty`, `WrongType`, or `InvalidFormat`). A missing or blank attribute that
both validators check is reported by both. A violation's description names the attribute, never its value, so it's
safe to log. Later versions may add kinds.

The mapping check (4) is `ICloudEventStreamIdMapper.GetStreamId`, which you can call yourself, for example on
`DefaultCloudEventStreamIdMapper`. The organization check (3) depends on the stream you publish to.

### Dead letters and tracing

Messages that fail every delivery, or can't be decoded, are moved to the dead-letter stream `EVENTS_DLQ`, under
`dlq.events.{original subject}` (see [Retries and dead letters](#retries-and-dead-letters)). Publishing and receiving
are traced with OpenTelemetry, and the trace context travels in `ce-traceparent` and `ce-tracestate` (see
[Telemetry](#telemetry)).

## Configuration

Add a provider with `AddNatsStreams(name, …)` on a silo builder or a client builder. Configure it with an
`Action<NatsStreamOptions>`, or with the configurator:

```csharp
silo.AddNatsStreams("nats", configurator =>
{
    configurator.ConfigureNats(options => options.Configure(o => o.StreamName = "EVENTS"));
    configurator.ConfigurePartitioning(32);
    configurator.ConfigureCache(4096); // silos only: the size of each queue's cache
});
```

`ConfigureNats` gives you the `OptionsBuilder<NatsStreamOptions>`, so the options can also be bound from
configuration. They're validated when the host starts: invalid options, or a missing connection, stop the start with
an `OptionsValidationException` that names the provider and every broken rule.

| Option | Default | Rules and notes |
| --- | --- | --- |
| `StreamName` | `EVENTS` | The stream that holds the events. A valid NATS name: no `.`, `*`, `>`, `/`, `\`, or whitespace, at most 255 bytes. |
| `SubjectPrefix` | `events` | The first token or tokens of every subject. No wildcards. |
| `PartitionCount` | `32` | 1 to 1024. One queue and one durable consumer per partition. Changing it needs a migration (see [Limits](#limits)). |
| `TypePrefix` | `com.escendit.` | Every CloudEvent `type` must start with it. Subject tokens followed by `.`. |
| `ConsumerPrefix` | The provider name | The durable consumers are named `{ConsumerPrefix}-{partition}`. See [Consumer names](#consumer-names). |
| `AdditionalFilter` | none | Narrows each partition consumer to `{SubjectPrefix}.{k}.{AdditionalFilter}`, for example `org-01.>`. The only option that allows wildcards. |
| `MaxDeliver` | `6` | Deliveries before a message is dead-lettered. At least 1. |
| `BackOff` | `1s, 5s, 30s, 2m, 10m` | The delay before each redelivery. Fewer entries than `MaxDeliver`, each greater than zero. A non-empty list replaces `AckWait`. |
| `AckWait` | `60s` | How long the server waits for an ack before it redelivers. Used only when `BackOff` is empty. |
| `MaxAckPending` | `1000` | Delivered, unacknowledged messages per partition consumer. At least 1. |
| `FetchBatchSize` | `100` | Messages a receiver pulls in one request. 1 to `MaxAckPending`. |
| `DeadLetterStreamName` | `EVENTS_DLQ` | The dead-letter stream. A valid NATS name, different from `StreamName`. |
| `DeadLetterSubjectPrefix` | `dlq.events` | The first tokens of the dead-letter subjects. Must not overlap `SubjectPrefix`. |
| `DuplicateWindow` | `2m` | The streams' deduplication window. Applied only with `ProvisionStreams`. |
| `ProvisionStreams` | `false` | Create or update the streams at startup, instead of only verifying them (see [Streams and consumers](#streams-and-consumers)). |

Other services, keyed by the provider name:

- `INatsConnection`: the connection, or else the unkeyed one. Required.
- `ICloudEventStreamIdMapper`: the stream mapping, or else `DefaultCloudEventStreamIdMapper` for `TypePrefix`.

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

### Consumer names

The durable consumer of partition `k` is named `{ConsumerPrefix}-{k}`, for example `nats-6`. `AddNatsStreams` sets
`ConsumerPrefix` to the provider name, so configure it to replace that, for example with the service name
(`domain-server`). The prefix must be a valid NATS name, so a provider name with a `.` needs an explicit prefix.

- **Each service gets every event.** Services with different prefixes on the same stream each have their own
  consumers, so each receives all events (fan-out).
- **Same names, shared consumers.** Instances with the same prefix share the consumers, and split the events between
  them. That's how the silos of one service work together. Two providers of one silo with the same stream and prefix
  would share their consumers too, so the silo doesn't start.
- **The empty-prefix caveat.** With `ConsumerPrefix = ""`, the consumers are named `0` to `31`. Every service that
  does the same on the stream shares them, and gets only part of the events. A silo logs a warning (event 21) for
  every provider with an empty prefix.
- **Renaming starts over.** Durable consumers are found by name. A new prefix creates new consumers, which start
  from the beginning of the stream. The old ones stay on the server until you delete them.

## NATS permissions

The provider needs only a few subjects. These are the suggested permissions for the default names (the streams
`EVENTS` and `EVENTS_DLQ`, and the subjects `events.>` and `dlq.events.>`). The integration tests run a silo and a
client as these users
([`nats-permissions.conf`](tests/Orleans/Escendit.Orleans.Streaming.Nats.IntegrationTests/Hosting/nats-permissions.conf)),
and fail on any permission violation.

A silo whose streams are managed outside the application (`ProvisionStreams = false`):

```text
permissions: {
  publish: {
    allow: [
      "events.>",                             # publish events
      "dlq.events.>",                         # publish dead letters
      "$JS.API.STREAM.INFO.EVENTS",           # verify the streams at startup
      "$JS.API.STREAM.INFO.EVENTS_DLQ",
      "$JS.API.CONSUMER.CREATE.EVENTS.>",     # create or update the durable consumers
      "$JS.API.CONSUMER.MSG.NEXT.EVENTS.*",   # fetch messages
      "$JS.ACK.EVENTS.>"                      # ack, nak, in-progress, and terminate
    ]
  }
  subscribe: {
    allow: ["_INBOX.>"]                       # replies: publish acks, API responses, fetched messages
  }
}
```

A silo that creates and updates its streams (`ProvisionStreams = true`) also needs:

```text
"$JS.API.STREAM.CREATE.EVENTS",
"$JS.API.STREAM.CREATE.EVENTS_DLQ",
"$JS.API.STREAM.UPDATE.EVENTS",
"$JS.API.STREAM.UPDATE.EVENTS_DLQ"
```

A cluster client only publishes:

```text
permissions: {
  publish: { allow: ["events.>"] }
  subscribe: { allow: ["_INBOX.>"] }
}
```

- With other names, replace `EVENTS`, `EVENTS_DLQ`, `events`, and `dlq.events` with `StreamName`,
  `DeadLetterStreamName`, `SubjectPrefix`, and `DeadLetterSubjectPrefix`. If the connection uses a custom inbox
  prefix, allow that instead of `_INBOX.>`.
- NATS wildcards match whole tokens, so a permission can't be limited to the consumers with one prefix:
  `$JS.API.CONSUMER.CREATE.EVENTS.>` allows creating any consumer on `EVENTS`.
- A client publishing directly, without Orleans, needs the same permissions as a cluster client.
- Separate NATS accounts isolate deployments completely, without any change to these names.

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

## Limits

- **Ordering is per partition key.** Events with the same `partitionkey` stay in order. Nothing is ordered across
  keys, and consumers must not rely on it.
- **Coarser partition keys cost parallelism.** A key such as `{organization}/{domain}/{entity}` keeps all of an
  organization's orders in order, but puts them in one partition: they're consumed by one queue, one after the other,
  and a large organization becomes a hot partition. Choose a coarser key per event type, and record why in the event
  type's documentation. Order across aggregates is often better modelled as its own aggregate.
- **At most `PartitionCount` queues.** A provider reads at most 32 partitions (by default) in parallel, spread across
  the silos.
- **Changing `PartitionCount` needs a migration.** The partition is part of the subject, so a new count moves keys to
  other subjects and consumers, and events of one key could be consumed out of order. Plan it: stop the publishers,
  let the consumers drain the stream, deploy every silo and client with the new count, then start publishing again.
  Every silo and client of a provider must always use the same count.
- **At least once.** Events can be delivered more than once (after a failure, a redelivery, or a restart), so
  consumers must tolerate duplicates.
- **One stream provider per subject space.** Two streams on one NATS account can't capture overlapping subjects. Give
  providers that must be isolated their own `SubjectPrefix` and `DeadLetterSubjectPrefix`, or their own NATS account.

## Versioning

- **The package version is the Orleans version** it's built against: Orleans `10.4.2` → package `10.4.2`.
- **Our own fixes** add a fourth segment: `10.4.2.1`, `10.4.2.2`, and so on, until the next Orleans version.
- **Prereleases** are release candidates of the next version, against stable Orleans: `10.4.2-rc.1`, or
  `10.4.2.1-rc.1`. nuget.org lists them as prerelease packages.
- **Every release** on the [releases page](https://github.com/escendit/orleans-streaming-nats/releases) has the
  package, its symbols, and a CycloneDX SBOM attached, with signed build provenance. To verify a package downloaded
  from the release (the package on nuget.org carries an extra nuget.org signature, so verify the release asset):

  ```sh
  gh attestation verify Escendit.Orleans.Streaming.Nats.<version>.nupkg --repo escendit/orleans-streaming-nats
  ```
- **The wire contract** (the subjects, the headers, and the partitioning) is part of the public API. It only changes
  in a release that says so as a breaking change. The AsyncAPI document's `info.version` is the contract's version,
  not the package's.

## Contributing and security

- How we work, and the commands to build and test: [`AGENTS.md`](AGENTS.md).
- Report vulnerabilities as described in [`SECURITY.md`](SECURITY.md), never in a public issue.
- Licensed under the Apache License 2.0: [`LICENSE`](LICENSE).
