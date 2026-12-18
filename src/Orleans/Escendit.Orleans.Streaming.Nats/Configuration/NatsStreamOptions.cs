// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Configuration;

using Escendit.Orleans.Streaming.Nats.Conventions;

/// <summary>
/// Options of a NATS JetStream stream provider.
/// </summary>
/// <remarks>
/// <para>
/// These options never hold credentials or a connection: the NATS connection is resolved from dependency injection,
/// and configured there. Keep secrets out of the provider configuration.
/// </para>
/// <para>
/// The options are validated at startup. Every broken rule is reported, together with the provider name.
/// </para>
/// </remarks>
public sealed class NatsStreamOptions
{
    /// <summary>
    /// The default <see cref="StreamName"/>.
    /// </summary>
    internal const string DefaultStreamName = "EVENTS";

    /// <summary>
    /// The default <see cref="SubjectPrefix"/>.
    /// </summary>
    internal const string DefaultSubjectPrefix = NatsSubjectBuilder.DefaultSubjectPrefix;

    /// <summary>
    /// The default <see cref="PartitionCount"/>.
    /// </summary>
    internal const int DefaultPartitionCount = NatsSubjectBuilder.DefaultPartitionCount;

    /// <summary>
    /// The smallest valid <see cref="PartitionCount"/>.
    /// </summary>
    internal const int MinPartitionCount = 1;

    /// <summary>
    /// The largest valid <see cref="PartitionCount"/>.
    /// </summary>
    internal const int MaxPartitionCount = 1024;

    /// <summary>
    /// The default <see cref="TypePrefix"/>.
    /// </summary>
    internal const string DefaultTypePrefix = NatsSubjectBuilder.DefaultTypePrefix;

    /// <summary>
    /// The default <see cref="ConsumerPrefix"/>: none.
    /// </summary>
    internal const string DefaultConsumerPrefix = "";

    /// <summary>
    /// The default <see cref="MaxDeliver"/>.
    /// </summary>
    internal const int DefaultMaxDeliver = 6;

    /// <summary>
    /// The default <see cref="MaxAckPending"/>.
    /// </summary>
    internal const int DefaultMaxAckPending = 1000;

    /// <summary>
    /// The default <see cref="FetchBatchSize"/>.
    /// </summary>
    internal const int DefaultFetchBatchSize = 100;

    /// <summary>
    /// The default <see cref="DeadLetterStreamName"/>.
    /// </summary>
    internal const string DefaultDeadLetterStreamName = "EVENTS_DLQ";

    /// <summary>
    /// The default <see cref="DeadLetterSubjectPrefix"/>.
    /// </summary>
    internal const string DefaultDeadLetterSubjectPrefix = "dlq.events";

    /// <summary>
    /// The default <see cref="AckWait"/>.
    /// </summary>
    internal static readonly TimeSpan DefaultAckWait = TimeSpan.FromSeconds(60);

    /// <summary>
    /// The default <see cref="DuplicateWindow"/>.
    /// </summary>
    internal static readonly TimeSpan DefaultDuplicateWindow = TimeSpan.FromMinutes(2);

    /// <summary>
    /// Gets or sets the name of the JetStream stream that holds the events.
    /// </summary>
    /// <value>
    /// Defaults to <c>EVENTS</c>. Must be a valid NATS name: non-empty, at most 255 UTF-8 bytes, and without
    /// <c>.</c>, <c>*</c>, <c>&gt;</c>, <c>/</c>, <c>\</c>, whitespace, control, or invisible characters.
    /// </value>
    public string StreamName { get; set; } = DefaultStreamName;

    /// <summary>
    /// Gets or sets the first token or tokens of every event subject:
    /// <c>{SubjectPrefix}.{partition}.{organization}.{domain}.{entity}.{event}.v{major}.{subject}</c>.
    /// </summary>
    /// <value>
    /// Defaults to <c>events</c>. Must be one or more <c>.</c>-separated subject tokens, without wildcards.
    /// </value>
    public string SubjectPrefix { get; set; } = DefaultSubjectPrefix;

    /// <summary>
    /// Gets or sets the number of partitions. Every partition has its own durable consumer.
    /// </summary>
    /// <value>
    /// Defaults to <c>32</c>. Must be between <c>1</c> and <c>1024</c>, inclusive. The partition a key maps to depends
    /// on this value, so changing it on a running system moves keys between partitions.
    /// </value>
    public int PartitionCount { get; set; } = DefaultPartitionCount;

    /// <summary>
    /// Gets or sets the prefix every CloudEvent <c>type</c> must start with. The rest of the type,
    /// <c>{domain}.{entity}.{event}.v{major}</c>, becomes part of the subject.
    /// </summary>
    /// <value>
    /// Defaults to <c>com.escendit.</c>. Must be one or more <c>.</c>-separated subject tokens followed by <c>.</c>.
    /// </value>
    public string TypePrefix { get; set; } = DefaultTypePrefix;

    /// <summary>
    /// Gets or sets the prefix of the durable consumer names. The consumer of a partition is named
    /// <c>{partition}</c> without a prefix, and <c>{ConsumerPrefix}-{partition}</c> with one, for example
    /// <c>domain-server-6</c>.
    /// </summary>
    /// <value>
    /// Defaults to the empty string: no prefix. <c>AddNatsStreams</c> sets it to the provider name first, so providers on
    /// the same stream don't share durable consumers; configure it to replace that. Must not be <see langword="null"/>. A non-empty prefix must be a
    /// valid NATS name (see <see cref="StreamName"/>), and the name of the last partition's consumer must not be
    /// longer than 255 UTF-8 bytes. Durable consumers are found by name, so changing the prefix starts new consumers.
    /// </value>
    public string ConsumerPrefix { get; set; } = DefaultConsumerPrefix;

    /// <summary>
    /// Gets or sets a filter appended under the filter subject of each partition's consumer. With
    /// <c>org-01.&gt;</c>, the consumer of partition <c>{k}</c> filters on <c>events.{k}.org-01.&gt;</c> instead of
    /// <c>events.{k}.&gt;</c>.
    /// </summary>
    /// <value>
    /// Defaults to <see langword="null"/>: no additional filter. This is the only option that allows wildcards. If
    /// set, it must be one or more <c>.</c>-separated tokens, each a valid subject token or exactly <c>*</c>;
    /// <c>&gt;</c> is allowed only as the whole last token. Empty tokens and whitespace are invalid.
    /// </value>
    public string? AdditionalFilter { get; set; }

    /// <summary>
    /// Gets or sets the maximum number of times a message is delivered. After the last delivery fails, the message
    /// goes to the dead-letter stream.
    /// </summary>
    /// <value>
    /// Defaults to <c>6</c>: the first delivery and five redeliveries. Must be at least <c>1</c>.
    /// </value>
    /// <remarks>
    /// <para>
    /// The provider enforces it, not the server: the durable consumers have no delivery limit, so a message whose
    /// dead-letter publish failed is delivered again, and moved then, instead of being dropped by the server.
    /// </para>
    /// <para>
    /// Each delivery is retried by Orleans first, for <c>StreamPullingAgentOptions.MaxEventDeliveryTime</c> (one
    /// minute by default), before it counts as failed.
    /// </para>
    /// </remarks>
    public int MaxDeliver { get; set; } = DefaultMaxDeliver;

    /// <summary>
    /// Gets or sets the redelivery delays: entry <c>n</c> is the delay before redelivery <c>n + 1</c>.
    /// </summary>
    /// <value>
    /// <para>
    /// Defaults to <c>1s, 5s, 30s, 2m, 10m</c>; every instance gets its own list. Must not be
    /// <see langword="null"/>, and every entry must be greater than <see cref="TimeSpan.Zero"/>. An empty list means
    /// no back-off: redeliveries wait for <see cref="AckWait"/>.
    /// </para>
    /// <para>
    /// A non-empty list replaces <see cref="AckWait"/>: the NATS server uses the first entry as the acknowledgement
    /// wait instead.
    /// </para>
    /// <para>
    /// Must have fewer entries than <see cref="MaxDeliver"/>. This is stricter than NATS, which only rejects more
    /// entries than <see cref="MaxDeliver"/>: there are at most <see cref="MaxDeliver"/> - 1 redeliveries, so with as
    /// many entries as <see cref="MaxDeliver"/> the last one would never be used, because the message goes to the
    /// dead-letter stream after delivery <see cref="MaxDeliver"/>.
    /// </para>
    /// </value>
    public IReadOnlyList<TimeSpan> BackOff { get; set; } = CreateDefaultBackOff();

    /// <summary>
    /// Gets or sets how long the server waits for an acknowledgement before it redelivers a message.
    /// </summary>
    /// <value>
    /// Defaults to <c>60</c> seconds. Must be greater than <see cref="TimeSpan.Zero"/>. Applies only when
    /// <see cref="BackOff"/> is empty: a non-empty <see cref="BackOff"/> overrides it with its first entry.
    /// </value>
    public TimeSpan AckWait { get; set; } = DefaultAckWait;

    /// <summary>
    /// Gets or sets the maximum number of delivered, unacknowledged messages per partition consumer.
    /// </summary>
    /// <value>
    /// Defaults to <c>1000</c>, the NATS server default. Must be at least <c>1</c>. It bounds the messages in flight:
    /// with 32 partitions at most 32,000, so a crash redelivers at most that many. It also stays well below the
    /// default size of the Orleans <c>SimpleQueueAdapterCache</c> (4096).
    /// </value>
    public int MaxAckPending { get; set; } = DefaultMaxAckPending;

    /// <summary>
    /// Gets or sets the maximum number of messages a partition receiver pulls in one request.
    /// </summary>
    /// <value>
    /// Defaults to <c>100</c>, which keeps round trips to the server low. Must be at least <c>1</c> and at most
    /// <see cref="MaxAckPending"/>: a larger batch could never be filled.
    /// </value>
    public int FetchBatchSize { get; set; } = DefaultFetchBatchSize;

    /// <summary>
    /// Gets or sets the name of the JetStream stream that holds messages that failed every delivery, and messages that
    /// can't be decoded.
    /// </summary>
    /// <remarks>
    /// A message is stored there only when this stream acknowledges it; otherwise it stays in <see cref="StreamName"/>
    /// and is delivered again.
    /// </remarks>
    /// <value>
    /// Defaults to <c>EVENTS_DLQ</c>. Must be a valid NATS name (see <see cref="StreamName"/>), and must differ from
    /// <see cref="StreamName"/> (ordinal comparison).
    /// </value>
    public string DeadLetterStreamName { get; set; } = DefaultDeadLetterStreamName;

    /// <summary>
    /// Gets or sets the first token or tokens of the dead-letter subjects.
    /// </summary>
    /// <value>
    /// Defaults to <c>dlq.events</c>. Must be one or more <c>.</c>-separated subject tokens, without wildcards, and
    /// must not overlap <see cref="SubjectPrefix"/>: the two must differ, and neither may be a token prefix of the
    /// other (<c>a</c> and <c>a.b</c> overlap; <c>events</c> and <c>eventsx</c> don't). Otherwise the event stream
    /// would capture dead letters, or the other way round.
    /// </value>
    public string DeadLetterSubjectPrefix { get; set; } = DefaultDeadLetterSubjectPrefix;

    /// <summary>
    /// Gets or sets the window in which the server drops a message with an already seen message ID.
    /// </summary>
    /// <value>
    /// Defaults to <c>2</c> minutes. Must be greater than <see cref="TimeSpan.Zero"/>. It's a setting of the streams,
    /// so it's applied only when <see cref="ProvisionStreams"/> is <see langword="true"/>; otherwise the streams keep
    /// their own.
    /// </value>
    public TimeSpan DuplicateWindow { get; set; } = DefaultDuplicateWindow;

    /// <summary>
    /// Gets or sets a value indicating whether the provider creates or updates the streams at startup.
    /// </summary>
    /// <value>
    /// Defaults to <see langword="false"/>: the streams must already exist, which suits deployments where the
    /// streams are managed outside the application. The provider then only verifies at startup that both streams
    /// exist and capture the expected subjects, and fails startup otherwise.
    /// </value>
    /// <remarks>
    /// <para>
    /// The streams are <see cref="StreamName"/>, which must capture <c>{SubjectPrefix}.&gt;</c>, and
    /// <see cref="DeadLetterStreamName"/>, which must capture <c>{DeadLetterSubjectPrefix}.&gt;</c>. A stream captures
    /// a subject when one of its subjects covers it: <c>events.&gt;</c>, <c>*.&gt;</c>, and <c>&gt;</c> all capture
    /// <c>events.&gt;</c>.
    /// </para>
    /// <para>
    /// When <see langword="true"/>, a missing stream is created with its subject, file storage, limits retention, and
    /// <see cref="DuplicateWindow"/>. An existing stream is merged: its other settings and subjects are kept, the
    /// subject is added if the stream doesn't capture it, and <see cref="DuplicateWindow"/> is set. A stream that
    /// can't be merged, because it isn't on file storage or doesn't have limits retention (NATS can't change those), or
    /// because the connection may not update it, is used as it is if it captures the subject, and fails startup
    /// otherwise.
    /// </para>
    /// <para>
    /// Only silos verify or provision, before the stream provider initializes. A failure stops the silo with an
    /// <see cref="global::Orleans.Runtime.OrleansConfigurationException"/> that names the provider, the stream, and the
    /// subject. The durable consumers are always created or updated by the provider, whatever this value.
    /// </para>
    /// </remarks>
    public bool ProvisionStreams { get; set; }

    /// <summary>
    /// Creates the default <see cref="BackOff"/>: a new array per call, so instances never share it.
    /// </summary>
    /// <returns>The default back-off.</returns>
    internal static TimeSpan[] CreateDefaultBackOff() =>
    [
        TimeSpan.FromSeconds(1),
        TimeSpan.FromSeconds(5),
        TimeSpan.FromSeconds(30),
        TimeSpan.FromMinutes(2),
        TimeSpan.FromMinutes(10),
    ];
}
