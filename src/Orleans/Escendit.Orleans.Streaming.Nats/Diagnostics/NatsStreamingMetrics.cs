// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Diagnostics;

using System.Diagnostics;
using System.Diagnostics.Metrics;
using Escendit.Orleans.Streaming.Nats.Provider;

/// <summary>
/// The metrics of one NATS stream provider.
/// </summary>
/// <remarks>
/// <para>
/// The meter is named <see cref="NatsStreamingTelemetry.Name"/>. It's created with the <see cref="IMeterFactory"/>
/// of the host, or else owned by this instance. Every measurement is tagged with the provider name
/// (<c>orleans.stream.provider</c>). Tags never hold the subject, the organization, the aggregate ID, or the event
/// <c>id</c>.
/// </para>
/// <list type="bullet">
/// <item><description><c>messaging.client.sent.messages</c>: every event the adapter tried to publish, with
/// <c>error.type</c> if the publish failed.</description></item>
/// <item><description><c>escendit.streaming.nats.publish.rejected</c>: every event the adapter rejected before
/// publishing, by reason.</description></item>
/// <item><description><c>escendit.streaming.nats.receive.redelivered</c>: every message a receiver fetched that
/// JetStream had delivered before.</description></item>
/// <item><description><c>escendit.streaming.nats.dead_lettered</c>: every message moved to the dead-letter stream,
/// by reason. Nothing records it yet: it's reserved for the dead-letter stream (#22).</description></item>
/// </list>
/// </remarks>
internal sealed class NatsStreamingMetrics
{
    /// <summary>
    /// The name of the sent-messages counter (OpenTelemetry messaging semantic conventions).
    /// </summary>
    internal const string SentMessagesName = "messaging.client.sent.messages";

    /// <summary>
    /// The name of the rejected-events counter.
    /// </summary>
    internal const string RejectedName = "escendit.streaming.nats.publish.rejected";

    /// <summary>
    /// The name of the redelivered-messages counter.
    /// </summary>
    internal const string RedeliveredName = "escendit.streaming.nats.receive.redelivered";

    /// <summary>
    /// The name of the dead-lettered-messages counter.
    /// </summary>
    internal const string DeadLetteredName = "escendit.streaming.nats.dead_lettered";

    private const string MessageUnit = "{message}";

    private readonly string _providerName;
    private readonly string _streamName;
    private readonly Counter<long> _sent;
    private readonly Counter<long> _rejected;
    private readonly Counter<long> _redelivered;
    private readonly Counter<long> _deadLettered;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsStreamingMetrics"/> class.
    /// </summary>
    /// <param name="providerName">The provider name.</param>
    /// <param name="streamName">The JetStream stream name of the provider.</param>
    /// <param name="meterFactory">Creates the meter, or <see langword="null"/> to create it without a
    /// factory.</param>
    /// <exception cref="ArgumentNullException"><paramref name="providerName"/> or <paramref name="streamName"/> is
    /// <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="providerName"/> or <paramref name="streamName"/> is
    /// empty.</exception>
    public NatsStreamingMetrics(string providerName, string streamName, IMeterFactory? meterFactory)
    {
        ArgumentException.ThrowIfNullOrEmpty(providerName);
        ArgumentException.ThrowIfNullOrEmpty(streamName);

        _providerName = providerName;
        _streamName = streamName;
        var meterOptions = new MeterOptions(NatsStreamingTelemetry.Name) { Version = NatsStreamingTelemetry.Version };
        Meter = meterFactory?.Create(meterOptions) ?? new Meter(meterOptions);
        _sent = Meter.CreateCounter<long>(
            SentMessagesName,
            MessageUnit,
            "The number of events the NATS stream provider tried to publish.");
        _rejected = Meter.CreateCounter<long>(
            RejectedName,
            MessageUnit,
            "The number of events the NATS stream provider rejected before publishing them.");
        _redelivered = Meter.CreateCounter<long>(
            RedeliveredName,
            MessageUnit,
            "The number of fetched messages that JetStream had delivered before.");
        _deadLettered = Meter.CreateCounter<long>(
            DeadLetteredName,
            MessageUnit,
            "The number of messages moved to the dead-letter stream.");
    }

    /// <summary>
    /// Gets the meter of the instruments.
    /// </summary>
    /// <value>The meter.</value>
    internal Meter Meter { get; }

    /// <summary>
    /// Gets the tag value of a rejection reason.
    /// </summary>
    /// <param name="reason">The reason.</param>
    /// <returns>The tag value: stable, whatever the enum member is named.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="reason"/> isn't a defined reason.</exception>
    public static string GetReasonTag(PublishRejectionReason reason) => reason switch
    {
        PublishRejectionReason.NotACloudEvent => "not_a_cloud_event",
        PublishRejectionReason.Envelope => "envelope",
        PublishRejectionReason.Organization => "organization",
        PublishRejectionReason.Mapping => "mapping",
        PublishRejectionReason.Subject => "subject",
        _ => throw new ArgumentOutOfRangeException(nameof(reason), reason, "The rejection reason isn't defined."),
    };

    /// <summary>
    /// Records an event the adapter tried to publish.
    /// </summary>
    /// <param name="errorType">The type of the failure, or <see langword="null"/> if the event was stored.</param>
    public void RecordSent(string? errorType)
    {
        var tags = new TagList
        {
            { NatsStreamingTelemetry.MessagingSystem, NatsStreamingTelemetry.MessagingSystemNats },
            { NatsStreamingTelemetry.MessagingOperationName, "publish" },
            { NatsStreamingTelemetry.OrleansStreamProvider, _providerName },
            { NatsStreamingTelemetry.StreamTag, _streamName },
        };
        if (errorType is not null)
        {
            tags.Add(NatsStreamingTelemetry.ErrorType, errorType);
        }

        _sent.Add(1, tags);
    }

    /// <summary>
    /// Records an event the adapter rejected before publishing it.
    /// </summary>
    /// <param name="reason">Why the event was rejected.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="reason"/> isn't a defined reason.</exception>
    public void RecordRejected(PublishRejectionReason reason) =>
        _rejected.Add(
            1,
            new KeyValuePair<string, object?>(NatsStreamingTelemetry.OrleansStreamProvider, _providerName),
            new KeyValuePair<string, object?>(NatsStreamingTelemetry.ReasonTag, GetReasonTag(reason)));

    /// <summary>
    /// Records a fetched message that JetStream had delivered before.
    /// </summary>
    /// <param name="consumerName">The durable consumer that fetched it.</param>
    public void RecordRedelivered(string consumerName) =>
        _redelivered.Add(
            1,
            new KeyValuePair<string, object?>(NatsStreamingTelemetry.OrleansStreamProvider, _providerName),
            new KeyValuePair<string, object?>(NatsStreamingTelemetry.MessagingConsumerGroupName, consumerName));

    /// <summary>
    /// Records a message moved to the dead-letter stream.
    /// </summary>
    /// <remarks>
    /// Nothing calls it yet: it's reserved for the dead-letter stream (#22).
    /// </remarks>
    /// <param name="consumerName">The durable consumer the message came from.</param>
    /// <param name="reason">Why the message was dead-lettered, a low-cardinality value such as
    /// <c>decode-failed</c>.</param>
    public void RecordDeadLettered(string consumerName, string reason) =>
        _deadLettered.Add(
            1,
            new KeyValuePair<string, object?>(NatsStreamingTelemetry.OrleansStreamProvider, _providerName),
            new KeyValuePair<string, object?>(NatsStreamingTelemetry.MessagingConsumerGroupName, consumerName),
            new KeyValuePair<string, object?>(NatsStreamingTelemetry.ReasonTag, reason));
}
