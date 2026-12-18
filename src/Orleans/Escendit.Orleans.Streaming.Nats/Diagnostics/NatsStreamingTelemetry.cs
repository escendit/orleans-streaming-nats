// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Diagnostics;

using System.Diagnostics;
using System.Reflection;
using Escendit.Orleans.Streaming.Nats.CloudEvents;
using NATS.Client.Core;

/// <summary>
/// The telemetry of the NATS stream provider: the name of its <see cref="ActivitySource"/> and of its
/// <see cref="System.Diagnostics.Metrics.Meter"/>.
/// </summary>
/// <remarks>
/// <para>
/// Enable both with the same name, for example with OpenTelemetry:
/// <c>tracing.AddSource(NatsStreamingTelemetry.Name)</c> and <c>metrics.AddMeter(NatsStreamingTelemetry.Name)</c>.
/// </para>
/// <para>
/// The provider traces every publish (a <see cref="ActivityKind.Producer"/> span) and every received message (a
/// <see cref="ActivityKind.Consumer"/> span whose parent is the event's <c>traceparent</c>), with the OpenTelemetry
/// messaging attributes. The spans hold the NATS subject in <c>messaging.destination.name</c>, and so the organization
/// and the aggregate ID; logs and metric tags never do.
/// </para>
/// </remarks>
public static class NatsStreamingTelemetry
{
    /// <summary>
    /// The name of the activity source and of the meter.
    /// </summary>
    public const string Name = "Escendit.Orleans.Streaming.Nats";

    /// <summary>
    /// The <c>messaging.system</c> attribute.
    /// </summary>
    internal const string MessagingSystem = "messaging.system";

    /// <summary>
    /// The value of <see cref="MessagingSystem"/>.
    /// </summary>
    internal const string MessagingSystemNats = "nats";

    /// <summary>
    /// The <c>messaging.operation.type</c> attribute.
    /// </summary>
    internal const string MessagingOperationType = "messaging.operation.type";

    /// <summary>
    /// The <c>messaging.operation.name</c> attribute.
    /// </summary>
    internal const string MessagingOperationName = "messaging.operation.name";

    /// <summary>
    /// The <c>messaging.destination.name</c> attribute: the NATS subject.
    /// </summary>
    internal const string MessagingDestinationName = "messaging.destination.name";

    /// <summary>
    /// The <c>messaging.message.id</c> attribute: the CloudEvent <c>id</c>.
    /// </summary>
    internal const string MessagingMessageId = "messaging.message.id";

    /// <summary>
    /// The <c>messaging.consumer.group.name</c> attribute: the durable consumer name.
    /// </summary>
    internal const string MessagingConsumerGroupName = "messaging.consumer.group.name";

    /// <summary>
    /// The <c>messaging.nats.stream</c> attribute: the JetStream stream that stored the message.
    /// </summary>
    internal const string MessagingNatsStream = "messaging.nats.stream";

    /// <summary>
    /// The <c>messaging.nats.stream.sequence</c> attribute: the stream sequence of the message.
    /// </summary>
    internal const string MessagingNatsStreamSequence = "messaging.nats.stream.sequence";

    /// <summary>
    /// The <c>messaging.nats.message.delivery_count</c> attribute: the delivery count of the message.
    /// </summary>
    internal const string MessagingNatsDeliveryCount = "messaging.nats.message.delivery_count";

    /// <summary>
    /// The <c>error.type</c> attribute.
    /// </summary>
    internal const string ErrorType = "error.type";

    /// <summary>
    /// The <c>orleans.stream.provider</c> metric tag: the provider name.
    /// </summary>
    internal const string OrleansStreamProvider = "orleans.stream.provider";

    /// <summary>
    /// The <c>escendit.streaming.nats.stream</c> metric tag: the JetStream stream name of the provider.
    /// </summary>
    internal const string StreamTag = "escendit.streaming.nats.stream";

    /// <summary>
    /// The <c>escendit.streaming.nats.reason</c> metric tag: why a message was rejected or dead-lettered.
    /// </summary>
    internal const string ReasonTag = "escendit.streaming.nats.reason";

    /// <summary>
    /// Gets the version of the activity source and the meter: the informational version of the library.
    /// </summary>
    /// <value>The version, or <see langword="null"/> if the assembly has none.</value>
    internal static string? Version { get; } =
        typeof(NatsStreamingTelemetry).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;

    /// <summary>
    /// Gets the activity source of the provider's spans.
    /// </summary>
    /// <value>The activity source.</value>
    internal static ActivitySource ActivitySource { get; } = new(Name, Version);

    /// <summary>
    /// Starts the producer span of a publish, a child of <see cref="Activity.Current"/>.
    /// </summary>
    /// <param name="subject">The NATS subject.</param>
    /// <param name="messageId">The CloudEvent <c>id</c>.</param>
    /// <param name="traceParent">The event's own <c>traceparent</c>, or <see langword="null"/>. A valid one is
    /// linked.</param>
    /// <param name="traceState">The event's own <c>tracestate</c>, or <see langword="null"/>. The link gets it after
    /// <see cref="TraceStateSanitizer"/>.</param>
    /// <returns>The span, or <see langword="null"/> if nothing samples it.</returns>
    internal static Activity? StartPublish(string subject, string messageId, string? traceParent, string? traceState)
    {
        if (!ActivitySource.HasListeners())
        {
            return null;
        }

        ActivityLink[]? links = null;
        if (traceParent is not null
            && ActivityContext.TryParse(traceParent, TraceStateSanitizer.Sanitize(traceState), isRemote: true, out var linked))
        {
            links = [new ActivityLink(linked)];
        }

        return ActivitySource.StartActivity(
            "publish",
            ActivityKind.Producer,
            parentContext: default,
            tags:
            [
                new(MessagingSystem, MessagingSystemNats),
                new(MessagingOperationType, "send"),
                new(MessagingOperationName, "publish"),
                new(MessagingDestinationName, subject),
                new(MessagingMessageId, messageId),
            ],
            links: links);
    }

    /// <summary>
    /// Starts the consumer span of a received message. Its parent is the message's <c>ce-traceparent</c> and
    /// <c>ce-tracestate</c> (after <see cref="TraceStateSanitizer"/>), read before the CloudEvent is decoded; without a valid <c>ce-traceparent</c>, it's
    /// <see cref="Activity.Current"/>, which the pulling agent doesn't have, so the span is a root.
    /// </summary>
    /// <param name="headers">The message headers, or <see langword="null"/>.</param>
    /// <param name="subject">The NATS subject.</param>
    /// <param name="consumerName">The durable consumer name.</param>
    /// <param name="streamSequence">The stream sequence of the message.</param>
    /// <param name="numDelivered">The delivery count of the message.</param>
    /// <returns>The span, or <see langword="null"/> if nothing samples it.</returns>
    internal static Activity? StartReceive(
        NatsHeaders? headers,
        string subject,
        string consumerName,
        ulong streamSequence,
        ulong numDelivered)
    {
        if (!ActivitySource.HasListeners())
        {
            return null;
        }

        var parent = default(ActivityContext);
        if (TraceContextHeaders.TryRead(headers, out var traceParent, out var traceState)
            && !ActivityContext.TryParse(traceParent, traceState, isRemote: true, out parent))
        {
            parent = default;
        }

        return ActivitySource.StartActivity(
            "receive",
            ActivityKind.Consumer,
            parent,
            tags:
            [
                new(MessagingSystem, MessagingSystemNats),
                new(MessagingOperationType, "receive"),
                new(MessagingOperationName, "receive"),
                new(MessagingDestinationName, subject),
                new(MessagingConsumerGroupName, consumerName),
                new(MessagingNatsStreamSequence, unchecked((long)streamSequence)),
                new(MessagingNatsDeliveryCount, unchecked((long)numDelivered)),
            ]);
    }

    /// <summary>
    /// Adds the JetStream acknowledgement to a publish span.
    /// </summary>
    /// <param name="activity">The span, or <see langword="null"/>.</param>
    /// <param name="stream">The stream that stored the message.</param>
    /// <param name="sequence">The stream sequence of the message.</param>
    internal static void SetStored(Activity? activity, string? stream, ulong sequence) =>
        activity?
            .SetTag(MessagingNatsStream, stream)
            .SetTag(MessagingNatsStreamSequence, unchecked((long)sequence));

    /// <summary>
    /// Marks a span as failed, with the type of the failure only: no message, and no exception event, because they
    /// can hold the event <c>id</c>, a server URL, or the server's error.
    /// </summary>
    /// <param name="activity">The span, or <see langword="null"/>.</param>
    /// <param name="errorType">The type of the failure, such as the exception's full type name.</param>
    internal static void SetError(Activity? activity, string errorType) =>
        activity?
            .SetStatus(ActivityStatusCode.Error)
            .SetTag(ErrorType, errorType);
}
