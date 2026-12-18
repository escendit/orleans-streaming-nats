// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Diagnostics;

using System.Diagnostics;
using System.Reflection;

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
}
