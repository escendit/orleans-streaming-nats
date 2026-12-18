// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Microsoft.Extensions.Logging;

/// <content>
/// The log messages of the queue adapter receiver. They name the consumer and the stream sequence, never the data,
/// the subject, the organization, or the aggregate ID.
/// </content>
internal sealed partial class NatsQueueAdapterReceiver
{
    /// <summary>
    /// Logs a message that can't be decoded as a CloudEvent: it's moved to the dead-letter stream.
    /// </summary>
    /// <param name="providerName">The provider name.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="streamSequence">The stream sequence of the message.</param>
    /// <param name="failureKind">Why the message can't be decoded.</param>
    /// <param name="failureName">The header or attribute name, if the failure is about one.</param>
    [LoggerMessage(
        EventId = 11,
        Level = LogLevel.Warning,
        Message = "NATS stream provider '{ProviderName}' consumer '{ConsumerName}' can't decode message {StreamSequence} as a CloudEvent ({FailureKind}, '{FailureName}'); it goes to the dead-letter stream.")]
    private partial void LogUndecodable(
        string providerName,
        string consumerName,
        ulong streamSequence,
        NatsCloudEventDecodeFailureKind failureKind,
        string? failureName);

    /// <summary>
    /// Logs a CloudEvent that can't be mapped to a stream: it's left unacked, and moved to the dead-letter stream at
    /// its last delivery.
    /// </summary>
    /// <param name="providerName">The provider name.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="streamSequence">The stream sequence of the message.</param>
    /// <param name="cloudEventId">The CloudEvent <c>id</c>.</param>
    /// <param name="numDelivered">How many times the message was delivered.</param>
    [LoggerMessage(
        EventId = 12,
        Level = LogLevel.Warning,
        Message = "NATS stream provider '{ProviderName}' consumer '{ConsumerName}' can't map CloudEvent '{CloudEventId}' of message {StreamSequence} to a stream at delivery {NumDelivered}; it's delivered again, and goes to the dead-letter stream after the last delivery.")]
    private partial void LogUnmappable(
        string providerName,
        string consumerName,
        ulong streamSequence,
        string? cloudEventId,
        ulong numDelivered);

    /// <summary>
    /// Logs an ack that failed: the message is delivered again after its ack wait.
    /// </summary>
    /// <param name="exception">The exception.</param>
    /// <param name="providerName">The provider name.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="streamSequence">The stream sequence of the message.</param>
    [LoggerMessage(
        EventId = 13,
        Level = LogLevel.Warning,
        Message = "NATS stream provider '{ProviderName}' consumer '{ConsumerName}' couldn't ack message {StreamSequence}; it will be delivered again.")]
    private partial void LogAckFailed(
        Exception exception,
        string providerName,
        string consumerName,
        ulong streamSequence);

    /// <summary>
    /// Logs an in-progress ack that failed: the message may be delivered again.
    /// </summary>
    /// <param name="exception">The exception.</param>
    /// <param name="providerName">The provider name.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="streamSequence">The stream sequence of the message.</param>
    [LoggerMessage(
        EventId = 14,
        Level = LogLevel.Warning,
        Message = "NATS stream provider '{ProviderName}' consumer '{ConsumerName}' couldn't extend the ack wait of message {StreamSequence}; it may be delivered again.")]
    private partial void LogInProgressFailed(
        Exception exception,
        string providerName,
        string consumerName,
        ulong streamSequence);

    /// <summary>
    /// Logs a delivery Orleans gave up on before the last delivery: it's left unacked, so JetStream delivers it again
    /// after its back-off.
    /// </summary>
    /// <param name="providerName">The provider name.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="streamSequence">The stream sequence of the message.</param>
    /// <param name="numDelivered">How many times the message was delivered.</param>
    [LoggerMessage(
        EventId = 15,
        Level = LogLevel.Warning,
        Message = "NATS stream provider '{ProviderName}' consumer '{ConsumerName}' couldn't deliver message {StreamSequence} at delivery {NumDelivered}; it's left unacked and will be delivered again.")]
    private partial void LogDeliveryFailed(
        string providerName,
        string consumerName,
        ulong streamSequence,
        ulong numDelivered);

    /// <summary>
    /// Logs a message moved to the dead-letter stream.
    /// </summary>
    /// <param name="providerName">The provider name.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="streamSequence">The stream sequence of the message.</param>
    /// <param name="numDelivered">How many times the message was delivered.</param>
    /// <param name="reason">Why the message was dead-lettered.</param>
    [LoggerMessage(
        EventId = 16,
        Level = LogLevel.Warning,
        Message = "NATS stream provider '{ProviderName}' consumer '{ConsumerName}' moved message {StreamSequence} to the dead-letter stream after {NumDelivered} deliveries ({Reason}).")]
    private partial void LogDeadLettered(
        string providerName,
        string consumerName,
        ulong streamSequence,
        ulong numDelivered,
        string reason);

    /// <summary>
    /// Logs a message that couldn't be moved to the dead-letter stream, and isn't terminated: JetStream delivers it
    /// again.
    /// </summary>
    /// <param name="exception">Why the dead-letter stream doesn't hold the message.</param>
    /// <param name="providerName">The provider name.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="streamSequence">The stream sequence of the message.</param>
    /// <param name="numDelivered">How many times the message was delivered.</param>
    /// <param name="reason">Why the message was to be dead-lettered.</param>
    [LoggerMessage(
        EventId = 17,
        Level = LogLevel.Error,
        Message = "NATS stream provider '{ProviderName}' consumer '{ConsumerName}' couldn't move message {StreamSequence} to the dead-letter stream after {NumDelivered} deliveries ({Reason}); it stays in the stream and will be delivered again.")]
    private partial void LogDeadLetterFailed(
        Exception exception,
        string providerName,
        string consumerName,
        ulong streamSequence,
        ulong numDelivered,
        string reason);

    /// <summary>
    /// Logs a term that failed: the message is in the dead-letter stream, but JetStream delivers it again, and it's
    /// dead-lettered again.
    /// </summary>
    /// <param name="exception">The exception.</param>
    /// <param name="providerName">The provider name.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="streamSequence">The stream sequence of the message.</param>
    [LoggerMessage(
        EventId = 18,
        Level = LogLevel.Warning,
        Message = "NATS stream provider '{ProviderName}' consumer '{ConsumerName}' couldn't terminate dead-lettered message {StreamSequence}; it will be delivered and dead-lettered again.")]
    private partial void LogTermFailed(
        Exception exception,
        string providerName,
        string consumerName,
        ulong streamSequence);
}
