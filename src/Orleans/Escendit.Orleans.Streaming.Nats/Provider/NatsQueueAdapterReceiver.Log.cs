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
    /// Logs a message that can't be decoded as a CloudEvent, and is left unacked.
    /// </summary>
    /// <param name="providerName">The provider name.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="streamSequence">The stream sequence of the message.</param>
    /// <param name="failureKind">Why the message can't be decoded.</param>
    /// <param name="failureName">The header or attribute name, if the failure is about one.</param>
    [LoggerMessage(
        EventId = 11,
        Level = LogLevel.Warning,
        Message = "NATS stream provider '{ProviderName}' consumer '{ConsumerName}' left message {StreamSequence} unacked: it can't be decoded as a CloudEvent ({FailureKind}, '{FailureName}').")]
    private partial void LogUndecodable(
        string providerName,
        string consumerName,
        ulong streamSequence,
        NatsCloudEventDecodeFailureKind failureKind,
        string? failureName);

    /// <summary>
    /// Logs a CloudEvent that can't be mapped to a stream, and is left unacked.
    /// </summary>
    /// <param name="providerName">The provider name.</param>
    /// <param name="consumerName">The consumer name.</param>
    /// <param name="streamSequence">The stream sequence of the message.</param>
    /// <param name="cloudEventId">The CloudEvent <c>id</c>.</param>
    [LoggerMessage(
        EventId = 12,
        Level = LogLevel.Warning,
        Message = "NATS stream provider '{ProviderName}' consumer '{ConsumerName}' left message {StreamSequence} unacked: CloudEvent '{CloudEventId}' can't be mapped to a stream.")]
    private partial void LogUnmappable(
        string providerName,
        string consumerName,
        ulong streamSequence,
        string? cloudEventId);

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
}
