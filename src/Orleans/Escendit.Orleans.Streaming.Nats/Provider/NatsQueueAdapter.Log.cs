// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using Microsoft.Extensions.Logging;

/// <content>
/// The log messages of the queue adapter.
/// </content>
internal sealed partial class NatsQueueAdapter
{
    /// <summary>
    /// Logs a rejected event: only the reason, the event <c>id</c>, and the stream namespace, never the data, the
    /// organization, or the aggregate ID.
    /// </summary>
    /// <param name="providerName">The provider name.</param>
    /// <param name="reason">Why the event was rejected.</param>
    /// <param name="cloudEventId">The CloudEvent <c>id</c>, or <see langword="null"/> if the item isn't a
    /// CloudEvent or has none.</param>
    /// <param name="streamNamespace">The namespace of the target stream.</param>
    [LoggerMessage(
        EventId = 1,
        Level = LogLevel.Warning,
        Message = "NATS stream provider '{ProviderName}' rejected CloudEvent '{CloudEventId}' for stream namespace '{StreamNamespace}': {Reason}.")]
    private partial void LogRejected(
        string providerName,
        PublishRejectionReason reason,
        string? cloudEventId,
        string? streamNamespace);
}
