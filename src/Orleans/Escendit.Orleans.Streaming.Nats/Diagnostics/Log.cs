// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Diagnostics;

using Microsoft.Extensions.Logging;

/// <summary>
/// The log messages of the provider that don't belong to the adapter or the receiver. They never hold payloads,
/// tokens, or personal data.
/// </summary>
/// <remarks>
/// Event IDs 1 to 19 belong to the adapter and the receiver; the messages here use 21 to 29.
/// </remarks>
internal static partial class Log
{
    /// <summary>
    /// Logs a provider without a consumer prefix: services that use the same consumer names on its stream split the
    /// events between them instead of each getting all of them.
    /// </summary>
    /// <param name="logger">The logger.</param>
    /// <param name="providerName">The provider name.</param>
    /// <param name="streamName">The JetStream stream name.</param>
    [LoggerMessage(
        EventId = 21,
        Level = LogLevel.Warning,
        Message = "NATS stream provider '{ProviderName}' has an empty ConsumerPrefix: services that use the same consumer names on stream '{StreamName}' split its events between them instead of each getting all of them. Set a ConsumerPrefix per service.")]
    public static partial void EmptyConsumerPrefix(this ILogger logger, string providerName, string streamName);

    /// <summary>
    /// Logs a stream that exists and captures the subject the provider needs.
    /// </summary>
    /// <param name="logger">The logger.</param>
    /// <param name="providerName">The provider name.</param>
    /// <param name="streamName">The JetStream stream name.</param>
    /// <param name="subject">The subject the stream captures.</param>
    [LoggerMessage(
        EventId = 22,
        Level = LogLevel.Information,
        Message = "NATS stream provider '{ProviderName}': stream '{StreamName}' captures '{Subject}'.")]
    public static partial void StreamVerified(this ILogger logger, string providerName, string streamName, string subject);

    /// <summary>
    /// Logs a stream the provider created.
    /// </summary>
    /// <param name="logger">The logger.</param>
    /// <param name="providerName">The provider name.</param>
    /// <param name="streamName">The JetStream stream name.</param>
    /// <param name="subject">The subject the stream captures.</param>
    [LoggerMessage(
        EventId = 23,
        Level = LogLevel.Information,
        Message = "NATS stream provider '{ProviderName}': created stream '{StreamName}', which captures '{Subject}'.")]
    public static partial void StreamCreated(this ILogger logger, string providerName, string streamName, string subject);

    /// <summary>
    /// Logs an existing stream the provider updated: it added the subject or set the duplicate window, and kept the
    /// other settings.
    /// </summary>
    /// <param name="logger">The logger.</param>
    /// <param name="providerName">The provider name.</param>
    /// <param name="streamName">The JetStream stream name.</param>
    /// <param name="subject">The subject the stream captures.</param>
    [LoggerMessage(
        EventId = 24,
        Level = LogLevel.Information,
        Message = "NATS stream provider '{ProviderName}': updated stream '{StreamName}', which captures '{Subject}'.")]
    public static partial void StreamUpdated(this ILogger logger, string providerName, string streamName, string subject);

    /// <summary>
    /// Logs an existing stream the provider couldn't merge, but uses as it is because it captures the subject.
    /// </summary>
    /// <param name="logger">The logger.</param>
    /// <param name="providerName">The provider name.</param>
    /// <param name="streamName">The JetStream stream name.</param>
    /// <param name="subject">The subject the stream captures.</param>
    /// <param name="reason">Why the stream couldn't be merged.</param>
    [LoggerMessage(
        EventId = 25,
        Level = LogLevel.Warning,
        Message = "NATS stream provider '{ProviderName}': couldn't merge stream '{StreamName}' ({Reason}). It captures '{Subject}', so it's used as it is.")]
    public static partial void StreamNotMerged(this ILogger logger, string providerName, string streamName, string subject, string reason);
}
