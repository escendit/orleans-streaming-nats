// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using NATS.Client.JetStream.Models;

/// <summary>
/// Reads, creates, and updates JetStream streams.
/// </summary>
/// <remarks>
/// The seam between <see cref="NatsStreamProvisioner"/> and the NATS client: <see cref="NatsJetStreamStreamClient"/>
/// is the production implementation, and unit tests use an in-memory fake.
/// </remarks>
internal interface INatsJetStreamStreamClient
{
    /// <summary>
    /// Gets the configuration of a stream.
    /// </summary>
    /// <param name="streamName">The stream name.</param>
    /// <param name="cancellationToken">Cancels the request.</param>
    /// <returns>The configuration, or <see langword="null"/> if the stream doesn't exist.</returns>
    ValueTask<StreamConfig?> GetStreamConfigAsync(string streamName, CancellationToken cancellationToken);

    /// <summary>
    /// Creates a stream.
    /// </summary>
    /// <param name="config">The configuration of the stream.</param>
    /// <param name="cancellationToken">Cancels the request.</param>
    /// <returns>A task that completes when the stream exists.</returns>
    ValueTask CreateStreamAsync(StreamConfig config, CancellationToken cancellationToken);

    /// <summary>
    /// Updates an existing stream.
    /// </summary>
    /// <param name="config">The new configuration of the stream.</param>
    /// <param name="cancellationToken">Cancels the request.</param>
    /// <returns>A task that completes when the stream is updated.</returns>
    ValueTask UpdateStreamAsync(StreamConfig config, CancellationToken cancellationToken);
}
