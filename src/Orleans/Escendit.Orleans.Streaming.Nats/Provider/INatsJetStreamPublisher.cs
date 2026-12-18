// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using NATS.Client.Core;

/// <summary>
/// Publishes encoded messages to JetStream and returns the acknowledgement.
/// </summary>
/// <remarks>
/// The seam between the queue adapter and the NATS client: <see cref="NatsJetStreamPublisher"/> is the production
/// implementation, and unit tests use an in-memory fake.
/// </remarks>
internal interface INatsJetStreamPublisher
{
    /// <summary>
    /// Publishes a message and waits for the JetStream acknowledgement.
    /// </summary>
    /// <param name="subject">The subject.</param>
    /// <param name="data">The body.</param>
    /// <param name="headers">The headers.</param>
    /// <param name="cancellationToken">Cancels the publish or the wait for the acknowledgement.</param>
    /// <returns>The acknowledgement, which may report an error.</returns>
    ValueTask<NatsPublishAck> PublishAsync(
        string subject,
        ReadOnlyMemory<byte> data,
        NatsHeaders headers,
        CancellationToken cancellationToken);
}
