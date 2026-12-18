// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using NATS.Client.JetStream.Models;

/// <summary>
/// Creates or updates the durable JetStream consumers of the partitions.
/// </summary>
/// <remarks>
/// The seam between the queue adapter receivers and the NATS client: <see cref="NatsJetStreamConsumerClient"/> is the
/// production implementation, and unit tests use an in-memory fake.
/// </remarks>
internal interface INatsJetStreamConsumerClient
{
    /// <summary>
    /// Creates a durable consumer, or updates the existing one with the same name, and binds to it.
    /// </summary>
    /// <param name="streamName">The name of the JetStream stream.</param>
    /// <param name="config">The consumer configuration.</param>
    /// <param name="cancellationToken">Cancels the request.</param>
    /// <returns>The bound consumer.</returns>
    ValueTask<INatsPartitionConsumer> CreateOrUpdateConsumerAsync(
        string streamName,
        ConsumerConfig config,
        CancellationToken cancellationToken);
}
