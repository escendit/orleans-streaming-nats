// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using Escendit.Orleans.Streaming.Nats.Provider;
using NATS.Client.JetStream.Models;

/// <summary>
/// An in-memory <see cref="INatsJetStreamConsumerClient"/>: records every consumer it creates, and binds them all to
/// <see cref="Consumer"/>.
/// </summary>
internal sealed class FakeNatsJetStreamConsumerClient : INatsJetStreamConsumerClient
{
    private readonly List<CreatedConsumer> _created = [];

    /// <summary>
    /// Gets the consumers created, in order.
    /// </summary>
    /// <value>The stream names and configurations.</value>
    public IReadOnlyList<CreatedConsumer> Created => _created;

    /// <summary>
    /// Gets the consumer every create binds to.
    /// </summary>
    /// <value>The consumer.</value>
    public FakeNatsPartitionConsumer Consumer { get; } = new();

    /// <inheritdoc />
    public ValueTask<INatsPartitionConsumer> CreateOrUpdateConsumerAsync(
        string streamName,
        ConsumerConfig config,
        CancellationToken cancellationToken)
    {
        _created.Add(new(streamName, config));
        return ValueTask.FromResult<INatsPartitionConsumer>(Consumer);
    }

    /// <summary>
    /// A recorded consumer creation.
    /// </summary>
    /// <param name="StreamName">The stream name.</param>
    /// <param name="Config">The consumer configuration.</param>
    internal sealed record CreatedConsumer(string StreamName, ConsumerConfig Config);
}
