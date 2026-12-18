// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using Escendit.Orleans.Streaming.Nats.Provider;
using NATS.Client.JetStream.Models;

/// <summary>
/// An in-memory <see cref="INatsJetStreamConsumerClient"/>: records every consumer it creates, and binds them all to
/// <see cref="Consumer"/>, unless it is told to fail the next creates.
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

    /// <summary>
    /// Gets or sets the number of the next creates that fail with <see cref="Exception"/>.
    /// </summary>
    /// <value>The number of failing creates; 0 for none.</value>
    public int FailingCreates { get; set; }

    /// <summary>
    /// Gets or sets the exception a failing create throws.
    /// </summary>
    /// <value>The exception.</value>
    public Exception Exception { get; set; } = new InvalidOperationException("The consumer can't be created.");

    /// <summary>
    /// Gets or sets a value indicating whether the next create waits until it is cancelled, and then throws
    /// <see cref="OperationCanceledException"/>.
    /// </summary>
    /// <value><see langword="true"/> to block the next create.</value>
    public bool BlockNextCreate { get; set; }

    /// <summary>
    /// Gets a value indicating whether a blocked create has started. A create blocks synchronously, so this is set
    /// as soon as the call that creates returns its task.
    /// </summary>
    /// <value><see langword="true"/> once a blocked create has started.</value>
    public bool BlockedCreateStarted { get; private set; }

    /// <inheritdoc />
    public async ValueTask<INatsPartitionConsumer> CreateOrUpdateConsumerAsync(
        string streamName,
        ConsumerConfig config,
        CancellationToken cancellationToken)
    {
        _created.Add(new(streamName, config));
        if (BlockNextCreate)
        {
            BlockNextCreate = false;
            var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var registration = cancellationToken.Register(() => blocked.TrySetCanceled(cancellationToken));
            BlockedCreateStarted = true;
            await blocked.Task;
        }

        if (FailingCreates > 0)
        {
            FailingCreates--;
            throw Exception;
        }

        return Consumer;
    }

    /// <summary>
    /// A recorded consumer creation.
    /// </summary>
    /// <param name="StreamName">The stream name.</param>
    /// <param name="Config">The consumer configuration.</param>
    internal sealed record CreatedConsumer(string StreamName, ConsumerConfig Config);
}
