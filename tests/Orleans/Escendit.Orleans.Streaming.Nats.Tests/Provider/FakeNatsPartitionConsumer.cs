// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Tests.Provider;

using Escendit.Orleans.Streaming.Nats.Provider;

/// <summary>
/// An in-memory <see cref="INatsPartitionConsumer"/>: returns queued fetch results in order, and records every fetch.
/// </summary>
internal sealed class FakeNatsPartitionConsumer : INatsPartitionConsumer
{
    private readonly Queue<IReadOnlyList<NatsReceivedMessage>> _results = new();
    private readonly List<int> _fetches = [];

    /// <inheritdoc />
    public ulong LastDeliveredStreamSequence { get; set; }

    /// <summary>
    /// Gets the maximum message count of every fetch, in order.
    /// </summary>
    /// <value>The maximum message counts.</value>
    public IReadOnlyList<int> Fetches => _fetches;

    /// <summary>
    /// Gets or sets a value indicating whether the next fetch waits until it is cancelled, and then throws
    /// <see cref="OperationCanceledException"/>.
    /// </summary>
    /// <value><see langword="true"/> to block the next fetch.</value>
    public bool BlockNextFetch { get; set; }

    /// <summary>
    /// Gets a value indicating whether a blocked fetch has started. A fetch blocks synchronously, so this is set as
    /// soon as the call that fetches returns its task.
    /// </summary>
    /// <value><see langword="true"/> once a blocked fetch has started.</value>
    public bool BlockedFetchStarted { get; private set; }

    /// <summary>
    /// Gets or sets the exception the next fetch throws after recording it, or <see langword="null"/>.
    /// </summary>
    /// <value>The exception.</value>
    public Exception? FetchException { get; set; }

    /// <summary>
    /// Queues the messages of the next fetch.
    /// </summary>
    /// <param name="messages">The messages.</param>
    public void Enqueue(params NatsReceivedMessage[] messages) => _results.Enqueue(messages);

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<NatsReceivedMessage>> FetchNoWaitAsync(
        int maxMessages,
        CancellationToken cancellationToken)
    {
        _fetches.Add(maxMessages);
        if (FetchException is { } exception)
        {
            FetchException = null;
            throw exception;
        }

        if (BlockNextFetch)
        {
            BlockNextFetch = false;
            var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var registration = cancellationToken.Register(() => blocked.TrySetCanceled(cancellationToken));
            BlockedFetchStarted = true;
            await blocked.Task;
        }

        return _results.TryDequeue(out var messages) ? messages : [];
    }
}
