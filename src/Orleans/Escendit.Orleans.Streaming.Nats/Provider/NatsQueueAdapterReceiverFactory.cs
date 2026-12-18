// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using global::Orleans.Streams;

/// <summary>
/// Creates the receiver of each queue of the provider: a <see cref="NatsQueueAdapterReceiver"/> for the partition of
/// the queue (<see cref="NatsPartitionQueueMapper.GetPartition(QueueId)"/>).
/// </summary>
internal sealed class NatsQueueAdapterReceiverFactory
{
    private readonly NatsStreamProviderContext _context;
    private readonly NatsPartitionQueueMapper _queueMapper;
    private readonly INatsJetStreamConsumerClient _consumerClient;
    private readonly INatsJetStreamPublisher _publisher;
    private readonly ConcurrentDictionary<QueueId, NatsQueueAdapterReceiver> _receivers = new();

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsQueueAdapterReceiverFactory"/> class.
    /// </summary>
    /// <param name="context">The provider-wide services the receivers share.</param>
    /// <param name="queueMapper">The queue mapper of the provider: gives the partition of a queue.</param>
    /// <param name="consumerClient">Creates and binds the durable consumers of the receivers.</param>
    /// <param name="publisher">Publishes the messages the receivers move to the dead-letter stream.</param>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    public NatsQueueAdapterReceiverFactory(
        NatsStreamProviderContext context,
        NatsPartitionQueueMapper queueMapper,
        INatsJetStreamConsumerClient consumerClient,
        INatsJetStreamPublisher publisher)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(queueMapper);
        ArgumentNullException.ThrowIfNull(consumerClient);
        ArgumentNullException.ThrowIfNull(publisher);

        _context = context;
        _queueMapper = queueMapper;
        _consumerClient = consumerClient;
        _publisher = publisher;
    }

    /// <summary>
    /// Creates the receiver of a queue.
    /// </summary>
    /// <param name="queueId">The queue.</param>
    /// <returns>A receiver for the partition of the queue, not yet initialized. It replaces the earlier receiver of
    /// the queue as the one <see cref="TryGetReceiver(QueueId, out NatsQueueAdapterReceiver)"/> finds.</returns>
    /// <exception cref="ArgumentException"><paramref name="queueId"/> isn't a queue of this provider.</exception>
    public NatsQueueAdapterReceiver Create(QueueId queueId)
    {
        var receiver = new NatsQueueAdapterReceiver(
            _context,
            _queueMapper.GetPartition(queueId),
            _consumerClient,
            _publisher);
        _receivers[queueId] = receiver;
        return receiver;
    }

    /// <summary>
    /// Finds the receiver created last for a queue.
    /// </summary>
    /// <param name="queueId">The queue.</param>
    /// <param name="receiver">The receiver, or <see langword="null"/> if none was created for the queue. It may be
    /// shut down.</param>
    /// <returns><see langword="true"/> if a receiver was created for the queue.</returns>
    /// <remarks>
    /// The pulling agents of the queues call it from their own schedulers, so the receivers are kept in a concurrent
    /// dictionary.
    /// </remarks>
    public bool TryGetReceiver(QueueId queueId, [NotNullWhen(true)] out NatsQueueAdapterReceiver? receiver) =>
        _receivers.TryGetValue(queueId, out receiver);
}
