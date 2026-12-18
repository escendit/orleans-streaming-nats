// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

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

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsQueueAdapterReceiverFactory"/> class.
    /// </summary>
    /// <param name="context">The provider-wide services the receivers share.</param>
    /// <param name="queueMapper">The queue mapper of the provider: gives the partition of a queue.</param>
    /// <param name="consumerClient">Creates and binds the durable consumers of the receivers.</param>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    public NatsQueueAdapterReceiverFactory(
        NatsStreamProviderContext context,
        NatsPartitionQueueMapper queueMapper,
        INatsJetStreamConsumerClient consumerClient)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(queueMapper);
        ArgumentNullException.ThrowIfNull(consumerClient);

        _context = context;
        _queueMapper = queueMapper;
        _consumerClient = consumerClient;
    }

    /// <summary>
    /// Creates the receiver of a queue.
    /// </summary>
    /// <param name="queueId">The queue.</param>
    /// <returns>A receiver for the partition of the queue, not yet initialized.</returns>
    /// <exception cref="ArgumentException"><paramref name="queueId"/> isn't a queue of this provider.</exception>
    public NatsQueueAdapterReceiver Create(QueueId queueId) =>
        new(_context, _queueMapper.GetPartition(queueId), _consumerClient);
}
