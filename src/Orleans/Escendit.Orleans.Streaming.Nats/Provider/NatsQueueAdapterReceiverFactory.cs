// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using Escendit.Orleans.Streaming.Nats.CloudEvents;
using Escendit.Orleans.Streaming.Nats.Configuration;
using Escendit.Orleans.Streaming.Nats.Mapping;
using global::Orleans.Streams;
using Microsoft.Extensions.Logging;

/// <summary>
/// Creates the receiver of each queue of the provider: a <see cref="NatsQueueAdapterReceiver"/> for the partition of
/// the queue (<see cref="NatsPartitionQueueMapper.GetPartition(QueueId)"/>).
/// </summary>
internal sealed class NatsQueueAdapterReceiverFactory
{
    private readonly string _providerName;
    private readonly NatsStreamOptions _options;
    private readonly NatsPartitionQueueMapper _queueMapper;
    private readonly INatsJetStreamConsumerClient _consumerClient;
    private readonly ICloudEventStreamIdMapper _streamIdMapper;
    private readonly NatsCloudEventFormatter _formatter;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<NatsQueueAdapterReceiver> _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsQueueAdapterReceiverFactory"/> class.
    /// </summary>
    /// <param name="providerName">The provider name.</param>
    /// <param name="options">The provider options, already validated.</param>
    /// <param name="queueMapper">The queue mapper of the provider: gives the partition of a queue.</param>
    /// <param name="consumerClient">Creates and binds the durable consumers of the receivers.</param>
    /// <param name="streamIdMapper">The mapper from CloudEvents to streams.</param>
    /// <param name="formatter">The CloudEvent formatter.</param>
    /// <param name="timeProvider">The clock of the receivers.</param>
    /// <param name="logger">The logger of the receivers.</param>
    /// <exception cref="ArgumentNullException">An argument is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="providerName"/> is empty.</exception>
    public NatsQueueAdapterReceiverFactory(
        string providerName,
        NatsStreamOptions options,
        NatsPartitionQueueMapper queueMapper,
        INatsJetStreamConsumerClient consumerClient,
        ICloudEventStreamIdMapper streamIdMapper,
        NatsCloudEventFormatter formatter,
        TimeProvider timeProvider,
        ILogger<NatsQueueAdapterReceiver> logger)
    {
        ArgumentException.ThrowIfNullOrEmpty(providerName);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(queueMapper);
        ArgumentNullException.ThrowIfNull(consumerClient);
        ArgumentNullException.ThrowIfNull(streamIdMapper);
        ArgumentNullException.ThrowIfNull(formatter);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);

        _providerName = providerName;
        _options = options;
        _queueMapper = queueMapper;
        _consumerClient = consumerClient;
        _streamIdMapper = streamIdMapper;
        _formatter = formatter;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    /// <summary>
    /// Creates the receiver of a queue.
    /// </summary>
    /// <param name="queueId">The queue.</param>
    /// <returns>A receiver for the partition of the queue, not yet initialized.</returns>
    /// <exception cref="ArgumentException"><paramref name="queueId"/> isn't a queue of this provider.</exception>
    public NatsQueueAdapterReceiver Create(QueueId queueId) =>
        new(
            _providerName,
            _queueMapper.GetPartition(queueId),
            _options,
            _consumerClient,
            _streamIdMapper,
            _formatter,
            _timeProvider,
            _logger);
}
