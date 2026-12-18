// Licensed to the Escendit GmbH under one or more agreements.
// The Escendit GmbH licenses this file to you under the Apache License 2.0.

namespace Escendit.Orleans.Streaming.Nats.Provider;

using System.Globalization;
using Escendit.Orleans.Streaming.Nats.Conventions;
using Escendit.Orleans.Streaming.Nats.Mapping;
using global::Orleans.Runtime;
using global::Orleans.Streams;

/// <summary>
/// Maps streams to queues: one queue per partition, so queue <c>k</c> holds the events of partition <c>k</c>, the
/// events whose NATS subject is <c>{SubjectPrefix}.{k}.&gt;</c>.
/// </summary>
/// <remarks>
/// <para>
/// For a stream of <see cref="DefaultCloudEventStreamIdMapper"/>, with the namespace
/// <c>{domain}.{entity}.{event}.v{major}</c> and the key <c>{organization}/{aggregate-id}</c>, the queue is
/// <see cref="Fnv1a32.Partition(string, int)"/> of the default partition key
/// <c>{organization}/{domain}/{entity}/{aggregate-id}</c>. The event name and version are left out, so all event types
/// of an aggregate share a queue.
/// </para>
/// <para>
/// The partition in the NATS subject decides which queue receives an event. A publisher that sets a partition key
/// other than the default puts the event in the partition of that key, and it is delivered from there; only the queue
/// this mapper returns for its stream differs. A custom <see cref="ICloudEventStreamIdMapper"/> that changes the shape
/// of the namespace or the key needs its own queue mapper.
/// </para>
/// <para>
/// The queues are spread evenly over the consistent ring, so the consistent-ring queue balancer gives each silo a fair
/// share of them.
/// </para>
/// </remarks>
internal sealed class NatsPartitionQueueMapper : IConsistentRingStreamQueueMapper
{
    /// <summary>
    /// The separator between the parts of the default partition key.
    /// </summary>
    private const char PartitionKeySeparator = '/';

    /// <summary>
    /// The number of hashes on the consistent ring: every <see cref="uint"/>.
    /// </summary>
    private const ulong RingSize = 1UL << 32;

    private readonly QueueId[] _queues;

    /// <summary>
    /// Initializes a new instance of the <see cref="NatsPartitionQueueMapper"/> class.
    /// </summary>
    /// <param name="queueNamePrefix">The prefix of the queue names: the provider name.</param>
    /// <param name="partitionCount">The number of partitions. Must be at least 1.</param>
    /// <exception cref="ArgumentNullException"><paramref name="queueNamePrefix"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="queueNamePrefix"/> is empty.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="partitionCount"/> is less than 1.</exception>
    public NatsPartitionQueueMapper(string queueNamePrefix, int partitionCount)
    {
        ArgumentException.ThrowIfNullOrEmpty(queueNamePrefix);
        ArgumentOutOfRangeException.ThrowIfLessThan(partitionCount, 1);

        PartitionCount = partitionCount;
        _queues = new QueueId[partitionCount];
        for (var partition = 0; partition < partitionCount; partition++)
        {
            // Partition k starts at k/n of the ring, so n equal ring ranges hold one queue each.
            var uniformHashCode = (uint)((ulong)partition * RingSize / (ulong)partitionCount);
            _queues[partition] = QueueId.GetQueueId(queueNamePrefix, (uint)partition, uniformHashCode);
        }
    }

    /// <summary>
    /// Gets the partition count.
    /// </summary>
    /// <value>The number of partitions, and of queues.</value>
    public int PartitionCount { get; }

    /// <inheritdoc />
    public IEnumerable<QueueId> GetAllQueues() => _queues.AsReadOnly();

    /// <inheritdoc />
    /// <exception cref="ArgumentException">The namespace of <paramref name="streamId"/> isn't
    /// <c>{domain}.{entity}.{event}.v{major}</c>, or its key isn't <c>{organization}/{aggregate-id}</c>.</exception>
    public QueueId GetQueueForStream(StreamId streamId)
    {
        var streamNamespace = streamId.GetNamespace();
        if (streamNamespace is null
            || !NatsEventType.TryGetDomainAndEntity(streamNamespace, out var domain, out var entity))
        {
            throw new ArgumentException(
                $"Stream '{streamId}' must have the namespace '<domain>.<entity>.<event>.v<major>'.",
                nameof(streamId));
        }

        var key = streamId.GetKeyAsString();
        if (!NatsStreamKey.TryParse(key, out var organization, out var aggregateId))
        {
            throw new ArgumentException(
                $"Stream '{streamId}' must have the key '<organization>/<aggregate-id>'.",
                nameof(streamId));
        }

        var partitionKey = string.Create(
            CultureInfo.InvariantCulture,
            $"{key.AsSpan(organization)}{PartitionKeySeparator}{streamNamespace.AsSpan(domain)}{PartitionKeySeparator}{streamNamespace.AsSpan(entity)}{PartitionKeySeparator}{key.AsSpan(aggregateId)}");

        return _queues[Fnv1a32.Partition(partitionKey, PartitionCount)];
    }

    /// <inheritdoc />
    public IEnumerable<QueueId> GetQueuesForRange(IRingRange range)
    {
        ArgumentNullException.ThrowIfNull(range);

        return _queues.Where(queue => range.InRange(queue.GetUniformHashCode())).ToArray();
    }

    /// <summary>
    /// Gets the partition of a queue.
    /// </summary>
    /// <param name="queueId">The queue: one of <see cref="GetAllQueues"/>.</param>
    /// <returns>The partition, in the range <c>[0, PartitionCount)</c>.</returns>
    /// <exception cref="ArgumentException"><paramref name="queueId"/> isn't a queue of this mapper.</exception>
    public int GetPartition(QueueId queueId)
    {
        var partition = queueId.GetNumericId();
        if (partition >= (uint)PartitionCount || !_queues[partition].Equals(queueId))
        {
            throw new ArgumentException($"Queue '{queueId}' isn't a queue of this provider.", nameof(queueId));
        }

        return (int)partition;
    }
}
